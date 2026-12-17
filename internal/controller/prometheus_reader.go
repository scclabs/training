/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	// DefaultGPUUtilMetric is the default Prometheus metric queried for GPU SM utilization.
	DefaultGPUUtilMetric = "DCGM_FI_DEV_GPU_UTIL"

	stallLogProbeTimeout = 2 * time.Second
)

var promMetricNameRE = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)

// LogTimestampReader fetches the timestamp of the latest log line produced by a pod container.
type LogTimestampReader interface {
	LastLogTimestamp(ctx context.Context, namespace, podName, container string) (time.Time, bool, error)
}

// GPUUtilizationReader queries real-time maximum GPU SM utilization percentage (0..100)
// across a task's pods from DCGM / Prometheus telemetry.
type GPUUtilizationReader interface {
	MaxGPUUtilization(ctx context.Context, namespace string, podNames []string) (float64, bool, error)
}

// BatchGPUUtilizationReader optionally fetches GPU utilization for all pods
// in a single cluster-wide PromQL query (10,000x fewer HTTP queries at scale).
type BatchGPUUtilizationReader interface {
	BatchPodGPUUtilization(ctx context.Context) (map[string]float64, error)
}

// PrometheusGPUReader queries a Prometheus/VictoriaMetrics HTTP API for
// GPU utilization (default DCGM_FI_DEV_GPU_UTIL, configurable for AMD/Ascend)
// using a reused HTTP transport, HTTP POST form encoding (avoiding HTTP 414),
// automatic BearerToken/CA file hot-reload on rotation, and no-redirect SSRF protection.
type PrometheusGPUReader struct {
	BaseURL         string
	MetricName      string
	CAFile          string
	BearerTokenFile string
	HTTPClient      *http.Client

	mu           sync.Mutex
	sharedHTTP   *http.Client
	caModTime    time.Time
	token        string
	tokenModTime time.Time
}

// ValidatePrometheusURL ensures baseURL uses http or https with a valid host.
func ValidatePrometheusURL(baseURL string) error {
	trimmed := strings.TrimSpace(baseURL)
	if trimmed == "" {
		return nil
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("prometheus URL %q must use http:// or https:// with a host", baseURL)
	}
	return nil
}

// ValidateGPUUtilMetric ensures a configured Prometheus metric name is valid and PromQL-safe.
func ValidateGPUUtilMetric(metric string) error {
	trimmed := strings.TrimSpace(metric)
	if trimmed == "" {
		return nil
	}
	if !promMetricNameRE.MatchString(trimmed) {
		return fmt.Errorf("gpu utilization metric %q must match [a-zA-Z_:][a-zA-Z0-9_:]*", metric)
	}
	return nil
}

func (p *PrometheusGPUReader) metricName() string {
	if m := strings.TrimSpace(p.MetricName); m != "" {
		return m
	}
	return DefaultGPUUtilMetric
}

func (p *PrometheusGPUReader) httpClientAndToken() (*http.Client, string, error) {
	if p.HTTPClient != nil {
		tok, err := p.loadBearerToken()
		return p.HTTPClient, tok, err
	}
	if err := ValidatePrometheusURL(p.BaseURL); err != nil {
		return nil, "", err
	}
	if err := ValidateGPUUtilMetric(p.MetricName); err != nil {
		return nil, "", err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	hc, err := p.ensureHTTPClientLocked()
	if err != nil {
		return nil, "", err
	}
	tok, err := p.loadBearerTokenLocked()
	if err != nil {
		return nil, "", err
	}
	return hc, tok, nil
}

func (p *PrometheusGPUReader) ensureHTTPClientLocked() (*http.Client, error) {
	caPath := strings.TrimSpace(p.CAFile)
	var caMod time.Time
	if caPath != "" {
		st, err := os.Stat(caPath)
		if err != nil {
			return nil, fmt.Errorf("stat prometheus CA file: %w", err)
		}
		caMod = st.ModTime()
	}
	if p.sharedHTTP != nil && (caPath == "" || caMod.Equal(p.caModTime)) {
		return p.sharedHTTP, nil
	}

	tr := &http.Transport{
		MaxIdleConns:        32,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	}
	if caPath != "" {
		pemBytes, err := os.ReadFile(caPath)
		if err != nil {
			return nil, fmt.Errorf("read prometheus CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse prometheus CA file: no valid PEM certificates")
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
		p.caModTime = caMod
	}
	p.sharedHTTP = &http.Client{
		Timeout:   stallLogProbeTimeout,
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return p.sharedHTTP, nil
}

func (p *PrometheusGPUReader) loadBearerToken() (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.loadBearerTokenLocked()
}

func (p *PrometheusGPUReader) loadBearerTokenLocked() (string, error) {
	tokPath := strings.TrimSpace(p.BearerTokenFile)
	if tokPath == "" {
		return "", nil
	}
	st, err := os.Stat(tokPath)
	if err != nil {
		return "", fmt.Errorf("stat prometheus bearer token file: %w", err)
	}
	if p.token != "" && st.ModTime().Equal(p.tokenModTime) {
		return p.token, nil
	}
	raw, err := os.ReadFile(tokPath)
	if err != nil {
		return "", fmt.Errorf("read prometheus bearer token file: %w", err)
	}
	p.token = strings.TrimSpace(string(raw))
	p.tokenModTime = st.ModTime()
	return p.token, nil
}

type promQueryResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

func (p *PrometheusGPUReader) query(ctx context.Context, expr string) (*promQueryResponse, error) {
	hc, bearerToken, err := p.httpClientAndToken()
	if err != nil {
		return nil, err
	}
	probeCtx, cancel := context.WithTimeout(ctx, stallLogProbeTimeout)
	defer cancel()

	endpoint := strings.TrimRight(p.BaseURL, "/") + "/api/v1/query"
	form := url.Values{"query": {expr}}.Encode()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodPost, endpoint, strings.NewReader(form))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("prometheus query HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return nil, err
	}
	var parsed promQueryResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, err
	}
	if parsed.Status != "success" {
		return nil, fmt.Errorf("prometheus query returned status %q", parsed.Status)
	}
	return &parsed, nil
}

// MaxGPUUtilization queries max GPU utilization for the target pods via HTTP POST,
// matching both exported_namespace/exported_pod (default when Prometheus/vmagent scrapes
// dcgm-exporter without honorLabels: true) and namespace/pod labels.
func (p *PrometheusGPUReader) MaxGPUUtilization(ctx context.Context, namespace string, podNames []string) (float64, bool, error) {
	if p == nil || strings.TrimSpace(p.BaseURL) == "" || len(podNames) == 0 {
		return 0, false, nil
	}
	escaped := make([]string, 0, len(podNames))
	for _, name := range podNames {
		escaped = append(escaped, strings.ReplaceAll(name, ".", `\.`))
	}
	pattern := strings.Join(escaped, "|")
	metric := p.metricName()
	expr := fmt.Sprintf(`max(%s{exported_namespace=%q,exported_pod=~%q} or %s{namespace=%q,pod=~%q})`,
		metric, namespace, pattern, metric, namespace, pattern)
	parsed, err := p.query(ctx, expr)
	if err != nil || len(parsed.Data.Result) == 0 || len(parsed.Data.Result[0].Value) < 2 {
		return 0, false, err
	}
	valStr, ok := parsed.Data.Result[0].Value[1].(string)
	if !ok {
		return 0, false, nil
	}
	val, err := strconv.ParseFloat(valStr, 64)
	if err != nil {
		return 0, false, nil
	}
	return val, true, nil
}

// BatchPodGPUUtilization fetches per-pod max GPU utilization across the cluster in ONE query,
// preferring exported_namespace/exported_pod (when scraped without honorLabels: true) and
// falling back to namespace/pod.
func (p *PrometheusGPUReader) BatchPodGPUUtilization(ctx context.Context) (map[string]float64, error) {
	if p == nil || strings.TrimSpace(p.BaseURL) == "" {
		return nil, nil
	}
	expr := fmt.Sprintf(`max by (exported_namespace, exported_pod, namespace, pod) (%s)`, p.metricName())
	parsed, err := p.query(ctx, expr)
	if err != nil {
		return nil, err
	}
	out := make(map[string]float64, len(parsed.Data.Result))
	for _, r := range parsed.Data.Result {
		ns, pod := r.Metric["exported_namespace"], r.Metric["exported_pod"]
		if ns == "" || pod == "" {
			ns, pod = r.Metric["namespace"], r.Metric["pod"]
		}
		if ns == "" || pod == "" || len(r.Value) < 2 {
			continue
		}
		valStr, ok := r.Value[1].(string)
		if !ok {
			continue
		}
		if val, err := strconv.ParseFloat(valStr, 64); err == nil {
			key := ns + "/" + pod
			if prev, exists := out[key]; !exists || val > prev {
				out[key] = val
			}
		}
	}
	return out, nil
}

// KubeLogTimestampReader implements LogTimestampReader using a Kubernetes Clientset.
type KubeLogTimestampReader struct {
	Client kubernetes.Interface
}

// LastLogTimestamp requests the single most recent log line with RFC3339 timestamps
// under a strict 2s timeout.
func (k *KubeLogTimestampReader) LastLogTimestamp(ctx context.Context, namespace, podName, container string) (time.Time, bool, error) {
	if k == nil || k.Client == nil {
		return time.Time{}, false, nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, stallLogProbeTimeout)
	defer cancel()
	tail := int64(1)
	req := k.Client.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
		Container:  container,
		TailLines:  &tail,
		Timestamps: true,
	})
	stream, err := req.Stream(probeCtx)
	if err != nil {
		return time.Time{}, false, err
	}
	defer func() { _ = stream.Close() }()
	raw, err := io.ReadAll(io.LimitReader(stream, 8192))
	if err != nil {
		return time.Time{}, false, err
	}
	line := strings.TrimSpace(string(raw))
	if line == "" {
		return time.Time{}, false, nil
	}
	if idx := strings.LastIndexByte(line, '\n'); idx >= 0 {
		line = strings.TrimSpace(line[idx+1:])
	}
	tsStr, _, _ := strings.Cut(line, " ")
	ts, err := time.Parse(time.RFC3339Nano, tsStr)
	if err != nil {
		return time.Time{}, false, nil
	}
	return ts, true, nil
}
