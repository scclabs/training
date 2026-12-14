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
	"container/list"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

const (
	stallLRUCapacity      = 4096
	nodeCoolDownCapacity  = 4096
	stallLogProbeTimeout  = 2 * time.Second
	nodeCircuitOpenWindow = 30 * time.Second
	promCircuitKey        = "__prometheus__"
	proberTickInterval    = 15 * time.Second
	proberWorkerCount     = 16
)

// LogTimestampReader fetches the timestamp of the latest log line produced by a pod container.
type LogTimestampReader interface {
	LastLogTimestamp(ctx context.Context, namespace, podName, container string) (time.Time, bool, error)
}

// GPUUtilizationReader queries real-time maximum GPU SM utilization percentage (0..100)
// across a task's pods from DCGM / Prometheus telemetry.
type GPUUtilizationReader interface {
	MaxGPUUtilization(ctx context.Context, namespace string, podNames []string) (float64, bool, error)
}

// BatchGPUUtilizationReader optionally fetches DCGM SM utilization for all pods
// in a single cluster-wide PromQL query (10,000x fewer HTTP queries at scale).
type BatchGPUUtilizationReader interface {
	BatchPodGPUUtilization(ctx context.Context) (map[string]float64, error)
}

// PrometheusGPUReader queries a Prometheus/VictoriaMetrics HTTP API for
// DCGM_FI_DEV_GPU_UTIL using a reused HTTP transport, HTTP POST form encoding
// (avoiding HTTP 414 URL length limits), optional TLS CA / Bearer auth, and
// strict no-redirect SSRF protection.
type PrometheusGPUReader struct {
	BaseURL         string
	CAFile          string
	BearerTokenFile string
	HTTPClient      *http.Client

	initOnce    sync.Once
	initErr     error
	sharedHTTP  *http.Client
	bearerToken string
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

func (p *PrometheusGPUReader) httpClient() (*http.Client, error) {
	if p.HTTPClient != nil {
		return p.HTTPClient, nil
	}
	p.initOnce.Do(func() {
		if err := ValidatePrometheusURL(p.BaseURL); err != nil {
			p.initErr = err
			return
		}
		tr := &http.Transport{
			MaxIdleConns:        32,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     90 * time.Second,
		}
		if strings.TrimSpace(p.CAFile) != "" {
			pemBytes, err := os.ReadFile(strings.TrimSpace(p.CAFile))
			if err != nil {
				p.initErr = fmt.Errorf("read prometheus CA file: %w", err)
				return
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				p.initErr = fmt.Errorf("parse prometheus CA file: no valid PEM certificates")
				return
			}
			tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
		}
		if strings.TrimSpace(p.BearerTokenFile) != "" {
			tok, err := os.ReadFile(strings.TrimSpace(p.BearerTokenFile))
			if err != nil {
				p.initErr = fmt.Errorf("read prometheus bearer token file: %w", err)
				return
			}
			p.bearerToken = strings.TrimSpace(string(tok))
		}
		p.sharedHTTP = &http.Client{
			Timeout:   stallLogProbeTimeout,
			Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	})
	return p.sharedHTTP, p.initErr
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
	hc, err := p.httpClient()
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
	if p.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+p.bearerToken)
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

// MaxGPUUtilization queries max(DCGM_FI_DEV_GPU_UTIL{namespace=...,pod=~...}) via HTTP POST.
func (p *PrometheusGPUReader) MaxGPUUtilization(ctx context.Context, namespace string, podNames []string) (float64, bool, error) {
	if p == nil || strings.TrimSpace(p.BaseURL) == "" || len(podNames) == 0 {
		return 0, false, nil
	}
	escaped := make([]string, 0, len(podNames))
	for _, name := range podNames {
		escaped = append(escaped, strings.ReplaceAll(name, ".", `\.`))
	}
	expr := fmt.Sprintf(`max(DCGM_FI_DEV_GPU_UTIL{namespace=%q,pod=~%q})`, namespace, strings.Join(escaped, "|"))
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

// BatchPodGPUUtilization fetches per-pod max SM utilization across the cluster in ONE query.
func (p *PrometheusGPUReader) BatchPodGPUUtilization(ctx context.Context) (map[string]float64, error) {
	if p == nil || strings.TrimSpace(p.BaseURL) == "" {
		return nil, nil
	}
	parsed, err := p.query(ctx, `max by (namespace, pod) (DCGM_FI_DEV_GPU_UTIL)`)
	if err != nil {
		return nil, err
	}
	out := make(map[string]float64, len(parsed.Data.Result))
	for _, r := range parsed.Data.Result {
		ns := r.Metric["namespace"]
		pod := r.Metric["pod"]
		if ns == "" || pod == "" || len(r.Value) < 2 {
			continue
		}
		valStr, ok := r.Value[1].(string)
		if !ok {
			continue
		}
		if val, err := strconv.ParseFloat(valStr, 64); err == nil {
			out[ns+"/"+pod] = val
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

type stallProbeEntry struct {
	taskKey          string
	roundKey         string
	lastProbed       time.Time
	lastActive       time.Time
	lastGPUProbed    time.Time
	gpuIdleSince     time.Time
	lastObservedUtil float64
	gpuRecovered     bool
	logStalled       bool
	logSummary       string
	gpuIdle          bool
	gpuSummary       string
}

type stallOutcome struct {
	detected     bool
	reason       string
	summary      string
	gpuRecovered bool
	requeueAfter time.Duration
}

// stallTracker is a bounded O(1) LRU cache for stall & GPU-idle probe state plus
// a bounded per-node / Prometheus short-circuit breaker.
type stallTracker struct {
	mu           sync.Mutex
	entries      map[string]*list.Element
	lru          *list.List
	nodeCoolDown map[string]time.Time
}

func (s *stallTracker) get(taskKey, roundKey string) (stallProbeEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		return stallProbeEntry{}, false
	}
	elem, ok := s.entries[taskKey]
	if !ok {
		return stallProbeEntry{}, false
	}
	e := elem.Value.(stallProbeEntry)
	if e.roundKey != roundKey {
		return stallProbeEntry{}, false
	}
	s.lru.MoveToFront(elem)
	return e, true
}

func (s *stallTracker) set(taskKey string, e stallProbeEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]*list.Element, 64)
		s.lru = list.New()
	}
	e.taskKey = taskKey
	if elem, ok := s.entries[taskKey]; ok {
		elem.Value = e
		s.lru.MoveToFront(elem)
		return
	}
	if s.lru.Len() >= stallLRUCapacity {
		if oldest := s.lru.Back(); oldest != nil {
			s.lru.Remove(oldest)
			delete(s.entries, oldest.Value.(stallProbeEntry).taskKey)
		}
	}
	s.entries[taskKey] = s.lru.PushFront(e)
}

func (s *stallTracker) delete(taskKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if elem, ok := s.entries[taskKey]; ok {
		s.lru.Remove(elem)
		delete(s.entries, taskKey)
	}
}

func (s *stallTracker) isNodeOpen(node string, now time.Time) bool {
	if node == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	until, ok := s.nodeCoolDown[node]
	if !ok {
		return false
	}
	if now.After(until) {
		delete(s.nodeCoolDown, node)
		return false
	}
	return true
}

func (s *stallTracker) tripNode(node string, now time.Time) {
	if node == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nodeCoolDown == nil {
		s.nodeCoolDown = make(map[string]time.Time, 16)
	}
	if len(s.nodeCoolDown) >= nodeCoolDownCapacity {
		for k, until := range s.nodeCoolDown {
			if now.After(until) {
				delete(s.nodeCoolDown, k)
			}
		}
		if len(s.nodeCoolDown) >= nodeCoolDownCapacity {
			clear(s.nodeCoolDown)
		}
	}
	s.nodeCoolDown[node] = now.Add(nodeCircuitOpenWindow)
}

// TelemetryProber runs log-inactivity and batch DCGM GPU-idle polling off the
// Reconcile hot path, pushing GenericEvents only when a task transitions.
type TelemetryProber struct {
	Client       client.Reader
	LogReader    LogTimestampReader
	GPUReader    GPUUtilizationReader
	Events       chan<- event.GenericEvent
	ShardCount   int
	ShardID      int
	TickInterval time.Duration
	Now          func() time.Time

	tracker      stallTracker
	batchSnap    atomic.Pointer[map[string]float64]
	batchChecked atomic.Int64
}

// Start implements manager.Runnable so controller-runtime manages graceful shutdown.
func (p *TelemetryProber) Start(ctx context.Context) error {
	interval := p.TickInterval
	if interval <= 0 {
		interval = proberTickInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			p.sweepOnce(ctx)
		}
	}
}

func (p *TelemetryProber) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func (p *TelemetryProber) sweepOnce(ctx context.Context) {
	if p.Client == nil {
		return
	}
	now := p.now()
	var tasks trainjobv1alpha1.TrainTaskList
	if err := p.Client.List(ctx, &tasks); err != nil {
		log.FromContext(ctx).V(1).Info("TelemetryProber failed to list TrainTasks", "err", err)
		return
	}

	var candidates []*trainjobv1alpha1.TrainTask
	needGPU := false
	for i := range tasks.Items {
		tk := &tasks.Items[i]
		if !OwnsShard(tk.Namespace, tk.Name, p.ShardCount, p.ShardID) {
			continue
		}
		cfg := tk.Spec.FaultTolerance.StallDetection
		if tk.Status.Phase != trainjobv1alpha1.PhaseRunning || cfg == nil || !cfg.Enabled {
			p.tracker.delete(tk.Namespace + "/" + tk.Name)
			continue
		}
		candidates = append(candidates, tk)
		if minUtil, _ := effectiveGPUIdleThreshold(cfg); minUtil > 0 {
			needGPU = true
		}
	}
	if len(candidates) == 0 {
		return
	}

	if needGPU {
		if batchReader, ok := p.GPUReader.(BatchGPUUtilizationReader); ok && !p.tracker.isNodeOpen(promCircuitKey, now) {
			snap, err := batchReader.BatchPodGPUUtilization(ctx)
			if err != nil {
				p.tracker.tripNode(promCircuitKey, now)
			} else if snap != nil {
				p.batchSnap.Store(&snap)
				p.batchChecked.Store(now.UnixNano())
			}
		}
	}

	_ = runBounded(ctx, len(candidates), proberWorkerCount, func(ctx context.Context, idx int) error {
		tk := candidates[idx]
		p.probeTask(ctx, tk, now)
		return nil
	})
}

func (p *TelemetryProber) probeTask(ctx context.Context, tk *trainjobv1alpha1.TrainTask, now time.Time) {
	taskKey := tk.Namespace + "/" + tk.Name
	roundKey := fmt.Sprintf("%d-%d", tk.Spec.RunID, tk.Status.Round)
	prev, hadPrev := p.tracker.get(taskKey, roundKey)

	var pods corev1.PodList
	roundStr := strconv.Itoa(int(tk.Status.Round))
	if err := p.Client.List(ctx, &pods, client.InNamespace(tk.Namespace), client.MatchingLabels{
		taskLabel:  tk.Name,
		roundLabel: roundStr,
	}); err != nil || len(pods.Items) == 0 {
		return
	}

	entry := prev
	if !hadPrev {
		base := now
		if tk.Status.SegmentStartedAt != nil {
			base = tk.Status.SegmentStartedAt.Time
		}
		entry = stallProbeEntry{roundKey: roundKey, lastActive: base}
	}

	probeLogStallInto(ctx, &p.tracker, p.LogReader, tk, pods.Items, now, &entry)
	probeGPUIdleInto(ctx, &p.tracker, p.GPUReader, p.batchSnap.Load(), tk, pods.Items, now, &entry)
	p.tracker.set(taskKey, entry)

	shouldWake := (entry.logStalled && !prev.logStalled) ||
		(entry.gpuIdle && !prev.gpuIdle) ||
		(entry.gpuRecovered && !prev.gpuRecovered)
	if shouldWake && p.Events != nil {
		select {
		case p.Events <- event.GenericEvent{Object: tk.DeepCopy()}:
		default:
		}
	}
}

// Snapshot returns the latest asynchronous probe outcome in O(1) without blocking Reconcile.
func (p *TelemetryProber) Snapshot(task *trainjobv1alpha1.TrainTask) stallOutcome {
	taskKey := task.Namespace + "/" + task.Name
	roundKey := fmt.Sprintf("%d-%d", task.Spec.RunID, task.Status.Round)
	entry, ok := p.tracker.get(taskKey, roundKey)
	if !ok {
		return stallOutcome{}
	}
	out := stallOutcome{gpuRecovered: entry.gpuRecovered}
	if entry.logStalled {
		out.detected = true
		out.reason = trainjobv1alpha1.ReasonStallDetected
		out.summary = entry.logSummary
		return out
	}
	if entry.gpuIdle {
		out.detected = true
		out.reason = trainjobv1alpha1.ReasonGPUIdleDetected
		out.summary = entry.gpuSummary
		return out
	}
	return out
}

func effectiveStallThreshold(spec *trainjobv1alpha1.StallDetectionSpec) time.Duration {
	if spec == nil || !spec.Enabled {
		return 0
	}
	sec := spec.LogInactivitySeconds
	if sec <= 0 {
		sec = 1800
	}
	return time.Duration(sec) * time.Second
}

func effectiveGPUIdleThreshold(spec *trainjobv1alpha1.StallDetectionSpec) (float64, time.Duration) {
	if spec == nil || !spec.Enabled || spec.MinGPUUtilizationPercent == nil || *spec.MinGPUUtilizationPercent <= 0 {
		return 0, 0
	}
	sec := spec.GPUIdleDurationSeconds
	if sec <= 0 {
		sec = 1800
	}
	return float64(*spec.MinGPUUtilizationPercent), time.Duration(sec) * time.Second
}

// evaluateStall reads the O(1) async TelemetryProber snapshot when configured,
// or falls back to synchronous evaluation for direct unit-test injection.
func (r *TrainTaskReconciler) evaluateStall(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod,
	now time.Time,
) stallOutcome {
	cfg := task.Spec.FaultTolerance.StallDetection
	if cfg == nil || !cfg.Enabled || len(pods) == 0 {
		return stallOutcome{}
	}
	if r.TelemetryProber != nil {
		return r.TelemetryProber.Snapshot(task)
	}

	taskKey := task.Namespace + "/" + task.Name
	roundKey := fmt.Sprintf("%d-%d", task.Spec.RunID, task.Status.Round)
	entry, hasEntry := r.stall.get(taskKey, roundKey)
	if !hasEntry {
		base := now
		if task.Status.SegmentStartedAt != nil {
			base = task.Status.SegmentStartedAt.Time
		}
		entry = stallProbeEntry{roundKey: roundKey, lastActive: base}
	}

	rqLog := probeLogStallInto(ctx, &r.stall, r.LogTimestampReader, task, pods, now, &entry)
	rqGPU := probeGPUIdleInto(ctx, &r.stall, r.GPUUtilizationReader, nil, task, pods, now, &entry)
	r.stall.set(taskKey, entry)

	out := stallOutcome{gpuRecovered: entry.gpuRecovered}
	if rqLog > 0 {
		out.requeueAfter = rqLog
	}
	if rqGPU > 0 && (out.requeueAfter == 0 || rqGPU < out.requeueAfter) {
		out.requeueAfter = rqGPU
	}

	if entry.logStalled {
		if cfg.Action != stallActionWarn {
			r.stall.delete(taskKey)
		}
		out.detected = true
		out.reason = trainjobv1alpha1.ReasonStallDetected
		out.summary = entry.logSummary
		return out
	}
	if entry.gpuIdle {
		if cfg.Action != stallActionWarn {
			r.stall.delete(taskKey)
		}
		out.detected = true
		out.reason = trainjobv1alpha1.ReasonGPUIdleDetected
		out.summary = entry.gpuSummary
		return out
	}
	return out
}

func probeLogStallInto(
	ctx context.Context,
	tracker *stallTracker,
	reader LogTimestampReader,
	task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod,
	now time.Time,
	entry *stallProbeEntry,
) time.Duration {
	cfg := task.Spec.FaultTolerance.StallDetection
	threshold := effectiveStallThreshold(cfg)
	if threshold <= 0 || reader == nil || len(pods) == 0 {
		return 0
	}
	probeInterval := min(max(threshold/3, 15*time.Second), 5*time.Minute)
	if !entry.lastProbed.IsZero() && now.Sub(entry.lastProbed) < probeInterval && now.Sub(entry.lastActive) < threshold {
		remaining := threshold - now.Sub(entry.lastActive)
		return min(probeInterval, max(remaining, time.Second))
	}

	baseActive := entry.lastActive
	if baseActive.IsZero() {
		baseActive = now
	}
	refTime := baseActive

	rank0 := selectRank0Pod(pods)
	if rank0 != nil {
		if tracker.isNodeOpen(rank0.Spec.NodeName, now) {
			return probeInterval
		}
		ts, ok, err := reader.LastLogTimestamp(ctx, task.Namespace, rank0.Name, render.NodeContainerName)
		if err != nil {
			tracker.tripNode(rank0.Spec.NodeName, now)
			return probeInterval
		}
		if ok && ts.After(refTime) {
			refTime = ts
		}
	}

	if now.Sub(refTime) >= threshold {
		for i := range pods {
			p := &pods[i]
			if rank0 != nil && p.Name == rank0.Name {
				continue
			}
			if tracker.isNodeOpen(p.Spec.NodeName, now) {
				return probeInterval
			}
			ts, ok, err := reader.LastLogTimestamp(ctx, task.Namespace, p.Name, render.NodeContainerName)
			if err != nil {
				tracker.tripNode(p.Spec.NodeName, now)
				return probeInterval
			}
			if ok && ts.After(refTime) {
				refTime = ts
			}
		}
	}

	entry.lastProbed = now
	entry.lastActive = refTime
	idle := now.Sub(refTime)
	if idle >= threshold {
		entry.logStalled = true
		entry.logSummary = fmt.Sprintf("stall detected: no worker log output for %s (threshold %s)",
			idle.Truncate(time.Second), threshold)
		return 0
	}
	entry.logStalled = false
	entry.logSummary = ""
	return min(probeInterval, max(threshold-idle, time.Second))
}

func probeGPUIdleInto(
	ctx context.Context,
	tracker *stallTracker,
	reader GPUUtilizationReader,
	batchSnap *map[string]float64,
	task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod,
	now time.Time,
	entry *stallProbeEntry,
) time.Duration {
	cfg := task.Spec.FaultTolerance.StallDetection
	minUtil, idleWindow := effectiveGPUIdleThreshold(cfg)
	if minUtil <= 0 || idleWindow <= 0 || (reader == nil && batchSnap == nil) {
		return 0
	}
	probeInterval := min(max(idleWindow/3, 15*time.Second), 5*time.Minute)
	if !entry.lastGPUProbed.IsZero() && now.Sub(entry.lastGPUProbed) < probeInterval {
		if entry.gpuIdleSince.IsZero() {
			return probeInterval
		}
		if rem := idleWindow - now.Sub(entry.gpuIdleSince); rem > 0 {
			return min(probeInterval, rem)
		}
	}

	var util float64
	var found bool
	if batchSnap != nil {
		for i := range pods {
			if v, ok := (*batchSnap)[task.Namespace+"/"+pods[i].Name]; ok {
				if !found || v > util {
					util = v
					found = true
				}
			}
		}
	} else {
		if tracker.isNodeOpen(promCircuitKey, now) {
			return probeInterval
		}
		podNames := make([]string, 0, len(pods))
		for i := range pods {
			podNames = append(podNames, pods[i].Name)
		}
		var err error
		util, found, err = reader.MaxGPUUtilization(ctx, task.Namespace, podNames)
		if err != nil {
			tracker.tripNode(promCircuitKey, now)
			return probeInterval
		}
	}

	entry.lastGPUProbed = now
	if !found {
		return probeInterval
	}
	entry.lastObservedUtil = util
	if util >= minUtil {
		entry.gpuRecovered = !entry.gpuIdleSince.IsZero() || entry.gpuIdle
		entry.gpuIdleSince = time.Time{}
		entry.gpuIdle = false
		entry.gpuSummary = ""
		return probeInterval
	}

	entry.gpuRecovered = false
	if entry.gpuIdleSince.IsZero() {
		entry.gpuIdleSince = now
	}
	idleDur := now.Sub(entry.gpuIdleSince)
	if idleDur >= idleWindow {
		entry.gpuIdle = true
		entry.gpuSummary = fmt.Sprintf("GPU idle detected: max SM utilization %.1f%% < %.0f%% for %s",
			util, minUtil, idleDur.Truncate(time.Second))
		return 0
	}
	entry.gpuIdle = false
	entry.gpuSummary = ""
	return min(probeInterval, max(idleWindow-idleDur, time.Second))
}

func selectRank0Pod(pods []corev1.Pod) *corev1.Pod {
	for i := range pods {
		if pods[i].Annotations["batch.kubernetes.io/job-completion-index"] == "0" {
			return &pods[i]
		}
	}
	if len(pods) > 0 {
		return &pods[0]
	}
	return nil
}
