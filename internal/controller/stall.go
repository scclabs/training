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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

const (
	stallLRUCapacity      = 4096
	stallLogProbeTimeout  = 2 * time.Second
	nodeCircuitOpenWindow = 30 * time.Second
	promCircuitKey        = "__prometheus__"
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

// PrometheusGPUReader queries a Prometheus-compatible HTTP API (e.g. VictoriaMetrics / Prometheus)
// for DCGM_FI_DEV_GPU_UTIL with strict timeouts so telemetry hiccups never stall reconciles.
type PrometheusGPUReader struct {
	BaseURL    string
	HTTPClient *http.Client
}

type promQueryResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Value []any `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

// MaxGPUUtilization queries max(DCGM_FI_DEV_GPU_UTIL{namespace=...,pod=~...}).
func (p *PrometheusGPUReader) MaxGPUUtilization(ctx context.Context, namespace string, podNames []string) (float64, bool, error) {
	if p == nil || strings.TrimSpace(p.BaseURL) == "" || len(podNames) == 0 {
		return 0, false, nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, stallLogProbeTimeout)
	defer cancel()

	// Escape pod names into a safe exact alternation regex (K8s pod names only contain [a-z0-9-.]).
	escaped := make([]string, 0, len(podNames))
	for _, name := range podNames {
		escaped = append(escaped, strings.ReplaceAll(name, ".", `\.`))
	}
	expr := fmt.Sprintf(`max(DCGM_FI_DEV_GPU_UTIL{namespace=%q,pod=~%q})`, namespace, strings.Join(escaped, "|"))

	endpoint := strings.TrimRight(p.BaseURL, "/") + "/api/v1/query?query=" + url.QueryEscape(expr)
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, false, err
	}
	hc := p.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: stallLogProbeTimeout}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return 0, false, fmt.Errorf("prometheus query HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return 0, false, err
	}
	var parsed promQueryResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return 0, false, err
	}
	if parsed.Status != "success" || len(parsed.Data.Result) == 0 || len(parsed.Data.Result[0].Value) < 2 {
		return 0, false, nil
	}
	valStr, ok := parsed.Data.Result[0].Value[1].(string)
	if !ok {
		return 0, false, nil
	}
	val, err := strconv.ParseFloat(valStr, 64)
	if err != nil {
		return 0, false, err
	}
	return val, true, nil
}

// KubeLogTimestampReader implements LogTimestampReader using a Kubernetes Clientset.
type KubeLogTimestampReader struct {
	Client kubernetes.Interface
}

// LastLogTimestamp requests the single most recent log line with RFC3339 timestamps
// under a strict 2s timeout so an unresponsive kubelet never stalls reconcile workers.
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
}

// stallTracker is a bounded O(1) LRU cache for stall & GPU-idle probe state plus a
// per-node / Prometheus short-circuit breaker.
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
	s.nodeCoolDown[node] = now.Add(nodeCircuitOpenWindow)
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

// checkStall evaluates both log-inactivity stall and DCGM GPU-idle governance.
// Returns (detected, reason, summary, nextRequeueAfter).
func (r *TrainTaskReconciler) checkStall(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod, now time.Time) (bool, string, string, time.Duration) {
	cfg := task.Spec.FaultTolerance.StallDetection
	if cfg == nil || !cfg.Enabled || len(pods) == 0 {
		return false, "", "", 0
	}

	var nextRequeue time.Duration
	updateRequeue := func(d time.Duration) {
		if d > 0 && (nextRequeue == 0 || d < nextRequeue) {
			nextRequeue = d
		}
	}

	if stalled, summary, rq := r.checkLogStall(ctx, task, pods, now); stalled {
		return true, trainjobv1alpha1.ReasonStallDetected, summary, 0
	} else {
		updateRequeue(rq)
	}

	if idle, summary, rq := r.checkGPUIdle(ctx, task, pods, now); idle {
		return true, trainjobv1alpha1.ReasonGPUIdleDetected, summary, 0
	} else {
		updateRequeue(rq)
	}

	return false, "", "", nextRequeue
}

func (r *TrainTaskReconciler) checkLogStall(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod, now time.Time) (bool, string, time.Duration) {
	cfg := task.Spec.FaultTolerance.StallDetection
	threshold := effectiveStallThreshold(cfg)
	if threshold <= 0 || r.LogTimestampReader == nil || len(pods) == 0 {
		return false, "", 0
	}

	taskKey := task.Namespace + "/" + task.Name
	roundKey := fmt.Sprintf("%d-%d", task.Spec.RunID, task.Status.Round)
	probeInterval := min(max(threshold/3, 15*time.Second), 5*time.Minute)

	baseActive := now
	if task.Status.SegmentStartedAt != nil {
		baseActive = task.Status.SegmentStartedAt.Time
	}

	entry, hasEntry := r.stall.get(taskKey, roundKey)
	if !hasEntry {
		entry = stallProbeEntry{roundKey: roundKey, lastActive: baseActive}
	}

	if !entry.lastProbed.IsZero() && now.Sub(entry.lastProbed) < probeInterval && now.Sub(entry.lastActive) < threshold {
		remaining := threshold - now.Sub(entry.lastActive)
		return false, "", min(probeInterval, max(remaining, time.Second))
	}

	var newest time.Time
	var anyFound bool
	rank0 := selectRank0Pod(pods)
	if rank0 != nil {
		if r.stall.isNodeOpen(rank0.Spec.NodeName, now) {
			return false, "", probeInterval
		}
		ts, ok, err := r.LogTimestampReader.LastLogTimestamp(ctx, task.Namespace, rank0.Name, render.NodeContainerName)
		if err != nil {
			r.stall.tripNode(rank0.Spec.NodeName, now)
			return false, "", probeInterval
		}
		if ok {
			newest = ts
			anyFound = true
		}
	}

	refTime := baseActive
	if anyFound && newest.After(refTime) {
		refTime = newest
	}
	if entry.lastActive.After(refTime) {
		refTime = entry.lastActive
	}

	if now.Sub(refTime) >= threshold {
		for i := range pods {
			p := &pods[i]
			if rank0 != nil && p.Name == rank0.Name {
				continue
			}
			if r.stall.isNodeOpen(p.Spec.NodeName, now) {
				return false, "", probeInterval
			}
			ts, ok, err := r.LogTimestampReader.LastLogTimestamp(ctx, task.Namespace, p.Name, render.NodeContainerName)
			if err != nil {
				r.stall.tripNode(p.Spec.NodeName, now)
				return false, "", probeInterval
			}
			if ok && ts.After(refTime) {
				refTime = ts
			}
		}
	}

	entry.lastProbed = now
	entry.lastActive = refTime
	r.stall.set(taskKey, entry)

	idle := now.Sub(refTime)
	if idle >= threshold {
		if cfg.Action != stallActionWarn {
			r.stall.delete(taskKey)
		}
		summary := fmt.Sprintf("stall detected: no worker log output for %s (threshold %s)",
			idle.Truncate(time.Second), threshold)
		return true, summary, 0
	}

	remaining := threshold - idle
	return false, "", min(probeInterval, max(remaining, time.Second))
}

func (r *TrainTaskReconciler) checkGPUIdle(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod, now time.Time) (bool, string, time.Duration) {
	cfg := task.Spec.FaultTolerance.StallDetection
	minUtil, idleWindow := effectiveGPUIdleThreshold(cfg)
	if minUtil <= 0 || idleWindow <= 0 || r.GPUUtilizationReader == nil {
		return false, "", 0
	}

	taskKey := task.Namespace + "/" + task.Name
	roundKey := fmt.Sprintf("%d-%d", task.Spec.RunID, task.Status.Round)
	probeInterval := min(max(idleWindow/3, 15*time.Second), 5*time.Minute)

	entry, hasEntry := r.stall.get(taskKey, roundKey)
	if !hasEntry {
		base := now
		if task.Status.SegmentStartedAt != nil {
			base = task.Status.SegmentStartedAt.Time
		}
		entry = stallProbeEntry{roundKey: roundKey, lastActive: base}
	}

	if !entry.lastGPUProbed.IsZero() && now.Sub(entry.lastGPUProbed) < probeInterval {
		if entry.gpuIdleSince.IsZero() {
			return false, "", probeInterval
		}
		rem := idleWindow - now.Sub(entry.gpuIdleSince)
		if rem > 0 {
			return false, "", min(probeInterval, rem)
		}
	}

	if r.stall.isNodeOpen(promCircuitKey, now) {
		return false, "", probeInterval
	}

	podNames := make([]string, 0, len(pods))
	for i := range pods {
		podNames = append(podNames, pods[i].Name)
	}
	util, found, err := r.GPUUtilizationReader.MaxGPUUtilization(ctx, task.Namespace, podNames)
	if err != nil {
		r.stall.tripNode(promCircuitKey, now)
		return false, "", probeInterval
	}
	entry.lastGPUProbed = now
	if !found {
		r.stall.set(taskKey, entry)
		return false, "", probeInterval
	}
	entry.lastObservedUtil = util

	if util >= minUtil {
		entry.gpuIdleSince = time.Time{}
		r.stall.set(taskKey, entry)
		return false, "", probeInterval
	}

	if entry.gpuIdleSince.IsZero() {
		entry.gpuIdleSince = now
	}
	r.stall.set(taskKey, entry)

	idleDur := now.Sub(entry.gpuIdleSince)
	if idleDur >= idleWindow {
		if cfg.Action != stallActionWarn {
			r.stall.delete(taskKey)
		}
		summary := fmt.Sprintf("GPU idle detected: max SM utilization %.1f%% < %.0f%% for %s",
			util, minUtil, idleDur.Truncate(time.Second))
		return true, summary, 0
	}

	return false, "", min(probeInterval, max(idleWindow-idleDur, time.Second))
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
