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
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const (
	stallLRUCapacity      = 4096
	nodeCoolDownCapacity  = 4096
	nodeCircuitOpenWindow = 30 * time.Second
	promCircuitKey        = "__prometheus__"
)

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

func effectiveStallThreshold(spec *trainingv1alpha1.StallDetectionSpec) time.Duration {
	if spec == nil || !spec.Enabled {
		return 0
	}
	sec := spec.LogInactivitySeconds
	if sec <= 0 {
		sec = 1800
	}
	return time.Duration(sec) * time.Second
}

func effectiveGPUIdleThreshold(spec *trainingv1alpha1.StallDetectionSpec) (float64, time.Duration) {
	if spec == nil || !spec.Enabled || spec.MinGPUUtilizationPercent == nil || *spec.MinGPUUtilizationPercent <= 0 {
		return 0, 0
	}
	sec := spec.GPUIdleDurationSeconds
	if sec <= 0 {
		sec = 1800
	}
	return float64(*spec.MinGPUUtilizationPercent), time.Duration(sec) * time.Second
}

func probeLogStallInto(
	ctx context.Context,
	tracker *stallTracker,
	reader LogTimestampReader,
	task *trainingv1alpha1.TrainTask,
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
	task *trainingv1alpha1.TrainTask,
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
