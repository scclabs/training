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

package metrics

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/client-go/tools/cache"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

type taskKey struct {
	namespace string
	name      string
}

type nsGPUKey struct {
	ns      string
	gpuType string
}

type gpuBucket struct {
	gpuType string
	count   int64
}

type activeTaskEntry struct {
	phaseIdx      uint8
	activeGPUs    int64
	gpuBuckets    []gpuBucket
	excludedNodes []string
}

type metricsSnapshot struct {
	version uint64
	metrics []prometheus.Metric
}

// Store maintains exact int64 O(1) incrementally updated control-plane metrics
// from Informer events with a compact terminal map, no-op Upsert fast path,
// HA leader gating, and lock-free RCU Prometheus scrape snapshots.
type Store struct {
	gpuResourceNames []string
	gpuTypeLabels    *boundedLabelSet
	isLeader         atomic.Bool

	mu               sync.RWMutex
	activeTasks      map[taskKey]activeTaskEntry
	terminalTasks    map[taskKey]uint8
	phaseCounts      [len(allPhases)]int64
	activeGPUs       int64
	activeGPUsByNS   map[nsGPUKey]int64
	excludedNodeRefs map[string]int
	excludedNodes    int64

	version  atomic.Uint64
	snapshot atomic.Pointer[metricsSnapshot]
}

// NewStore constructs an incremental control-plane metrics store.
// Optional gpuResourceNames configure accelerator recognition for spec fallback.
func NewStore(gpuResourceNames ...string) *Store {
	s := &Store{
		gpuResourceNames: slices.Clone(gpuResourceNames),
		gpuTypeLabels:    newBoundedLabelSet(maxLabelCardinality, unknownLabel, otherLabel),
		activeTasks:      make(map[taskKey]activeTaskEntry, 128),
		terminalTasks:    make(map[taskKey]uint8, 256),
		activeGPUsByNS:   make(map[nsGPUKey]int64, 16),
		excludedNodeRefs: make(map[string]int, 16),
	}
	s.isLeader.Store(true)
	return s
}

// SetLeader toggles whether this Store emits cluster-wide gauge metrics on scrape.
// In HA deployments, standby replicas call SetLeader(false) until elected leader.
func (s *Store) SetLeader(leader bool) {
	s.isLeader.Store(leader)
}

// EventHandler returns a cache.ResourceEventHandler to attach to the TrainTask Informer.
func (s *Store) EventHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if t, ok := extractTask(obj); ok {
				s.Upsert(t)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if t, ok := extractTask(newObj); ok {
				s.Upsert(t)
			}
		},
		DeleteFunc: func(obj any) {
			if t, ok := extractTask(obj); ok {
				s.Delete(t.Namespace, t.Name)
			}
		},
	}
}

func extractTask(obj any) (*trainingv1alpha1.TrainTask, bool) {
	if t, ok := obj.(*trainingv1alpha1.TrainTask); ok {
		return t, true
	}
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if t, ok := d.Obj.(*trainingv1alpha1.TrainTask); ok {
			return t, true
		}
	}
	return nil, false
}

// Upsert incrementally updates aggregate counters for task t.
// Unchanged tasks return on a zero-allocation read-lock fast path.
func (s *Store) Upsert(t *trainingv1alpha1.TrainTask) {
	key := taskKey{namespace: t.Namespace, name: t.Name}
	phase := t.Status.Phase
	if phase == "" {
		phase = trainingv1alpha1.PhaseQueued
	}
	pIdx := phaseIndex(phase)

	if phase.IsTerminal() {
		s.mu.RLock()
		if prevIdx, ok := s.terminalTasks[key]; ok && prevIdx == pIdx {
			s.mu.RUnlock()
			return
		}
		s.mu.RUnlock()

		s.mu.Lock()
		if prevIdx, ok := s.terminalTasks[key]; ok {
			if prevIdx == pIdx {
				s.mu.Unlock()
				return
			}
			s.phaseCounts[prevIdx]--
		} else if prev, ok := s.activeTasks[key]; ok {
			s.subtractActiveLocked(key.namespace, prev)
			delete(s.activeTasks, key)
		}
		s.terminalTasks[key] = pIdx
		s.phaseCounts[pIdx]++
		s.invalidateSnapshotLocked()
		s.mu.Unlock()
		return
	}

	var stackBuckets [8]gpuBucket
	var activeGPUs int64
	var buckets []gpuBucket
	if phase == trainingv1alpha1.PhaseRunning || phase == trainingv1alpha1.PhaseDebugHolding {
		activeGPUs, buckets = s.computeRoleGPUBuckets(t, stackBuckets[:0])
	}

	s.mu.RLock()
	if prev, ok := s.activeTasks[key]; ok &&
		prev.phaseIdx == pIdx &&
		prev.activeGPUs == activeGPUs &&
		bucketsEqual(prev.gpuBuckets, buckets) &&
		excludedNodesMatch(prev.excludedNodes, t.Status.ExcludedNodes) {
		s.mu.RUnlock()
		return
	}
	s.mu.RUnlock()

	var storedBuckets []gpuBucket
	if len(buckets) > 0 {
		storedBuckets = make([]gpuBucket, len(buckets))
		copy(storedBuckets, buckets)
	}
	var excl []string
	if len(t.Status.ExcludedNodes) > 0 {
		excl = dedupNonEmpty(t.Status.ExcludedNodes)
	}
	next := activeTaskEntry{
		phaseIdx:      pIdx,
		activeGPUs:    activeGPUs,
		gpuBuckets:    storedBuckets,
		excludedNodes: excl,
	}

	s.mu.Lock()
	if prev, ok := s.activeTasks[key]; ok {
		s.subtractActiveLocked(key.namespace, prev)
	} else if prevIdx, ok := s.terminalTasks[key]; ok {
		s.phaseCounts[prevIdx]--
		delete(s.terminalTasks, key)
	}
	s.activeTasks[key] = next
	s.addActiveLocked(key.namespace, next)
	s.invalidateSnapshotLocked()
	s.mu.Unlock()
}

// Delete removes a deleted TrainTask from aggregate counters.
func (s *Store) Delete(namespace, name string) {
	key := taskKey{namespace: namespace, name: name}
	s.mu.Lock()
	if prev, ok := s.activeTasks[key]; ok {
		s.subtractActiveLocked(namespace, prev)
		delete(s.activeTasks, key)
		s.invalidateSnapshotLocked()
	} else if prevIdx, ok := s.terminalTasks[key]; ok {
		s.phaseCounts[prevIdx]--
		delete(s.terminalTasks, key)
		s.invalidateSnapshotLocked()
	}
	s.mu.Unlock()
}

func (s *Store) computeRoleGPUBuckets(t *trainingv1alpha1.TrainTask, dst []gpuBucket) (int64, []gpuBucket) {
	if len(t.Status.Roles) > 0 {
		var total int64
		for i := range t.Status.Roles {
			r := &t.Status.Roles[i]
			if r.GPUs <= 0 {
				continue
			}
			roleGPUs := int64(max(r.Replicas, 1)) * int64(r.GPUs)
			gt := r.GPUType
			if gt == "" {
				gt = unknownLabel
			} else {
				gt = s.gpuTypeLabels.sanitize(gt)
			}
			merged := false
			for j := range dst {
				if dst[j].gpuType == gt {
					dst[j].count += roleGPUs
					merged = true
					break
				}
			}
			if !merged {
				dst = append(dst, gpuBucket{gpuType: gt, count: roleGPUs})
			}
			total += roleGPUs
		}
		if total > 0 {
			return total, dst
		}
	}
	total := taskActiveGPUs(t, s.gpuResourceNames)
	if total <= 0 {
		return 0, nil
	}
	return total, append(dst[:0], gpuBucket{gpuType: unknownLabel, count: total})
}

func bucketsEqual(a, b []gpuBucket) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func excludedNodesMatch(prev, raw []string) bool {
	if len(prev) == 0 && len(raw) == 0 {
		return true
	}
	if len(raw) == 0 {
		return false
	}
	// Verify every non-empty element in raw appears in prev and count unique matches.
	if len(prev) == len(raw) {
		exact := true
		for i := range raw {
			if raw[i] != prev[i] {
				exact = false
				break
			}
		}
		if exact {
			return true
		}
	}
	matched := 0
	for _, want := range prev {
		if !slices.Contains(raw, want) {
			return false
		}
		matched++
	}
	for _, n := range raw {
		if n != "" && !slices.Contains(prev, n) {
			return false
		}
	}
	return matched == len(prev)
}

func dedupNonEmpty(nodes []string) []string {
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		if n == "" || slices.Contains(out, n) {
			continue
		}
		out = append(out, n)
	}
	return out
}

func (s *Store) addActiveLocked(ns string, e activeTaskEntry) {
	s.phaseCounts[e.phaseIdx]++
	s.activeGPUs += e.activeGPUs
	for _, b := range e.gpuBuckets {
		if b.count > 0 {
			s.activeGPUsByNS[nsGPUKey{ns: ns, gpuType: b.gpuType}] += b.count
		}
	}
	for _, node := range e.excludedNodes {
		s.excludedNodeRefs[node]++
	}
	s.excludedNodes = int64(len(s.excludedNodeRefs))
}

func (s *Store) subtractActiveLocked(ns string, e activeTaskEntry) {
	s.phaseCounts[e.phaseIdx]--
	s.activeGPUs -= e.activeGPUs
	for _, b := range e.gpuBuckets {
		if b.count > 0 {
			k := nsGPUKey{ns: ns, gpuType: b.gpuType}
			s.activeGPUsByNS[k] -= b.count
			if s.activeGPUsByNS[k] <= 0 {
				delete(s.activeGPUsByNS, k)
			}
		}
	}
	for _, node := range e.excludedNodes {
		if c := s.excludedNodeRefs[node] - 1; c <= 0 {
			delete(s.excludedNodeRefs, node)
		} else {
			s.excludedNodeRefs[node] = c
		}
	}
	s.excludedNodes = int64(len(s.excludedNodeRefs))
}

func (s *Store) invalidateSnapshotLocked() {
	s.version.Add(1)
	s.snapshot.Store(nil)
}

// Describe implements prometheus.Collector.
func (s *Store) Describe(ch chan<- *prometheus.Desc) {
	ch <- tasksDesc
	ch <- activeGPUsDesc
	ch <- activeGPUsByNamespaceDesc
	ch <- excludedNodesDesc
}

// Collect implements prometheus.Collector via lock-free RCU snapshots when unchanged,
// and emits nothing on non-leader HA replicas.
func (s *Store) Collect(ch chan<- prometheus.Metric) {
	if s == nil || !s.isLeader.Load() {
		return
	}
	curVer := s.version.Load()
	snap := s.snapshot.Load()
	if snap == nil || snap.version != curVer {
		snap = s.buildSnapshot()
	}
	for _, m := range snap.metrics {
		ch <- m
	}
}

func (s *Store) buildSnapshot() *metricsSnapshot {
	s.mu.RLock()
	ver := s.version.Load()
	out := make([]prometheus.Metric, 0, len(allPhases)+2+len(s.activeGPUsByNS))
	for i, p := range allPhases {
		out = append(out, prometheus.MustNewConstMetric(tasksDesc, prometheus.GaugeValue, float64(s.phaseCounts[i]), string(p)))
	}
	out = append(out, prometheus.MustNewConstMetric(activeGPUsDesc, prometheus.GaugeValue, float64(s.activeGPUs)))
	out = append(out, prometheus.MustNewConstMetric(excludedNodesDesc, prometheus.GaugeValue, float64(s.excludedNodes)))
	for k, v := range s.activeGPUsByNS {
		if v > 0 {
			out = append(out, prometheus.MustNewConstMetric(activeGPUsByNamespaceDesc, prometheus.GaugeValue, float64(v), k.ns, k.gpuType))
		}
	}
	s.mu.RUnlock()

	snap := &metricsSnapshot{version: ver, metrics: out}
	if s.version.Load() == ver {
		s.snapshot.Store(snap)
	}
	return snap
}
