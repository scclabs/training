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
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/client-go/tools/cache"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

type nsGPUKey struct {
	ns      string
	gpuType string
}

type nsTierKey struct {
	ns   string
	tier string
}

type taskEntry struct {
	namespace            string
	name                 string
	phase                trainjobv1alpha1.TrainTaskPhase
	capacityType         string
	runID                int32
	activeGPUs           int64
	gpuType              string
	excludedNodes        int64
	persistedMeteredSec  int64
	persistedMeteredGPU  int64
	openSegmentStart     time.Time
	openSegmentTotalGPUs int64
	hasOpenSegment       bool
	completionTime       time.Time
	hasCompletionTime    bool
	isTerminal           bool
}

// Store maintains exact int64 O(1) incrementally updated aggregate metrics from
// Informer events so Prometheus scrapes never perform O(N) cache Lists or suffer
// floating-point drift, and per-task scrapes only scan active/recent tasks.
type Store struct {
	mu                        sync.RWMutex
	tasks                     map[string]taskEntry
	recentPerTask             map[string]taskEntry
	phaseCounts               map[trainjobv1alpha1.TrainTaskPhase]int64
	activeGPUs                int64
	activeGPUsByNS            map[nsGPUKey]int64
	excludedNodes             int64
	nsPersistedGPUSeconds     map[string]int64
	nsTierPersistedGPUSeconds map[nsTierKey]int64
	openSegments              map[string]taskEntry
	disablePerTaskSeries      bool
	ShardFilter               func(namespace, name string) bool
	Now                       func() time.Time
}

// NewStore constructs an incremental metrics store. When disablePerTaskSeries is
// true, per-task gauges are omitted so Prometheus cardinality stays O(namespaces).
func NewStore(disablePerTaskSeries bool) *Store {
	return &Store{
		tasks:                     make(map[string]taskEntry, 128),
		recentPerTask:             make(map[string]taskEntry, 64),
		phaseCounts:               make(map[trainjobv1alpha1.TrainTaskPhase]int64, len(allPhases)),
		activeGPUsByNS:            make(map[nsGPUKey]int64, 16),
		nsPersistedGPUSeconds:     make(map[string]int64, 16),
		nsTierPersistedGPUSeconds: make(map[nsTierKey]int64, 16),
		openSegments:              make(map[string]taskEntry, 32),
		disablePerTaskSeries:      disablePerTaskSeries,
	}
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

func extractTask(obj any) (*trainjobv1alpha1.TrainTask, bool) {
	if t, ok := obj.(*trainjobv1alpha1.TrainTask); ok {
		return t, true
	}
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if t, ok := d.Obj.(*trainjobv1alpha1.TrainTask); ok {
			return t, true
		}
	}
	return nil, false
}

func (s *Store) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// Upsert incrementally updates aggregate counters for task t.
func (s *Store) Upsert(t *trainjobv1alpha1.TrainTask) {
	if s.ShardFilter != nil && !s.ShardFilter(t.Namespace, t.Name) {
		return
	}
	key := t.Namespace + "/" + t.Name
	next := buildTaskEntry(t)
	now := s.now()

	s.mu.Lock()
	if prev, exists := s.tasks[key]; exists {
		s.subtractLocked(key, prev)
	}
	s.tasks[key] = next
	s.addLocked(key, next, now)
	s.mu.Unlock()
}

// Delete removes a deleted TrainTask from aggregate counters.
func (s *Store) Delete(namespace, name string) {
	if s.ShardFilter != nil && !s.ShardFilter(namespace, name) {
		return
	}
	key := namespace + "/" + name
	s.mu.Lock()
	if prev, exists := s.tasks[key]; exists {
		s.subtractLocked(key, prev)
		delete(s.tasks, key)
	}
	s.mu.Unlock()
}

func buildTaskEntry(t *trainjobv1alpha1.TrainTask) taskEntry {
	phase := t.Status.Phase
	if phase == "" {
		phase = trainjobv1alpha1.PhaseQueued
	}
	gpuType := t.Status.GPUType
	if gpuType == "" {
		gpuType = t.Spec.GPUType
	}
	if gpuType == "" {
		gpuType = "unknown"
	}

	var activeGPUs int64
	if phase == trainjobv1alpha1.PhaseRunning || phase == trainjobv1alpha1.PhaseDebugHolding {
		activeGPUs = taskActiveGPUs(t)
	}
	var excl int64
	if !phase.IsTerminal() {
		excl = int64(len(t.Status.ExcludedNodes))
	}

	persistedSec := t.Status.ArchivedMeteredSeconds
	persistedGPU := t.Status.ArchivedMeteredGPUSeconds
	var hasOpen bool
	var openStart time.Time
	var openTotalGPUs int64
	if len(t.Status.Segments) == 0 && persistedSec == 0 && persistedGPU == 0 {
		persistedSec = t.Status.MeteredSeconds
		persistedGPU = t.Status.MeteredGPUSeconds
	} else {
		for i := range t.Status.Segments {
			seg := &t.Status.Segments[i]
			if seg.EndedAt == nil && t.Status.SegmentStartedAt != nil {
				hasOpen = true
				openStart = t.Status.SegmentStartedAt.Time
				openTotalGPUs = seg.EffectiveTotalGPUs()
				continue
			}
			persistedSec += seg.MeteredSeconds
			persistedGPU += seg.MeteredSeconds * seg.EffectiveTotalGPUs()
		}
	}

	e := taskEntry{
		namespace:            t.Namespace,
		name:                 t.Name,
		phase:                phase,
		capacityType:         string(t.Spec.EffectiveCapacityType()),
		runID:                max(t.Status.RunID, t.Spec.RunID),
		activeGPUs:           activeGPUs,
		gpuType:              gpuType,
		excludedNodes:        excl,
		persistedMeteredSec:  persistedSec,
		persistedMeteredGPU:  persistedGPU,
		openSegmentStart:     openStart,
		openSegmentTotalGPUs: openTotalGPUs,
		hasOpenSegment:       hasOpen,
		isTerminal:           phase.IsTerminal(),
	}
	if t.Status.CompletionTime != nil {
		e.hasCompletionTime = true
		e.completionTime = t.Status.CompletionTime.Time
	}
	return e
}

func (s *Store) addLocked(key string, e taskEntry, now time.Time) {
	s.phaseCounts[e.phase]++
	s.activeGPUs += e.activeGPUs
	if e.activeGPUs > 0 {
		s.activeGPUsByNS[nsGPUKey{ns: e.namespace, gpuType: e.gpuType}] += e.activeGPUs
	}
	s.excludedNodes += e.excludedNodes
	s.nsPersistedGPUSeconds[e.namespace] += e.persistedMeteredGPU
	s.nsTierPersistedGPUSeconds[nsTierKey{ns: e.namespace, tier: e.capacityType}] += e.persistedMeteredGPU
	if e.hasOpenSegment {
		s.openSegments[key] = e
	}
	if !s.disablePerTaskSeries && (!e.isTerminal || !e.hasCompletionTime || now.Sub(e.completionTime) <= terminalSeriesRetention) {
		s.recentPerTask[key] = e
	}
}

func (s *Store) subtractLocked(key string, e taskEntry) {
	s.phaseCounts[e.phase]--
	s.activeGPUs -= e.activeGPUs
	if e.activeGPUs > 0 {
		k := nsGPUKey{ns: e.namespace, gpuType: e.gpuType}
		s.activeGPUsByNS[k] -= e.activeGPUs
		if s.activeGPUsByNS[k] <= 0 {
			delete(s.activeGPUsByNS, k)
		}
	}
	s.excludedNodes -= e.excludedNodes
	s.nsPersistedGPUSeconds[e.namespace] -= e.persistedMeteredGPU
	if s.nsPersistedGPUSeconds[e.namespace] <= 0 {
		delete(s.nsPersistedGPUSeconds, e.namespace)
	}
	tk := nsTierKey{ns: e.namespace, tier: e.capacityType}
	s.nsTierPersistedGPUSeconds[tk] -= e.persistedMeteredGPU
	if s.nsTierPersistedGPUSeconds[tk] <= 0 {
		delete(s.nsTierPersistedGPUSeconds, tk)
	}
	delete(s.openSegments, key)
	delete(s.recentPerTask, key)
}

// Describe implements prometheus.Collector.
func (s *Store) Describe(ch chan<- *prometheus.Desc) {
	ch <- tasksDesc
	ch <- activeGPUsDesc
	ch <- excludedNodesDesc
	if !s.disablePerTaskSeries {
		ch <- meteredSecondsDesc
		ch <- meteredGPUSecondsDesc
	}
	ch <- namespaceMeteredGPUSecondsDesc
	ch <- namespaceMeteredGPUSecondsByTierDesc
	ch <- activeGPUsByNamespaceDesc
}

// Collect implements prometheus.Collector in O(namespaces + openSegments) when
// per-task series are disabled, and O(recentPerTask) when enabled, never scanning
// expired historical tasks or listing from the Informer cache. Metrics are built
// into a slice while holding the read lock and sent to ch after releasing it so
// slow scrapes never stall Informer Upsert/Delete writers.
func (s *Store) Collect(ch chan<- prometheus.Metric) {
	now := s.now()

	s.mu.RLock()
	capHint := len(allPhases) + 2 + len(s.activeGPUsByNS) +
		len(s.nsPersistedGPUSeconds) + len(s.nsTierPersistedGPUSeconds) + len(s.openSegments)*2
	if !s.disablePerTaskSeries {
		capHint += len(s.recentPerTask) * 2
	}
	metrics := make([]prometheus.Metric, 0, capHint)

	for _, p := range allPhases {
		metrics = append(metrics,
			prometheus.MustNewConstMetric(tasksDesc, prometheus.GaugeValue, float64(s.phaseCounts[p]), string(p)))
	}
	metrics = append(metrics,
		prometheus.MustNewConstMetric(activeGPUsDesc, prometheus.GaugeValue, float64(s.activeGPUs)),
		prometheus.MustNewConstMetric(excludedNodesDesc, prometheus.GaugeValue, float64(s.excludedNodes)),
	)

	for k, total := range s.activeGPUsByNS {
		metrics = append(metrics,
			prometheus.MustNewConstMetric(activeGPUsByNamespaceDesc, prometheus.GaugeValue, float64(total), k.ns, k.gpuType))
	}

	var nsLiveDelta map[string]int64
	var nsTierLiveDelta map[nsTierKey]int64
	if len(s.openSegments) > 0 {
		nsLiveDelta = make(map[string]int64, len(s.openSegments))
		nsTierLiveDelta = make(map[nsTierKey]int64, len(s.openSegments))
		for _, e := range s.openSegments {
			sec := max(int64(now.Sub(e.openSegmentStart).Seconds()), 0)
			deltaGPU := sec * e.openSegmentTotalGPUs
			nsLiveDelta[e.namespace] += deltaGPU
			nsTierLiveDelta[nsTierKey{ns: e.namespace, tier: e.capacityType}] += deltaGPU
		}
	}
	for ns, total := range s.nsPersistedGPUSeconds {
		if nsLiveDelta != nil {
			total += nsLiveDelta[ns]
			delete(nsLiveDelta, ns)
		}
		metrics = append(metrics,
			prometheus.MustNewConstMetric(namespaceMeteredGPUSecondsDesc, prometheus.GaugeValue, float64(total), ns))
	}
	for ns, delta := range nsLiveDelta {
		metrics = append(metrics,
			prometheus.MustNewConstMetric(namespaceMeteredGPUSecondsDesc, prometheus.GaugeValue, float64(delta), ns))
	}
	for tk, total := range s.nsTierPersistedGPUSeconds {
		if nsTierLiveDelta != nil {
			total += nsTierLiveDelta[tk]
			delete(nsTierLiveDelta, tk)
		}
		metrics = append(metrics,
			prometheus.MustNewConstMetric(namespaceMeteredGPUSecondsByTierDesc, prometheus.GaugeValue, float64(total), tk.ns, tk.tier))
	}
	for tk, delta := range nsTierLiveDelta {
		metrics = append(metrics,
			prometheus.MustNewConstMetric(namespaceMeteredGPUSecondsByTierDesc, prometheus.GaugeValue, float64(delta), tk.ns, tk.tier))
	}

	var expiredKeys []string
	if !s.disablePerTaskSeries {
		for key, e := range s.recentPerTask {
			if e.isTerminal && e.hasCompletionTime && now.Sub(e.completionTime) > terminalSeriesRetention {
				expiredKeys = append(expiredKeys, key)
				continue
			}
			sec := e.persistedMeteredSec
			gpuSec := e.persistedMeteredGPU
			if e.hasOpenSegment {
				openSec := max(int64(now.Sub(e.openSegmentStart).Seconds()), 0)
				sec += openSec
				gpuSec += openSec * e.openSegmentTotalGPUs
			}
			rid := runIDLabel(e.runID)
			metrics = append(metrics,
				prometheus.MustNewConstMetric(meteredSecondsDesc, prometheus.GaugeValue, float64(sec), e.namespace, e.name, rid),
				prometheus.MustNewConstMetric(meteredGPUSecondsDesc, prometheus.GaugeValue, float64(gpuSec), e.namespace, e.name, rid),
			)
		}
	}
	s.mu.RUnlock()

	for _, m := range metrics {
		ch <- m
	}

	if len(expiredKeys) > 0 {
		s.mu.Lock()
		for _, k := range expiredKeys {
			if cur, ok := s.recentPerTask[k]; ok && cur.isTerminal && cur.hasCompletionTime &&
				now.Sub(cur.completionTime) > terminalSeriesRetention {
				delete(s.recentPerTask, k)
			}
		}
		s.mu.Unlock()
	}
}
