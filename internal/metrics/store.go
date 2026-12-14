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
	namespace             string
	name                  string
	phase                 trainjobv1alpha1.TrainTaskPhase
	capacityType          string
	runID                 int32
	activeGPUs            float64
	gpuType               string
	excludedNodes         float64
	persistedMeteredSec   int64
	persistedMeteredGPU   int64
	openSegmentStart      time.Time
	openSegmentTotalGPUs  int64
	hasOpenSegment        bool
	completionTime        time.Time
	hasCompletionTime     bool
	isTerminal            bool
	lastComputedGPUCredit float64
}

// Store maintains O(1) incrementally updated aggregate metrics from Informer
// events so Prometheus scrapes never perform O(N) cache Lists or deep copies.
type Store struct {
	mu                        sync.RWMutex
	tasks                     map[string]taskEntry
	phaseCounts               map[trainjobv1alpha1.TrainTaskPhase]float64
	activeGPUs                float64
	activeGPUsByNS            map[nsGPUKey]float64
	excludedNodes             float64
	nsPersistedGPUSeconds     map[string]float64
	nsTierPersistedGPUSeconds map[nsTierKey]float64
	openSegments              map[string]taskEntry
	disablePerTaskSeries      bool
	Now                       func() time.Time
}

// NewStore constructs an incremental metrics store. When disablePerTaskSeries is
// true, per-task gauges are omitted so Prometheus cardinality stays O(namespaces).
func NewStore(disablePerTaskSeries bool) *Store {
	return &Store{
		tasks:                     make(map[string]taskEntry, 128),
		phaseCounts:               make(map[trainjobv1alpha1.TrainTaskPhase]float64, len(allPhases)),
		activeGPUsByNS:            make(map[nsGPUKey]float64, 16),
		nsPersistedGPUSeconds:     make(map[string]float64, 16),
		nsTierPersistedGPUSeconds: make(map[nsTierKey]float64, 16),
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

// Upsert incrementally updates aggregate counters for task t.
func (s *Store) Upsert(t *trainjobv1alpha1.TrainTask) {
	key := t.Namespace + "/" + t.Name
	next := buildTaskEntry(t)

	s.mu.Lock()
	if prev, exists := s.tasks[key]; exists {
		s.subtractLocked(key, prev)
	}
	s.tasks[key] = next
	s.addLocked(key, next)
	s.mu.Unlock()
}

// Delete removes a deleted TrainTask from aggregate counters.
func (s *Store) Delete(namespace, name string) {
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

	var activeGPUs float64
	if phase == trainjobv1alpha1.PhaseRunning || phase == trainjobv1alpha1.PhaseDebugHolding {
		activeGPUs = float64(taskActiveGPUs(t))
	}
	var excl float64
	if !phase.IsTerminal() {
		excl = float64(len(t.Status.ExcludedNodes))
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
		namespace:             t.Namespace,
		name:                  t.Name,
		phase:                 phase,
		capacityType:          string(t.Spec.EffectiveCapacityType()),
		runID:                 max(t.Status.RunID, t.Spec.RunID),
		activeGPUs:            activeGPUs,
		gpuType:               gpuType,
		excludedNodes:         excl,
		persistedMeteredSec:   persistedSec,
		persistedMeteredGPU:   persistedGPU,
		openSegmentStart:      openStart,
		openSegmentTotalGPUs:  openTotalGPUs,
		hasOpenSegment:        hasOpen,
		isTerminal:            phase.IsTerminal(),
		lastComputedGPUCredit: float64(persistedGPU),
	}
	if t.Status.CompletionTime != nil {
		e.hasCompletionTime = true
		e.completionTime = t.Status.CompletionTime.Time
	}
	return e
}

func (s *Store) addLocked(key string, e taskEntry) {
	s.phaseCounts[e.phase]++
	s.activeGPUs += e.activeGPUs
	if e.activeGPUs > 0 {
		s.activeGPUsByNS[nsGPUKey{ns: e.namespace, gpuType: e.gpuType}] += e.activeGPUs
	}
	s.excludedNodes += e.excludedNodes
	s.nsPersistedGPUSeconds[e.namespace] += e.lastComputedGPUCredit
	s.nsTierPersistedGPUSeconds[nsTierKey{ns: e.namespace, tier: e.capacityType}] += e.lastComputedGPUCredit
	if e.hasOpenSegment {
		s.openSegments[key] = e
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
	s.nsPersistedGPUSeconds[e.namespace] -= e.lastComputedGPUCredit
	if s.nsPersistedGPUSeconds[e.namespace] <= 0 {
		delete(s.nsPersistedGPUSeconds, e.namespace)
	}
	tk := nsTierKey{ns: e.namespace, tier: e.capacityType}
	s.nsTierPersistedGPUSeconds[tk] -= e.lastComputedGPUCredit
	if s.nsTierPersistedGPUSeconds[tk] <= 0 {
		delete(s.nsTierPersistedGPUSeconds, tk)
	}
	delete(s.openSegments, key)
}

// Describe implements prometheus.Collector.
func (s *Store) Describe(ch chan<- *prometheus.Desc) {
	ch <- tasksDesc
	ch <- activeGPUsDesc
	ch <- excludedNodesDesc
	ch <- meteredSecondsDesc
	ch <- meteredGPUSecondsDesc
	ch <- namespaceMeteredGPUSecondsDesc
	ch <- namespaceMeteredGPUSecondsByTierDesc
	ch <- activeGPUsByNamespaceDesc
}

// Collect implements prometheus.Collector in O(namespaces + openSegments) when
// per-task series are disabled, without listing from the Informer cache.
func (s *Store) Collect(ch chan<- prometheus.Metric) {
	now := time.Now()
	if s.Now != nil {
		now = s.Now()
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, p := range allPhases {
		ch <- prometheus.MustNewConstMetric(tasksDesc, prometheus.GaugeValue, s.phaseCounts[p], string(p))
	}
	ch <- prometheus.MustNewConstMetric(activeGPUsDesc, prometheus.GaugeValue, s.activeGPUs)
	ch <- prometheus.MustNewConstMetric(excludedNodesDesc, prometheus.GaugeValue, s.excludedNodes)

	for k, total := range s.activeGPUsByNS {
		ch <- prometheus.MustNewConstMetric(activeGPUsByNamespaceDesc, prometheus.GaugeValue, total, k.ns, k.gpuType)
	}

	var nsLiveDelta map[string]float64
	var nsTierLiveDelta map[nsTierKey]float64
	if len(s.openSegments) > 0 {
		nsLiveDelta = make(map[string]float64, len(s.openSegments))
		nsTierLiveDelta = make(map[nsTierKey]float64, len(s.openSegments))
		for _, e := range s.openSegments {
			sec := max(int64(now.Sub(e.openSegmentStart).Seconds()), 0)
			deltaGPU := float64(sec * e.openSegmentTotalGPUs)
			nsLiveDelta[e.namespace] += deltaGPU
			nsTierLiveDelta[nsTierKey{ns: e.namespace, tier: e.capacityType}] += deltaGPU
		}
	}
	for ns, total := range s.nsPersistedGPUSeconds {
		if nsLiveDelta != nil {
			total += nsLiveDelta[ns]
			delete(nsLiveDelta, ns)
		}
		ch <- prometheus.MustNewConstMetric(namespaceMeteredGPUSecondsDesc, prometheus.GaugeValue, total, ns)
	}
	for ns, delta := range nsLiveDelta {
		ch <- prometheus.MustNewConstMetric(namespaceMeteredGPUSecondsDesc, prometheus.GaugeValue, delta, ns)
	}
	for tk, total := range s.nsTierPersistedGPUSeconds {
		if nsTierLiveDelta != nil {
			total += nsTierLiveDelta[tk]
			delete(nsTierLiveDelta, tk)
		}
		ch <- prometheus.MustNewConstMetric(namespaceMeteredGPUSecondsByTierDesc, prometheus.GaugeValue, total, tk.ns, tk.tier)
	}
	for tk, delta := range nsTierLiveDelta {
		ch <- prometheus.MustNewConstMetric(namespaceMeteredGPUSecondsByTierDesc, prometheus.GaugeValue, delta, tk.ns, tk.tier)
	}

	if s.disablePerTaskSeries {
		return
	}

	for _, e := range s.tasks {
		if e.isTerminal && e.hasCompletionTime && now.Sub(e.completionTime) > terminalSeriesRetention {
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
		ch <- prometheus.MustNewConstMetric(meteredSecondsDesc, prometheus.GaugeValue, float64(sec), e.namespace, e.name, rid)
		ch <- prometheus.MustNewConstMetric(meteredGPUSecondsDesc, prometheus.GaugeValue, float64(gpuSec), e.namespace, e.name, rid)
	}
}
