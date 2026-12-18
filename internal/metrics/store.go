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

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/client-go/tools/cache"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

type nsGPUKey struct {
	ns      string
	gpuType string
}

type taskEntry struct {
	namespace     string
	phase         trainingv1alpha1.TrainTaskPhase
	activeGPUs    int64
	gpuByType     map[string]int64
	excludedNodes []string
}

// Store maintains exact int64 O(1) incrementally updated control-plane metrics
// from Informer events so Prometheus scrapes never perform O(N) cache Lists.
type Store struct {
	mu               sync.RWMutex
	tasks            map[string]taskEntry
	phaseCounts      map[trainingv1alpha1.TrainTaskPhase]int64
	activeGPUs       int64
	activeGPUsByNS   map[nsGPUKey]int64
	excludedNodeRefs map[string]int
	excludedNodes    int64
}

// NewStore constructs an incremental control-plane metrics store.
func NewStore() *Store {
	return &Store{
		tasks:            make(map[string]taskEntry, 128),
		phaseCounts:      make(map[trainingv1alpha1.TrainTaskPhase]int64, len(allPhases)),
		activeGPUsByNS:   make(map[nsGPUKey]int64, 16),
		excludedNodeRefs: make(map[string]int, 16),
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
func (s *Store) Upsert(t *trainingv1alpha1.TrainTask) {
	key := t.Namespace + "/" + t.Name
	next := buildTaskEntry(t)

	s.mu.Lock()
	if prev, exists := s.tasks[key]; exists {
		s.subtractLocked(prev)
	}
	s.tasks[key] = next
	s.addLocked(next)
	s.mu.Unlock()
}

// Delete removes a deleted TrainTask from aggregate counters.
func (s *Store) Delete(namespace, name string) {
	key := namespace + "/" + name
	s.mu.Lock()
	if prev, exists := s.tasks[key]; exists {
		s.subtractLocked(prev)
		delete(s.tasks, key)
	}
	s.mu.Unlock()
}

func buildTaskEntry(t *trainingv1alpha1.TrainTask) taskEntry {
	phase := t.Status.Phase
	if phase == "" {
		phase = trainingv1alpha1.PhaseQueued
	}

	var activeGPUs int64
	var gpuByType map[string]int64
	if phase == trainingv1alpha1.PhaseRunning || phase == trainingv1alpha1.PhaseDebugHolding {
		activeGPUs, gpuByType = computeRoleGPUBuckets(t)
	}
	var excl []string
	if !phase.IsTerminal() && len(t.Status.ExcludedNodes) > 0 {
		excl = dedupNonEmpty(t.Status.ExcludedNodes)
	}

	return taskEntry{
		namespace:     t.Namespace,
		phase:         phase,
		activeGPUs:    activeGPUs,
		gpuByType:     gpuByType,
		excludedNodes: excl,
	}
}

func computeRoleGPUBuckets(t *trainingv1alpha1.TrainTask) (int64, map[string]int64) {
	if len(t.Status.Roles) > 0 {
		var total int64
		buckets := make(map[string]int64, len(t.Status.Roles))
		for i := range t.Status.Roles {
			r := &t.Status.Roles[i]
			if r.GPUs <= 0 {
				continue
			}
			roleGPUs := int64(max(r.Replicas, 1)) * int64(r.GPUs)
			gt := r.GPUType
			if gt == "" {
				gt = unknownLabel
			}
			buckets[gt] += roleGPUs
			total += roleGPUs
		}
		if total > 0 {
			return total, buckets
		}
	}
	total := taskActiveGPUs(t)
	if total <= 0 {
		return 0, nil
	}
	return total, map[string]int64{unknownLabel: total}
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

func (s *Store) addLocked(e taskEntry) {
	s.phaseCounts[e.phase]++
	s.activeGPUs += e.activeGPUs
	for gt, count := range e.gpuByType {
		if count > 0 {
			s.activeGPUsByNS[nsGPUKey{ns: e.namespace, gpuType: gt}] += count
		}
	}
	for _, node := range e.excludedNodes {
		s.excludedNodeRefs[node]++
	}
	s.excludedNodes = int64(len(s.excludedNodeRefs))
}

func (s *Store) subtractLocked(e taskEntry) {
	s.phaseCounts[e.phase]--
	s.activeGPUs -= e.activeGPUs
	for gt, count := range e.gpuByType {
		if count > 0 {
			k := nsGPUKey{ns: e.namespace, gpuType: gt}
			s.activeGPUsByNS[k] -= count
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

// Describe implements prometheus.Collector.
func (s *Store) Describe(ch chan<- *prometheus.Desc) {
	ch <- tasksDesc
	ch <- activeGPUsDesc
	ch <- activeGPUsByNamespaceDesc
	ch <- excludedNodesDesc
}

// Collect implements prometheus.Collector in O(namespaces) without holding locks during channel sends.
func (s *Store) Collect(ch chan<- prometheus.Metric) {
	s.mu.RLock()
	out := make([]prometheus.Metric, 0, len(allPhases)+2+len(s.activeGPUsByNS))
	for _, p := range allPhases {
		out = append(out, prometheus.MustNewConstMetric(tasksDesc, prometheus.GaugeValue, float64(s.phaseCounts[p]), string(p)))
	}
	out = append(out, prometheus.MustNewConstMetric(activeGPUsDesc, prometheus.GaugeValue, float64(s.activeGPUs)))
	out = append(out, prometheus.MustNewConstMetric(excludedNodesDesc, prometheus.GaugeValue, float64(s.excludedNodes)))
	for k, v := range s.activeGPUsByNS {
		if v > 0 {
			out = append(out, prometheus.MustNewConstMetric(activeGPUsByNamespaceDesc, prometheus.GaugeValue, float64(v), k.ns, k.gpuType))
		}
	}
	s.mu.RUnlock()

	for _, m := range out {
		ch <- m
	}
}
