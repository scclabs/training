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

// Package metrics registers Prometheus metrics for TrainJob.
package metrics

import (
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

// terminalSeriesRetention bounds how long completed tasks emit per-task metered
// series when per-task metrics are explicitly enabled.
const terminalSeriesRetention = time.Hour

var (
	// RoundTerminationsTotal counts ended rounds by end reason.
	RoundTerminationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "trainjob_round_terminations_total",
		Help: "Total number of ended training rounds partitioned by end reason.",
	}, []string{"reason"})

	// TaskTerminalTotal counts terminal transitions by phase and reason.
	TaskTerminalTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "trainjob_task_terminal_total",
		Help: "Total number of TrainTasks entering a terminal phase.",
	}, []string{"phase", "reason"})

	// QueueWaitSeconds observes how long a round waited in the queue before admission.
	QueueWaitSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "trainjob_queue_wait_seconds",
		Help:    "Duration in seconds a TrainTask round waited in queue before admission.",
		Buckets: []float64{1, 5, 15, 30, 60, 180, 600, 1800, 3600, 14400, 43200, 86400},
	}, []string{"queue"})

	// StartupSeconds observes how long a round took from admission to all workers Running.
	StartupSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "trainjob_startup_seconds",
		Help:    "Duration in seconds from admission until all workers are Running.",
		Buckets: []float64{5, 15, 30, 60, 120, 180, 300, 600, 900},
	}, []string{"instance_type"})

	registerOnce sync.Once
)

// RegisterWithCollector registers counters, histograms, and the O(1) incremental
// metrics Store on the controller-runtime Prometheus registry.
func RegisterWithCollector(collector prometheus.Collector) {
	registerOnce.Do(func() {
		ctrlmetrics.Registry.MustRegister(
			RoundTerminationsTotal,
			TaskTerminalTotal,
			QueueWaitSeconds,
			StartupSeconds,
		)
		if collector != nil {
			ctrlmetrics.Registry.MustRegister(collector)
		}
	})
}

var allPhases = []trainjobv1alpha1.TrainTaskPhase{
	trainjobv1alpha1.PhaseQueued,
	trainjobv1alpha1.PhaseStarting,
	trainjobv1alpha1.PhaseRunning,
	trainjobv1alpha1.PhaseDebugHolding,
	trainjobv1alpha1.PhaseRecovering,
	trainjobv1alpha1.PhaseSucceeded,
	trainjobv1alpha1.PhaseFailed,
	trainjobv1alpha1.PhaseStopped,
	trainjobv1alpha1.PhaseInterrupted,
}

var smallRunIDs = func() [65]string {
	var table [65]string
	for i := range table {
		table[i] = strconv.Itoa(i)
	}
	return table
}()

func runIDLabel(id int32) string {
	if id >= 0 && int(id) < len(smallRunIDs) {
		return smallRunIDs[id]
	}
	return strconv.Itoa(int(id))
}

const labelNamespace = "namespace"

var (
	tasksDesc = prometheus.NewDesc(
		"trainjob_tasks",
		"Current number of TrainTasks by lifecycle phase.",
		[]string{"phase"}, nil,
	)
	activeGPUsDesc = prometheus.NewDesc(
		"trainjob_active_gpus",
		"Total GPUs allocated to currently Running TrainTasks.",
		nil, nil,
	)
	excludedNodesDesc = prometheus.NewDesc(
		"trainjob_excluded_nodes",
		"Number of nodes currently excluded by non-terminal TrainTasks.",
		nil, nil,
	)
	meteredSecondsDesc = prometheus.NewDesc(
		"trainjob_task_metered_seconds",
		"Accumulated metered seconds for an active or recently finished TrainTask run.",
		[]string{labelNamespace, "name", "run_id"}, nil,
	)
	meteredGPUSecondsDesc = prometheus.NewDesc(
		"trainjob_task_metered_gpu_seconds",
		"Accumulated metered GPU-seconds for an active or recently finished TrainTask run.",
		[]string{labelNamespace, "name", "run_id"}, nil,
	)
	namespaceMeteredGPUSecondsDesc = prometheus.NewDesc(
		"trainjob_namespace_metered_gpu_seconds",
		"Total metered GPU-seconds across all TrainTasks in a namespace.",
		[]string{labelNamespace}, nil,
	)
	namespaceMeteredGPUSecondsByTierDesc = prometheus.NewDesc(
		"trainjob_namespace_metered_gpu_seconds_by_tier",
		"Total metered GPU-seconds partitioned by namespace and capacity tier (Guaranteed or Spot).",
		[]string{labelNamespace, "capacity_type"}, nil,
	)
	activeGPUsByNamespaceDesc = prometheus.NewDesc(
		"trainjob_active_gpus_by_namespace",
		"Total GPUs allocated to currently Running TrainTasks partitioned by namespace and GPU type.",
		[]string{labelNamespace, "gpu_type"}, nil,
	)
)

func taskActiveGPUs(t *trainjobv1alpha1.TrainTask) int64 {
	if n := len(t.Status.Segments); n > 0 && t.Status.Segments[n-1].EndedAt == nil {
		if g := t.Status.Segments[n-1].EffectiveTotalGPUs(); g > 0 {
			return g
		}
	}
	if t.Status.ResolvedTotalGPUs > 0 {
		return int64(t.Status.ResolvedTotalGPUs)
	}
	if len(t.Spec.Roles) > 0 {
		var total int64
		for i := range t.Spec.Roles {
			r := &t.Spec.Roles[i]
			g := t.Spec.Resources.GPUsPerWorker
			if r.Resources != nil {
				g = r.Resources.GPUsPerWorker
			}
			total += int64(max(r.Replicas, 1)) * int64(g)
		}
		return total
	}
	gpusPerWorker := t.Spec.Resources.GPUsPerWorker
	if t.Status.Resources != nil {
		gpusPerWorker = t.Status.Resources.GPUsPerWorker
	}
	workers := t.Status.CurrentWorkers
	if workers <= 0 {
		workers = t.Spec.DesiredTotalWorkers()
	}
	return int64(workers) * int64(gpusPerWorker)
}
