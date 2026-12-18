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

// Package metrics registers Prometheus control-plane metrics for Training.
package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const labelReason = "reason"

var (
	// RoundTerminationsTotal counts ended rounds by end reason.
	RoundTerminationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "training_round_terminations_total",
		Help: "Total number of ended training rounds partitioned by end reason.",
	}, []string{labelReason})

	// TaskTerminalTotal counts terminal transitions by phase and reason.
	TaskTerminalTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "training_task_terminal_total",
		Help: "Total number of TrainTasks entering a terminal phase.",
	}, []string{"phase", labelReason})

	// QueueWaitSeconds observes how long a round waited in the queue before admission.
	QueueWaitSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "training_queue_wait_seconds",
		Help:    "Duration in seconds a TrainTask round waited in queue before admission.",
		Buckets: []float64{1, 5, 15, 30, 60, 180, 600, 1800, 3600, 14400, 43200, 86400},
	}, []string{"queue"})

	// StartupSeconds observes how long a round took from admission until startup roles are Running.
	StartupSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "training_startup_seconds",
		Help:    "Duration in seconds from admission until startup roles are Running.",
		Buckets: []float64{5, 15, 30, 60, 120, 180, 300, 600, 900},
	}, []string{"gpu_type"})

	// AdmissionRejectionsTotal counts deterministic JobSet admission rejections by API error reason.
	AdmissionRejectionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "training_admission_rejections_total",
		Help: "Total number of TrainTask rounds rejected by Kubernetes admission webhooks.",
	}, []string{labelReason})

	// NodeReportsTotal counts suspected NodeReport submissions by source and outcome.
	NodeReportsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "training_node_reports_total",
		Help: "Total number of suspected NodeReport submissions partitioned by source and result.",
	}, []string{"source", "result"})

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
			AdmissionRejectionsTotal,
			NodeReportsTotal,
		)
		if collector != nil {
			ctrlmetrics.Registry.MustRegister(collector)
		}
	})
}

var allPhases = []trainingv1alpha1.TrainTaskPhase{
	trainingv1alpha1.PhaseQueued,
	trainingv1alpha1.PhaseStarting,
	trainingv1alpha1.PhaseRunning,
	trainingv1alpha1.PhaseDebugHolding,
	trainingv1alpha1.PhaseRecovering,
	trainingv1alpha1.PhaseSucceeded,
	trainingv1alpha1.PhaseFailed,
	trainingv1alpha1.PhaseStopped,
	trainingv1alpha1.PhaseInterrupted,
}

const labelNamespace = "namespace"

var (
	tasksDesc = prometheus.NewDesc(
		"training_tasks",
		"Current number of TrainTasks by lifecycle phase.",
		[]string{"phase"}, nil,
	)
	activeGPUsDesc = prometheus.NewDesc(
		"training_active_gpus",
		"Total GPUs allocated to currently Running TrainTasks.",
		nil, nil,
	)
	excludedNodesDesc = prometheus.NewDesc(
		"training_excluded_nodes",
		"Number of nodes currently excluded by non-terminal TrainTasks.",
		nil, nil,
	)
	activeGPUsByNamespaceDesc = prometheus.NewDesc(
		"training_active_gpus_by_namespace",
		"Total GPUs allocated to currently Running TrainTasks partitioned by namespace and GPU type.",
		[]string{labelNamespace, "gpu_type"}, nil,
	)
)

func taskActiveGPUs(t *trainingv1alpha1.TrainTask) int64 {
	if t.Status.ResolvedTotalGPUs > 0 {
		return int64(t.Status.ResolvedTotalGPUs)
	}
	if len(t.Status.Roles) > 0 {
		var total int64
		for i := range t.Status.Roles {
			r := &t.Status.Roles[i]
			total += int64(max(r.Replicas, 1)) * int64(r.GPUs)
		}
		if total > 0 {
			return total
		}
	}
	var total int64
	for i := range t.Spec.Roles {
		r := &t.Spec.Roles[i]
		g := render.ExtractRoleGPUs(r.Resources, render.Options{})
		if g == 0 && len(r.Resources) == 0 {
			g = render.ExtractRoleGPUs(t.Spec.Resources, render.Options{})
		}
		total += int64(max(r.Replicas, 1)) * int64(g)
	}
	return total
}

const unknownLabel = "unknown"

// StartupGPUTypeLabel computes a bounded, zero-coupling gpu_type label for StartupSeconds:
// "cpu" when 0 GPUs, the single GPU model when homogeneous, "mixed" when heterogeneous, or "unknown".
func StartupGPUTypeLabel(t *trainingv1alpha1.TrainTask) string {
	if taskActiveGPUs(t) == 0 {
		return "cpu"
	}
	var single string
	for i := range t.Status.Roles {
		r := &t.Status.Roles[i]
		if r.GPUs <= 0 {
			continue
		}
		gt := r.GPUType
		if gt == "" {
			gt = unknownLabel
		}
		if single == "" {
			single = gt
		} else if single != gt {
			return "mixed"
		}
	}
	if single != "" {
		return single
	}
	return unknownLabel
}
