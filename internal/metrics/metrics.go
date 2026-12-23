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
	"maps"
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/validation"
)

const (
	labelReason         = "reason"
	labelKind           = "kind"
	labelNamespace      = "namespace"
	labelGPUType        = "gpu_type"
	unknownLabel        = "unknown"
	otherLabel          = "other"
	noneLabel           = "none"
	maxLabelCardinality = 64
	defaultGPUResource  = corev1.ResourceName("nvidia.com/gpu")
)

type boundedLabelSet struct {
	mu     sync.Mutex
	limit  int
	capped atomic.Bool
	values atomic.Pointer[map[string]struct{}]
}

func newBoundedLabelSet(limit int, initial ...string) *boundedLabelSet {
	m := make(map[string]struct{}, max(len(initial), 8))
	for _, v := range initial {
		if v != "" {
			m[v] = struct{}{}
		}
	}
	s := &boundedLabelSet{limit: max(limit, 1)}
	s.values.Store(&m)
	if len(m) >= s.limit {
		s.capped.Store(true)
	}
	return s
}

// sanitize returns val verbatim while the distinct cardinality is within limit,
// collapsing overflow values to "other" with lock-free steady-state reads.
func (s *boundedLabelSet) sanitize(val string) string {
	if val == "" {
		return otherLabel
	}
	if cur := s.values.Load(); cur != nil {
		if _, ok := (*cur)[val]; ok {
			return val
		}
	}
	if s.capped.Load() {
		return otherLabel
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := *s.values.Load()
	if _, ok := cur[val]; ok {
		return val
	}
	if len(cur) >= s.limit {
		s.capped.Store(true)
		return otherLabel
	}
	next := make(map[string]struct{}, len(cur)+1)
	maps.Copy(next, cur)
	next[val] = struct{}{}
	s.values.Store(&next)
	if len(next) >= s.limit {
		s.capped.Store(true)
	}
	return val
}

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
	}, []string{labelGPUType})

	// AdmissionRejectionsTotal counts deterministic JobSet admission rejections by API error reason.
	AdmissionRejectionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "training_admission_rejections_total",
		Help: "Total number of TrainTask rounds rejected by Kubernetes admission webhooks.",
	}, []string{labelReason})

	// PreflightDurationSeconds observes in-place preflight duration from admission until startup roles pass.
	PreflightDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "training_preflight_duration_seconds",
		Help:    "Duration in seconds from admission until preflight-enabled roles become Ready.",
		Buckets: []float64{2, 5, 10, 20, 45, 90, 180, 300, 600, 1200, 1800},
	}, []string{labelGPUType})

	// PreflightResultsTotal counts in-place preflight outcomes by result (passed/failed) and failure class.
	PreflightResultsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "training_preflight_results_total",
		Help: "Total number of TrainTask in-place preflight outcomes partitioned by result and failure class.",
	}, []string{"result", "class"})

	// EnhancerMutationsTotal counts external open-source workload mutations by kind (JobSet/Pod) and feature.
	EnhancerMutationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "training_enhancer_mutations_total",
		Help: "Total number of external workload enhancements applied by kind and feature.",
	}, []string{labelKind, "feature"})

	// EnhancerSuspectedFaultsTotal counts SuspectedNodeFault events emitted for external workloads.
	EnhancerSuspectedFaultsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "training_enhancer_suspected_faults_total",
		Help: "Total number of SuspectedNodeFault events emitted for enhanced external workloads.",
	}, []string{labelKind, labelReason})

	// EnhancerPreflightResultsTotal counts preflight outcomes observed on enhanced external workloads.
	EnhancerPreflightResultsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "training_enhancer_preflight_results_total",
		Help: "Total number of in-place preflight outcomes observed on enhanced external workloads.",
	}, []string{labelKind, "result", "class"})

	queueLabelSet   = newBoundedLabelSet(maxLabelCardinality, noneLabel, otherLabel)
	gpuTypeLabelSet = newBoundedLabelSet(maxLabelCardinality, "cpu", "mixed", unknownLabel, otherLabel)

	registerOnce sync.Once
)

// ObserveQueueWait records a bounded-cardinality queue wait observation.
func ObserveQueueWait(queue string, seconds float64) {
	if queue == "" {
		queue = noneLabel
	}
	QueueWaitSeconds.WithLabelValues(queueLabelSet.sanitize(queue)).Observe(seconds)
}

// ObserveStartup records a bounded-cardinality startup duration observation.
func ObserveStartup(gpuType string, seconds float64) {
	if gpuType == "" {
		gpuType = unknownLabel
	}
	StartupSeconds.WithLabelValues(gpuTypeLabelSet.sanitize(gpuType)).Observe(seconds)
}

// ObservePreflight records a bounded-cardinality preflight duration observation.
func ObservePreflight(gpuType string, seconds float64) {
	if gpuType == "" {
		gpuType = unknownLabel
	}
	PreflightDurationSeconds.WithLabelValues(gpuTypeLabelSet.sanitize(gpuType)).Observe(seconds)
}

// RecordPreflightResult increments PreflightResultsTotal with fixed-vocabulary labels.
func RecordPreflightResult(result, class string) {
	if result == "" {
		result = unknownLabel
	}
	if class == "" {
		class = noneLabel
	}
	PreflightResultsTotal.WithLabelValues(result, class).Inc()
}

// RecordEnhancerMutation increments EnhancerMutationsTotal with fixed-vocabulary labels.
func RecordEnhancerMutation(kind, feature string) {
	if kind == "" {
		kind = unknownLabel
	}
	if feature == "" {
		feature = unknownLabel
	}
	EnhancerMutationsTotal.WithLabelValues(kind, feature).Inc()
}

// RecordEnhancerSuspectedFault increments EnhancerSuspectedFaultsTotal with fixed-vocabulary labels.
func RecordEnhancerSuspectedFault(kind, reason string) {
	if kind == "" {
		kind = unknownLabel
	}
	if reason == "" {
		reason = unknownLabel
	}
	EnhancerSuspectedFaultsTotal.WithLabelValues(kind, reason).Inc()
}

// RecordEnhancerPreflightResult increments EnhancerPreflightResultsTotal with fixed-vocabulary labels.
func RecordEnhancerPreflightResult(kind, result, class string) {
	if kind == "" {
		kind = unknownLabel
	}
	if result == "" {
		result = unknownLabel
	}
	if class == "" {
		class = noneLabel
	}
	EnhancerPreflightResultsTotal.WithLabelValues(kind, result, class).Inc()
}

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
			PreflightDurationSeconds,
			PreflightResultsTotal,
			EnhancerMutationsTotal,
			EnhancerSuspectedFaultsTotal,
			EnhancerPreflightResultsTotal,
		)
		if collector != nil {
			ctrlmetrics.Registry.MustRegister(collector)
		}
	})
}

var allPhases = [9]trainingv1alpha1.TrainTaskPhase{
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

func phaseIndex(p trainingv1alpha1.TrainTaskPhase) uint8 {
	switch p {
	case trainingv1alpha1.PhaseQueued:
		return 0
	case trainingv1alpha1.PhaseStarting:
		return 1
	case trainingv1alpha1.PhaseRunning:
		return 2
	case trainingv1alpha1.PhaseDebugHolding:
		return 3
	case trainingv1alpha1.PhaseRecovering:
		return 4
	case trainingv1alpha1.PhaseSucceeded:
		return 5
	case trainingv1alpha1.PhaseFailed:
		return 6
	case trainingv1alpha1.PhaseStopped:
		return 7
	case trainingv1alpha1.PhaseInterrupted:
		return 8
	default:
		return 0
	}
}

var (
	tasksDesc = prometheus.NewDesc(
		"training_tasks",
		"Current number of TrainTasks by lifecycle phase.",
		[]string{"phase"}, nil,
	)
	activeGPUsDesc = prometheus.NewDesc(
		"training_active_gpus",
		"Total GPUs allocated to currently Running and DebugHolding TrainTasks.",
		nil, nil,
	)
	excludedNodesDesc = prometheus.NewDesc(
		"training_excluded_nodes",
		"Number of nodes currently excluded by non-terminal TrainTasks.",
		nil, nil,
	)
	activeGPUsByNamespaceDesc = prometheus.NewDesc(
		"training_active_gpus_by_namespace",
		"Total GPUs allocated to currently Running and DebugHolding TrainTasks partitioned by namespace and GPU type.",
		[]string{labelNamespace, labelGPUType}, nil,
	)
)

func extractRoleGPUs(res corev1.ResourceList, gpuResourceNames []string) int32 {
	if len(res) == 0 {
		return 0
	}
	if len(gpuResourceNames) > 0 {
		for _, name := range gpuResourceNames {
			if qty, ok := res[corev1.ResourceName(name)]; ok && qty.Sign() > 0 {
				return int32(qty.Value())
			}
		}
	} else if qty, ok := res[defaultGPUResource]; ok && qty.Sign() > 0 {
		return int32(qty.Value())
	}
	for k, qty := range res {
		if qty.Sign() > 0 && validation.IsAcceleratorResourceName(k, gpuResourceNames) {
			return int32(qty.Value())
		}
	}
	return 0
}

func taskActiveGPUs(t *trainingv1alpha1.TrainTask, gpuResourceNames []string) int64 {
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
		g := extractRoleGPUs(r.Resources, gpuResourceNames)
		if g == 0 && len(r.Resources) == 0 {
			g = extractRoleGPUs(t.Spec.Resources, gpuResourceNames)
		}
		total += int64(max(r.Replicas, 1)) * int64(g)
	}
	return total
}

// StartupGPUTypeLabel computes a bounded, zero-coupling gpu_type label for StartupSeconds:
// "cpu" when 0 GPUs, the single GPU model when homogeneous, "mixed" when heterogeneous, or "unknown".
func StartupGPUTypeLabel(t *trainingv1alpha1.TrainTask, gpuResourceNames ...string) string {
	if taskActiveGPUs(t, gpuResourceNames) == 0 {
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
