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
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
	"sigs.k8s.io/controller-runtime/pkg/source"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/core"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/validation"
)

const (
	// ConditionQueued reports admission state.
	ConditionQueued = "Queued"
	// ConditionWorkersReady reports whether all workers of the round are running.
	ConditionWorkersReady = "WorkersReady"
	// ConditionStopped reports the user-requested stop.
	ConditionStopped = "Stopped"
	// ConditionDebugHolding reports an active hold-on-failure inspection window.
	ConditionDebugHolding = "DebugHolding"
	// ConditionGPUUtilizationLow reports sustained GPU idle / low utilization warnings.
	ConditionGPUUtilizationLow = "GPUUtilizationLow"
	// ConditionSpecValid reports defense-in-depth spec validation state.
	ConditionSpecValid = "SpecValid"
	// ConditionInstanceTypeReady reports whether spec.instanceTypeRef resolved.
	ConditionInstanceTypeReady = "InstanceTypeReady"
	// ConditionModelMountsReady reports whether spec.modelMounts resolved.
	ConditionModelMountsReady = "ModelMountsReady"

	// ConditionReasonAdmitted / NotAdmitted qualify ConditionQueued.
	ConditionReasonAdmitted    = "Admitted"
	ConditionReasonNotAdmitted = "NotAdmitted"

	taskLabel  = render.TaskLabel
	roundLabel = render.RoundLabel

	startupTimeout       = 15 * time.Minute
	nodeUnknownGrace     = time.Minute
	maxAutoExcludedNodes = 16
)

// TrainTaskReconciler reconciles a TrainTask object using zero-external-coupling
// core logic and optional pluggable SPI adapters.
type TrainTaskReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder recorder.EventRecorder

	GPULabel                       string
	GPUResourceName                string
	GPUTolerationKeys              []string
	SpotTolerationKeys             []string
	SpotPriorityClass              string
	GuaranteedPriorityClass        string
	SharedMemoryRatio              float64
	ServiceAccountName             string
	AllowCustomServiceAccount      bool
	DefaultQueueName               string
	EnforceDefaultQueue            bool
	RDMAResourceName               string
	RDMAPerWorker                  int32
	DatasetCSIDriver               string
	AllowedDatasetSchemes          []string
	DefaultMasterPort              int32
	DefaultCheckpointGraceSeconds  int64
	DisallowHostNetwork            bool
	RelaxedWorkerSecurity          bool
	EnableTaskNetworkPolicy        bool
	ExposedPortIngressNamespaces   []string
	PassthroughLabelPrefixes       []string
	DefaultTTLSecondsAfterFinished *int32
	CompactWorkerStatus            bool

	UnhealthyNodeConditions []NodeConditionRule
	UnhealthyNodeTaints     []NodeTaintRule

	// Optional pluggable adapters (nil disables each integration cleanly).
	FlavorResolver     core.FlavorResolver
	ModelMountResolver core.ModelMountResolver
	FaultSink          core.FaultSink

	// ShardCount and ShardID enable horizontal multi-replica sharding by TrainTask key hash.
	ShardCount int
	ShardID    int

	// TelemetryProber runs async log/DCGM polling off the reconcile hot path.
	TelemetryProber *TelemetryProber
	TelemetryEvents <-chan event.GenericEvent

	// Synchronous readers remain injectable for deterministic unit tests.
	LogTimestampReader   LogTimestampReader
	GPUUtilizationReader GPUUtilizationReader

	// UseFieldIndex enables O(1) indexed lookups when registered with a Manager.
	UseFieldIndex bool

	// MaxConcurrentReconciles bounds parallel TrainTask reconciles (defaults to 16).
	MaxConcurrentReconciles int

	// Now is overridable for tests.
	Now func() time.Time

	stall stallTracker
}

// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintasks,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintasks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=trainer.kubeflow.org,resources=trainjobs,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=trainer.kubeflow.org,resources=trainjobs/status,verbs=get
// +kubebuilder:rbac:groups=trainer.kubeflow.org,resources=trainingruntimes,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=jobset.x-k8s.io,resources=jobsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile drives one TrainTask through its lifecycle with a single status patch point.
func (r *TrainTaskReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	if !OwnsShard(req.Namespace, req.Name, r.ShardCount, r.ShardID) {
		return ctrl.Result{}, nil
	}

	var task trainjobv1alpha1.TrainTask
	if err := r.Get(ctx, req.NamespacedName, &task); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	taskKey := task.Namespace + "/" + task.Name
	if !task.DeletionTimestamp.IsZero() {
		r.stall.delete(taskKey)
		return ctrl.Result{}, nil
	}

	now := r.now()
	origTask := task.DeepCopy()
	delta := &roundMetricDelta{}

	if task.Spec.RunID != task.Status.RunID {
		if err := r.beginRun(ctx, &task, now, delta); err != nil {
			return ctrl.Result{}, err
		}
	}

	r.applyResumeToken(&task)
	task.Status.ObservedGeneration = task.Generation

	result, err := r.reconcile(ctx, &task, now, delta)
	if err != nil {
		return ctrl.Result{}, err
	}

	if task.Status.Phase.IsTerminal() {
		r.stall.delete(taskKey)
	}

	if !equalStatus(&origTask.Status, &task.Status) {
		if err := r.Status().Patch(ctx, &task,
			client.MergeFromWithOptions(origTask, client.MergeFromWithOptimisticLock{})); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: 200 * time.Millisecond}, nil
			}
			return ctrl.Result{}, err
		}
		delta.apply(r, &task)
		logger.V(1).Info("Updated TrainTask status", "trainTask", task.Name, "phase", task.Status.Phase,
			"run", task.Status.RunID, "round", task.Status.Round)
	}
	r.runDeferredDeletes(ctx, &task, delta)
	return result, nil
}

func (r *TrainTaskReconciler) validateDefenseInDepth(task *trainjobv1alpha1.TrainTask) bool {
	opts := validation.Options{
		EnforceDefaultQueue:       r.EnforceDefaultQueue && r.DefaultQueueName != "" && r.DefaultQueueName != render.NoQueue,
		AllowCustomServiceAccount: r.AllowCustomServiceAccount,
		AllowedDatasetSchemes:     r.AllowedDatasetSchemes,
		RequireDatasetCSIDriver:   true,
		DatasetCSIDriver:          r.DatasetCSIDriver,
		SkipModelMountPaths:       true,
	}
	errs := validation.ValidateTrainTaskCreate(task, opts)
	if len(errs) == 0 {
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionSpecValid)
		return true
	}
	msg := errs.ToAggregate().Error()
	task.Status.Message = "规格校验未通过：" + msg
	r.setCondition(task, ConditionSpecValid, metav1.ConditionFalse, "InvalidSpec", msg)
	return false
}

func (r *TrainTaskReconciler) applyResumeToken(task *trainjobv1alpha1.TrainTask) {
	token := strings.TrimSpace(task.Spec.ResumeToken)
	if token == "" || token == task.Status.ObservedResumeToken {
		return
	}
	task.Status.ObservedResumeToken = token
	if task.Status.Phase.IsTerminal() && task.Spec.WantsRunning() {
		r.resetForContinue(task, "Resumed", "continued via spec.resumeToken")
	}
}

func (r *TrainTaskReconciler) beginRun(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	now time.Time,
	delta *roundMetricDelta,
) error {
	oldRun := task.Status.RunID

	tjs, err := r.listTaskTrainJobs(ctx, task)
	if err != nil {
		return err
	}
	for i := range tjs {
		if ref := metav1.GetControllerOf(&tjs[i]); ref == nil || ref.UID != task.UID {
			continue
		}
		if err := r.Delete(ctx, &tjs[i]); client.IgnoreNotFound(err) != nil {
			return err
		}
	}

	rts, err := r.listTaskTrainingRuntimes(ctx, task)
	if err != nil {
		return err
	}
	for i := range rts {
		if ref := metav1.GetControllerOf(&rts[i]); ref == nil || ref.UID != task.UID {
			continue
		}
		if err := r.Delete(ctx, &rts[i]); client.IgnoreNotFound(err) != nil {
			return err
		}
	}

	if oldRun != 0 {
		r.cleanupTaskNetworkResources(ctx, task)
	}

	task.Status.RunID = task.Spec.RunID
	task.Status.Round = 1
	task.Status.StartedRound = 0
	task.Status.CurrentWorkers = task.Spec.DesiredTotalWorkers()
	task.Status.ResolvedTotalGPUs = 0
	task.Status.RestartCount = 0
	task.Status.PreemptionCount = 0
	task.Status.NodeFailureCount = 0
	task.Status.LastFailureSummary = ""
	task.Status.ExcludedNodes = slices.Clone(task.Spec.ExcludedNodes)
	task.Status.ObservedResumeToken = strings.TrimSpace(task.Spec.ResumeToken)
	task.Status.MeteredSeconds = 0
	task.Status.MeteredGPUSeconds = 0
	task.Status.ArchivedMeteredSeconds = 0
	task.Status.ArchivedMeteredGPUSeconds = 0
	task.Status.Segments = nil
	task.Status.Workers = nil
	task.Status.WorkerSummary = nil
	task.Status.Endpoints = nil
	task.Status.StartedAt = nil
	task.Status.CompletionTime = nil
	task.Status.SegmentStartedAt = nil
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
	task.Status.Reason = ""
	task.Status.StartingStep = ""
	meta.RemoveStatusCondition(&task.Status.Conditions, ConditionDebugHolding)
	meta.RemoveStatusCondition(&task.Status.Conditions, ConditionGPUUtilizationLow)

	if !task.Spec.WantsRunning() {
		task.Status.Phase = trainjobv1alpha1.PhaseStopped
		task.Status.Reason = trainjobv1alpha1.ReasonUserStopped
		task.Status.Message = "已停止：用户以暂停态创建或启动该轮次"
		task.Status.CompletionTime = timePtr(now)
		r.setCondition(task, ConditionStopped, metav1.ConditionTrue, "UserStopped", "stopped by the user")
		r.setCondition(task, ConditionWorkersReady, metav1.ConditionFalse, "Stopped", "task stopped by user")
		return nil
	}

	task.Status.Phase = trainjobv1alpha1.PhaseQueued
	task.Status.Message = "排队中"
	r.setCondition(task, ConditionStopped, metav1.ConditionFalse, "RunStarted", "run started")
	if oldRun != 0 {
		delta.deferEvent(corev1.EventTypeNormal, "RunStarted", fmt.Sprintf("run %d started", task.Spec.RunID))
	}
	return nil
}

func (r *TrainTaskReconciler) syncSpecExcludedNodes(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	round render.Round,
	now time.Time,
	delta *roundMetricDelta,
) (bool, ctrl.Result) {
	if len(task.Spec.ExcludedNodes) == 0 {
		return false, ctrl.Result{}
	}
	var affectedRunning bool
	for _, rawNode := range task.Spec.ExcludedNodes {
		nodeName := strings.TrimSpace(rawNode)
		if nodeName == "" || slices.Contains(task.Status.ExcludedNodes, nodeName) {
			continue
		}
		r.excludeNode(task, nodeName, delta)
		if taskHasWorkerOnNode(task, nodeName) {
			r.reportSuspectedNode(ctx, task, round, nodeName, "user", "UserExcludedNode",
				fmt.Sprintf("user excluded node %s via spec.excludedNodes", nodeName))
			affectedRunning = true
		}
	}
	if affectedRunning && !task.Status.Phase.IsTerminal() {
		return true, r.finishRound(ctx, task, round, now, trainjobv1alpha1.ReasonNodeFailure, "", delta)
	}
	return false, ctrl.Result{}
}

func (r *TrainTaskReconciler) ensureTaskNetworkPolicy(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	opts render.Options,
) error {
	if !r.EnableTaskNetworkPolicy {
		return nil
	}
	desired := render.TaskNetworkPolicy(task, opts)
	if err := controllerutil.SetControllerReference(task, desired, r.Scheme); err != nil {
		return err
	}
	var existing networkingv1.NetworkPolicy
	err := r.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
	switch {
	case apierrors.IsNotFound(err):
		if err := r.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create network policy: %w", err)
		}
	case err != nil:
		return fmt.Errorf("get network policy: %w", err)
	case metav1.IsControlledBy(&existing, task) && !apiequality.Semantic.DeepEqual(existing.Spec, desired.Spec):
		orig := existing.DeepCopy()
		existing.Spec = desired.Spec
		if err := r.Patch(ctx, &existing, client.MergeFrom(orig)); err != nil {
			return fmt.Errorf("patch network policy: %w", err)
		}
	}
	return nil
}

func (r *TrainTaskReconciler) ensureTaskServices(
	ctx context.Context,
	task, effective *trainjobv1alpha1.TrainTask,
	round render.Round,
) error {
	svcs, endpoints := render.TaskServices(effective, round)
	desiredNames := make(map[string]struct{}, len(svcs))
	for _, desired := range svcs {
		desiredNames[desired.Name] = struct{}{}
		if err := controllerutil.SetControllerReference(task, desired, r.Scheme); err != nil {
			return err
		}
		var existing corev1.Service
		err := r.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
		switch {
		case apierrors.IsNotFound(err):
			if err := r.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("create endpoint service %s: %w", desired.Name, err)
			}
		case err != nil:
			return fmt.Errorf("get endpoint service %s: %w", desired.Name, err)
		case metav1.IsControlledBy(&existing, task):
			if !apiequality.Semantic.DeepEqual(existing.Spec.Selector, desired.Spec.Selector) ||
				!apiequality.Semantic.DeepEqual(existing.Spec.Ports, desired.Spec.Ports) {
				orig := existing.DeepCopy()
				existing.Spec.Selector = desired.Spec.Selector
				existing.Spec.Ports = desired.Spec.Ports
				if err := r.Patch(ctx, &existing, client.MergeFrom(orig)); err != nil {
					return fmt.Errorf("patch endpoint service %s: %w", desired.Name, err)
				}
			}
		}
	}
	// Prune stale owned Services (e.g. after runID change removed an exposed port).
	if existingSvcs, err := r.listTaskServices(ctx, task); err == nil {
		for i := range existingSvcs {
			svc := &existingSvcs[i]
			if !metav1.IsControlledBy(svc, task) {
				continue
			}
			if _, keep := desiredNames[svc.Name]; !keep {
				_ = r.Delete(ctx, svc)
			}
		}
	}
	task.Status.Endpoints = endpoints
	return nil
}

func (r *TrainTaskReconciler) renderOptions() render.Options {
	return render.Options{
		GPULabel:                      r.GPULabel,
		GPUResourceName:               r.GPUResourceName,
		GPUTolerationKeys:             r.GPUTolerationKeys,
		SpotTolerationKeys:            r.SpotTolerationKeys,
		SpotPriorityClass:             r.SpotPriorityClass,
		GuaranteedPriorityClass:       r.GuaranteedPriorityClass,
		SharedMemoryRatio:             r.SharedMemoryRatio,
		ServiceAccountName:            r.ServiceAccountName,
		AllowCustomServiceAccount:     r.AllowCustomServiceAccount,
		DefaultQueueName:              r.DefaultQueueName,
		EnforceDefaultQueue:           r.EnforceDefaultQueue,
		RDMAResourceName:              r.RDMAResourceName,
		RDMAPerWorker:                 r.RDMAPerWorker,
		DatasetCSIDriver:              r.DatasetCSIDriver,
		DefaultMasterPort:             r.DefaultMasterPort,
		DefaultCheckpointGraceSeconds: r.DefaultCheckpointGraceSeconds,
		DisallowHostNetwork:           r.DisallowHostNetwork,
		RelaxedWorkerSecurity:         r.RelaxedWorkerSecurity,
		PassthroughLabelPrefixes:      r.PassthroughLabelPrefixes,
		ExposedPortIngressNamespaces:  r.ExposedPortIngressNamespaces,
	}
}

// SetupWithManager sets up the controller, field indexes, and optional SPI watches.
func (r *TrainTaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("trainjob")
	}
	if err := RegisterTrainTaskFieldIndexes(
		context.Background(),
		mgr.GetFieldIndexer(),
		r.FlavorResolver != nil,
		r.ModelMountResolver != nil,
	); err != nil {
		return err
	}
	r.UseFieldIndex = true

	workers := r.MaxConcurrentReconciles
	if workers <= 0 {
		workers = 16
	}

	b := ctrl.NewControllerManagedBy(mgr).
		For(&trainjobv1alpha1.TrainTask{}, builder.WithPredicates(trainTaskEventPredicate())).
		Owns(&trainerv1alpha1.TrainJob{}, builder.WithPredicates(trainJobEventPredicate())).
		Owns(&trainerv1alpha1.TrainingRuntime{}, builder.WithPredicates(deleteOrDeletingPredicate())).
		Watches(&jobsetv1alpha2.JobSet{}, handler.EnqueueRequestsFromMapFunc(r.mapJobSetToTask),
			builder.WithPredicates(deleteOrCreateOrDeletingPredicate())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToTask),
			builder.WithPredicates(podEventPredicate())).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.mapNodeToTasks),
			builder.WithPredicates(r.nodeHealthTransitionPredicate())).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: workers})

	if r.TelemetryEvents != nil {
		b = b.WatchesRawSource(source.Channel(r.TelemetryEvents, &handler.EnqueueRequestForObject{}))
	}
	if r.FlavorResolver != nil {
		b = r.FlavorResolver.SetupWatch(mgr, b, r.tasksForFlavor)
	}
	if r.ModelMountResolver != nil {
		b = r.ModelMountResolver.SetupWatch(mgr, b, r.tasksForModelCache)
	}
	return b.Named("traintask").Complete(r)
}

func (r *TrainTaskReconciler) mapJobSetToTask(ctx context.Context, obj client.Object) []ctrl.Request {
	ns := obj.GetNamespace()
	name := obj.GetName()
	var tj trainerv1alpha1.TrainJob
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &tj); err != nil {
		return nil
	}
	if taskName, ok := tj.Labels[taskLabel]; ok && OwnsShard(ns, taskName, r.ShardCount, r.ShardID) {
		return []ctrl.Request{{Namespace: ns, Name: taskName}}
	}
	return nil
}

func (r *TrainTaskReconciler) mapPodToTask(_ context.Context, obj client.Object) []ctrl.Request {
	labels := obj.GetLabels()
	if taskName, ok := labels[taskLabel]; ok && taskName != "" &&
		OwnsShard(obj.GetNamespace(), taskName, r.ShardCount, r.ShardID) {
		return []ctrl.Request{{Namespace: obj.GetNamespace(), Name: taskName}}
	}
	return nil
}

func equalTimePtr(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Time.Equal(b.Time)
}

func equalResourcesPtr(a, b *trainjobv1alpha1.WorkerResources) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalWorkerSummaryPtr(a, b *trainjobv1alpha1.WorkerSummary) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalSegments(a, b []trainjobv1alpha1.RunSegment) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		sa, sb := &a[i], &b[i]
		if sa.RunID != sb.RunID ||
			sa.Round != sb.Round ||
			sa.EndReason != sb.EndReason ||
			sa.MeteredSeconds != sb.MeteredSeconds ||
			sa.Workers != sb.Workers ||
			sa.GPUsPerWorker != sb.GPUsPerWorker ||
			sa.TotalGPUs != sb.TotalGPUs ||
			sa.CapacityType != sb.CapacityType ||
			!equalTimePtr(sa.StartedAt, sb.StartedAt) ||
			!equalTimePtr(sa.EndedAt, sb.EndedAt) {
			return false
		}
	}
	return true
}

func equalStatusScalars(a, b *trainjobv1alpha1.TrainTaskStatus) bool {
	return a.Phase == b.Phase &&
		a.Message == b.Message &&
		a.Reason == b.Reason &&
		a.StartingStep == b.StartingStep &&
		a.RunID == b.RunID &&
		a.Round == b.Round &&
		a.StartedRound == b.StartedRound &&
		a.CurrentWorkers == b.CurrentWorkers &&
		a.ResolvedTotalGPUs == b.ResolvedTotalGPUs &&
		a.RestartCount == b.RestartCount &&
		a.PreemptionCount == b.PreemptionCount &&
		a.NodeFailureCount == b.NodeFailureCount &&
		a.MaxRestarts == b.MaxRestarts &&
		a.MaxPreemptions == b.MaxPreemptions &&
		a.MaxNodeFailures == b.MaxNodeFailures &&
		a.LastFailureSummary == b.LastFailureSummary &&
		a.ObservedResumeToken == b.ObservedResumeToken &&
		a.MeteredSeconds == b.MeteredSeconds &&
		a.MeteredGPUSeconds == b.MeteredGPUSeconds &&
		a.ArchivedMeteredSeconds == b.ArchivedMeteredSeconds &&
		a.ArchivedMeteredGPUSeconds == b.ArchivedMeteredGPUSeconds &&
		a.ObservedGeneration == b.ObservedGeneration &&
		a.InstanceType == b.InstanceType &&
		a.GPUType == b.GPUType
}

func equalStatusTimesAndSlices(a, b *trainjobv1alpha1.TrainTaskStatus) bool {
	return equalTimePtr(a.QueuedSince, b.QueuedSince) &&
		equalTimePtr(a.StartingSince, b.StartingSince) &&
		equalTimePtr(a.NextRoundAfter, b.NextRoundAfter) &&
		equalTimePtr(a.DebugHoldUntil, b.DebugHoldUntil) &&
		equalTimePtr(a.SegmentStartedAt, b.SegmentStartedAt) &&
		equalTimePtr(a.StartedAt, b.StartedAt) &&
		equalTimePtr(a.CompletionTime, b.CompletionTime) &&
		equalResourcesPtr(a.Resources, b.Resources) &&
		equalWorkerSummaryPtr(a.WorkerSummary, b.WorkerSummary) &&
		slices.Equal(a.ExcludedNodes, b.ExcludedNodes) &&
		slices.Equal(a.Workers, b.Workers) &&
		slices.Equal(a.Endpoints, b.Endpoints) &&
		slices.Equal(a.ModelMounts, b.ModelMounts) &&
		equalSegments(a.Segments, b.Segments) &&
		equalConditions(a.Conditions, b.Conditions)
}

func equalStatus(a, b *trainjobv1alpha1.TrainTaskStatus) bool {
	if a == nil || b == nil {
		return a == b
	}
	return equalStatusScalars(a, b) && equalStatusTimesAndSlices(a, b)
}

func (r *TrainTaskReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func taskHasWorkerOnNode(task *trainjobv1alpha1.TrainTask, nodeName string) bool {
	for _, w := range task.Status.Workers {
		if w.Node == nodeName {
			return true
		}
	}
	return false
}
