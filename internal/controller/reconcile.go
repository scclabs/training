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

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/core"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/validation"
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

	// ConditionReasonAdmitted / NotAdmitted / AdmissionRejected qualify ConditionQueued.
	ConditionReasonAdmitted          = "Admitted"
	ConditionReasonNotAdmitted       = "NotAdmitted"
	ConditionReasonAdmissionRejected = "AdmissionRejected"

	taskLabel  = render.TaskLabel
	roundLabel = render.RoundLabel

	startupTimeout             = 15 * time.Minute
	nodeUnknownGrace           = time.Minute
	admissionRetryInterval     = 30 * time.Second
	defaultFlavorRetryInterval = 15 * time.Second
	maxAdmissionMessageBytes   = 1024
	maxAutoExcludedNodes       = 16
)

// TrainTaskReconciler reconciles a TrainTask object using zero-external-coupling
// core logic and optional pluggable SPI adapters.
type TrainTaskReconciler struct {
	client.Client
	// APIReader bypasses the informer cache only for rare point-checks (e.g. confirming
	// a started round workload was truly deleted rather than lagging behind informer sync).
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Recorder  recorder.EventRecorder

	// Embedded render options eliminate duplicate field plumbing across reconciler and renderer.
	render.Options

	AllowedDatasetSchemes           []string
	EnableTaskNetworkPolicy         bool
	DefaultTTLSecondsAfterFinished  *int32
	DeleteFinishedTasksAfterSeconds *int32
	CompactWorkerStatus             bool
	ExecutionBackend                string

	UnhealthyNodeConditions []NodeConditionRule
	UnhealthyNodeTaints     []NodeTaintRule

	// Optional pluggable adapters (nil disables each integration cleanly).
	FlavorResolver     core.FlavorResolver
	ModelMountResolver core.ModelMountResolver
	FaultSink          core.FaultSink

	// ShardCount and ShardID enable horizontal multi-replica sharding by TrainTask key hash.
	ShardCount int
	ShardID    int

	// TelemetryProber runs async log/GPU polling off the reconcile hot path.
	TelemetryProber *TelemetryProber
	TelemetryEvents <-chan event.GenericEvent

	// Synchronous readers remain injectable for deterministic unit tests.
	LogTimestampReader   LogTimestampReader
	GPUUtilizationReader GPUUtilizationReader

	// MaxConcurrentReconciles bounds parallel TrainTask reconciles (defaults to 16).
	MaxConcurrentReconciles int

	// Now and BackoffJitter are overridable for deterministic tests.
	Now           func() time.Time
	BackoffJitter func(base time.Duration) time.Duration

	stall stallTracker
}

// +kubebuilder:rbac:groups=training.scclabs.dev,resources=traintasks,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=training.scclabs.dev,resources=traintasks/status,verbs=get;update;patch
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

	var task trainingv1alpha1.TrainTask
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
			if apierrors.IsNotFound(err) {
				return ctrl.Result{}, nil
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

func (r *TrainTaskReconciler) validateDefenseInDepth(task *trainingv1alpha1.TrainTask) bool {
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
	task.Status.Message = "Invalid spec: " + msg
	r.setCondition(task, ConditionSpecValid, metav1.ConditionFalse, "InvalidSpec", msg)
	return false
}

func (r *TrainTaskReconciler) applyResumeToken(task *trainingv1alpha1.TrainTask) {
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
	task *trainingv1alpha1.TrainTask,
	now time.Time,
	delta *roundMetricDelta,
) error {
	oldRun := task.Status.RunID
	if oldRun != 0 {
		if err := r.roundBackend().DeleteAllOwnedRounds(ctx, task); err != nil {
			return err
		}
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
		task.Status.Phase = trainingv1alpha1.PhaseStopped
		task.Status.Reason = trainingv1alpha1.ReasonUserStopped
		task.Status.Message = "Stopped: created or started in suspended state"
		task.Status.CompletionTime = timePtr(now)
		r.setCondition(task, ConditionStopped, metav1.ConditionTrue, "UserStopped", "stopped by the user")
		r.setCondition(task, ConditionWorkersReady, metav1.ConditionFalse, "Stopped", "task stopped by user")
		return nil
	}

	task.Status.Phase = trainingv1alpha1.PhaseQueued
	task.Status.Message = "Queued"
	r.setCondition(task, ConditionStopped, metav1.ConditionFalse, "RunStarted", "run started")
	if oldRun != 0 {
		delta.deferEvent(corev1.EventTypeNormal, "RunStarted", fmt.Sprintf("run %d started", task.Spec.RunID))
	}
	return nil
}

func (r *TrainTaskReconciler) syncSpecExcludedNodes(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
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
		return true, r.finishRound(task, round, now, trainingv1alpha1.ReasonNodeFailure, "", delta)
	}
	return false, ctrl.Result{}
}

func (r *TrainTaskReconciler) ensureTaskNetworkPolicy(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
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
	task, effective *trainingv1alpha1.TrainTask,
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

// SetupWithManager sets up the controller, field indexes, and optional SPI watches.
func (r *TrainTaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("training")
	}
	if err := RegisterTrainTaskFieldIndexes(
		context.Background(),
		mgr.GetFieldIndexer(),
		r.FlavorResolver != nil,
		r.ModelMountResolver != nil,
	); err != nil {
		return err
	}

	workers := r.MaxConcurrentReconciles
	if workers <= 0 {
		workers = 16
	}

	b := ctrl.NewControllerManagedBy(mgr).
		For(&trainingv1alpha1.TrainTask{}, builder.WithPredicates(trainTaskEventPredicate())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToTask),
			builder.WithPredicates(podEventPredicate())).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.mapNodeToTasks),
			builder.WithPredicates(r.nodeHealthTransitionPredicate())).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: workers})

	b = r.roundBackend().RegisterWatches(b)

	if r.TelemetryEvents != nil {
		b = b.WatchesRawSource(source.Channel(r.TelemetryEvents, &handler.EnqueueRequestForObject{}))
	}
	if r.FlavorResolver != nil {
		b = r.FlavorResolver.SetupWatch(mgr, b, r.tasksForFlavor)
		if ndr, ok := r.FlavorResolver.(core.NamespaceDefaultsResolver); ok {
			b = ndr.SetupNamespaceDefaultsWatch(mgr, b, r.listActiveTasksInNamespace)
		}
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

// equalStatus compares two TrainTaskStatus values using Semantic.DeepEqual so
// future status fields are never silently skipped, while ignoring condition
// LastTransitionTime churn.
func equalStatus(a, b *trainingv1alpha1.TrainTaskStatus) bool {
	if a == nil || b == nil {
		return a == b
	}
	if !equalConditions(a.Conditions, b.Conditions) {
		return false
	}
	ca, cb := *a, *b
	ca.Conditions = nil
	cb.Conditions = nil
	return apiequality.Semantic.DeepEqual(ca, cb)
}

func (r *TrainTaskReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func taskHasWorkerOnNode(task *trainingv1alpha1.TrainTask, nodeName string) bool {
	for _, w := range task.Status.Workers {
		if w.Node == nodeName {
			return true
		}
	}
	return false
}
