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
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/core"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/validation"
)

const (
	// ConditionAdmitted reports Kueue admission state (True = admitted, False = queued/rejected).
	ConditionAdmitted = trainingv1alpha1.ConditionAdmitted
	// ConditionWorkersReady reports whether all workers of the round are running.
	ConditionWorkersReady = trainingv1alpha1.ConditionWorkersReady
	// ConditionStopped reports the user-requested stop.
	ConditionStopped = trainingv1alpha1.ConditionStopped
	// ConditionDebugHolding reports an active hold-on-failure inspection window.
	ConditionDebugHolding = trainingv1alpha1.ConditionDebugHolding
	// ConditionSpecValid reports defense-in-depth spec validation state.
	ConditionSpecValid = trainingv1alpha1.ConditionSpecValid
	// ConditionInstanceTypeReady reports whether spec.instanceTypeRef resolved.
	ConditionInstanceTypeReady = trainingv1alpha1.ConditionInstanceTypeReady
	// ConditionModelMountsReady reports whether spec.modelMounts resolved.
	ConditionModelMountsReady = trainingv1alpha1.ConditionModelMountsReady

	// ConditionReasonAdmitted / NotAdmitted / AdmissionRejected qualify ConditionAdmitted.
	ConditionReasonAdmitted          = trainingv1alpha1.ConditionReasonAdmitted
	ConditionReasonNotAdmitted       = trainingv1alpha1.ConditionReasonNotAdmitted
	ConditionReasonAdmissionRejected = trainingv1alpha1.ConditionReasonAdmissionRejected

	legacyConditionQueued = "Queued"

	taskLabel  = render.TaskLabel
	roundLabel = render.RoundLabel

	startupTimeout             = 15 * time.Minute
	jobCreationCheckInterval   = 5 * time.Second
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

	DefaultTTLSecondsAfterFinished  *int32
	DeleteFinishedTasksAfterSeconds *int32

	UnhealthyNodeConditions []NodeConditionRule
	UnhealthyNodeTaints     []NodeTaintRule

	// Optional pluggable adapters (nil disables each integration cleanly).
	FlavorResolver     core.FlavorResolver
	ModelMountResolver core.ModelMountResolver
	FaultSink          core.FaultSink

	// MaxConcurrentReconciles bounds parallel TrainTask reconciles (defaults to 16).
	MaxConcurrentReconciles int

	// Now and BackoffJitter are overridable for deterministic tests.
	Now           func() time.Time
	BackoffJitter func(base time.Duration) time.Duration
}

// +kubebuilder:rbac:groups=training.scclabs.dev,resources=traintasks,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=training.scclabs.dev,resources=traintasks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=jobset.x-k8s.io,resources=jobsets,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=get;list;create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile drives one TrainTask through its lifecycle with a single status patch point.
func (r *TrainTaskReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var task trainingv1alpha1.TrainTask
	if err := r.Get(ctx, req.NamespacedName, &task); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !task.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	now := r.now()
	origTask := task.DeepCopy()
	delta := &roundMetricDelta{}

	if task.Spec.RunID != task.Status.RunID {
		if err := r.beginRun(ctx, &task, delta); err != nil {
			return ctrl.Result{}, err
		}
	}

	r.applyResumeToken(&task)
	task.Status.ObservedGeneration = task.Generation

	result, err := r.reconcile(ctx, &task, now, delta)
	if err != nil {
		return ctrl.Result{}, err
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
	delta.applyTransientEvents(r, &task)
	if err := r.runDeferredDeletes(ctx, &task, delta); err != nil {
		return ctrl.Result{}, err
	}
	return result, nil
}

func (r *TrainTaskReconciler) validateDefenseInDepth(task *trainingv1alpha1.TrainTask) bool {
	opts := validation.Options{
		EnforceDefaultQueue:       r.EnforceDefaultQueue && r.DefaultQueueName != "" && r.DefaultQueueName != render.NoQueue,
		AllowCustomServiceAccount: r.AllowCustomServiceAccount,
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
	delta *roundMetricDelta,
) error {
	oldRun := task.Status.RunID
	if oldRun != 0 {
		if err := r.deleteAllOwnedJobSets(ctx, task); err != nil {
			return err
		}
		if err := r.cleanupTaskNetworkResources(ctx, task); err != nil {
			return err
		}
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
	task.Status.ObservedDebugReleaseToken = debugReleaseToken(task)
	task.Status.MeteredSeconds = 0
	task.Status.WorkerSummary = nil
	task.Status.Endpoints = nil
	task.Status.Roles = nil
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

	if !task.Spec.WantsRunning() {
		task.Status.Phase = trainingv1alpha1.PhaseStopped
		task.Status.Reason = trainingv1alpha1.ReasonUserStopped
		task.Status.Message = "Stopped: created or started in suspended state"
		task.Status.CompletionTime = nil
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
		if r.taskHasPodOnNode(ctx, task, round, nodeName) {
			r.reportSuspectedNode(ctx, task, round, nodeName, "user", "UserExcludedNode",
				fmt.Sprintf("user excluded node %s via spec.excludedNodes", nodeName))
			affectedRunning = true
		}
	}
	if affectedRunning && !task.Status.Phase.IsTerminal() {
		return true, r.finishRound(ctx, task, round, now, trainingv1alpha1.ReasonNodeFailure, "", delta)
	}
	return false, ctrl.Result{}
}

func (r *TrainTaskReconciler) ensureTaskServices(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) error {
	svcs, endpoints := render.TaskServices(task, round)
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
		Owns(&jobsetv1alpha2.JobSet{}, builder.WithPredicates(jobSetEventPredicate())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToTask),
			builder.WithPredicates(podEventPredicate())).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.mapNodeToTasks),
			builder.WithPredicates(r.nodeHealthTransitionPredicate())).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: workers})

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

func (r *TrainTaskReconciler) mapPodToTask(_ context.Context, obj client.Object) []ctrl.Request {
	labels := obj.GetLabels()
	if taskName, ok := labels[taskLabel]; ok && taskName != "" {
		return []ctrl.Request{{Namespace: obj.GetNamespace(), Name: taskName}}
	}
	return nil
}

// equalStatus performs a zero-allocation typed equality check across every
// TrainTaskStatus field while ignoring condition LastTransitionTime churn.
// Completeness against TrainTaskStatus struct fields is enforced by reflection
// in TestEqualStatusCoversAllFields.
func equalStatus(a, b *trainingv1alpha1.TrainTaskStatus) bool {
	if a == nil || b == nil {
		return a == b
	}
	return equalStatusStrings(a, b) &&
		equalStatusCounters(a, b) &&
		equalStatusTimes(a, b) &&
		equalStatusComposites(a, b)
}

func equalStatusStrings(a, b *trainingv1alpha1.TrainTaskStatus) bool {
	return a.Phase == b.Phase &&
		a.Message == b.Message &&
		a.Reason == b.Reason &&
		a.StartingStep == b.StartingStep &&
		a.LastFailureSummary == b.LastFailureSummary &&
		a.ObservedResumeToken == b.ObservedResumeToken &&
		a.ObservedDebugReleaseToken == b.ObservedDebugReleaseToken &&
		a.InstanceType == b.InstanceType &&
		a.GPUType == b.GPUType
}

func equalStatusCounters(a, b *trainingv1alpha1.TrainTaskStatus) bool {
	return a.RunID == b.RunID &&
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
		a.MeteredSeconds == b.MeteredSeconds &&
		a.ObservedGeneration == b.ObservedGeneration
}

func equalStatusTimes(a, b *trainingv1alpha1.TrainTaskStatus) bool {
	return equalTimePtr(a.QueuedSince, b.QueuedSince) &&
		equalTimePtr(a.StartingSince, b.StartingSince) &&
		equalTimePtr(a.NextRoundAfter, b.NextRoundAfter) &&
		equalTimePtr(a.DebugHoldUntil, b.DebugHoldUntil) &&
		equalTimePtr(a.SegmentStartedAt, b.SegmentStartedAt) &&
		equalTimePtr(a.StartedAt, b.StartedAt) &&
		equalTimePtr(a.CompletionTime, b.CompletionTime)
}

func equalStatusComposites(a, b *trainingv1alpha1.TrainTaskStatus) bool {
	return equalWorkerSummary(a.WorkerSummary, b.WorkerSummary) &&
		equalWorkerResources(a.Resources, b.Resources) &&
		equalRoleResourceSummaries(a.Roles, b.Roles) &&
		slices.Equal(a.ExcludedNodes, b.ExcludedNodes) &&
		slices.Equal(a.Endpoints, b.Endpoints) &&
		slices.Equal(a.ModelMounts, b.ModelMounts) &&
		equalConditions(a.Conditions, b.Conditions)
}

func equalRoleResourceSummaries(a, b []trainingv1alpha1.RoleResourceSummary) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name ||
			a[i].Replicas != b[i].Replicas ||
			a[i].InstanceType != b[i].InstanceType ||
			a[i].GPUType != b[i].GPUType ||
			!equalWorkerResources(a[i].Resources, b[i].Resources) {
			return false
		}
	}
	return true
}

func equalTimePtr(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Time.Equal(b.Time)
}

func equalWorkerSummary(a, b *trainingv1alpha1.WorkerSummary) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalWorkerResources(a, b *trainingv1alpha1.WorkerResources) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.SemanticEqual(*b)
}

func debugReleaseToken(task *trainingv1alpha1.TrainTask) string {
	if task == nil || task.Spec.Debug == nil {
		return ""
	}
	return strings.TrimSpace(task.Spec.Debug.ReleaseToken)
}

func (r *TrainTaskReconciler) setAdmittedCondition(
	task *trainingv1alpha1.TrainTask,
	status metav1.ConditionStatus,
	reason, message string,
) {
	meta.RemoveStatusCondition(&task.Status.Conditions, legacyConditionQueued)
	r.setCondition(task, ConditionAdmitted, status, reason, message)
}

func (r *TrainTaskReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
