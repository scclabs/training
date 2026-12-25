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
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8svalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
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
	"github.com/scclabs/training/internal/diagnosis"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

const (
	taskLabel  = render.TaskLabel
	roundLabel = render.RoundLabel

	jobCreationCheckInterval = 5 * time.Second
	nodeUnknownGrace         = time.Minute
	admissionRetryInterval   = 30 * time.Second
	maxAdmissionMessageBytes = 1024
	maxAutoExcludedNodes     = 16
)

// TrainTaskReconciler reconciles a TrainTask object using a pure native JobSet core
// with zero external CRD coupling.
type TrainTaskReconciler struct {
	client.Client
	// APIReader bypasses the informer cache only for rare point-checks (e.g. confirming
	// a started round workload was truly deleted rather than lagging behind informer sync).
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Recorder  recorder.EventRecorder

	// Embedded render options eliminate duplicate field plumbing across reconciler and renderer.
	render.Options

	// Cluster policy guardrails enforced in defense-in-depth validation (mirroring webhook options).
	RequireNonRoot        bool
	DisableAutoSSHSecret  bool
	DeniedPriorityClasses []string
	AllowedRuntimeClasses []string
	AllowedSchedulers     []string

	DefaultTTLSecondsAfterFinished  *int32
	DeleteFinishedTasksAfterSeconds *int32

	UnhealthyNodeConditions []NodeConditionRule
	UnhealthyNodeTaints     []NodeTaintRule
	ExtraNodeFaultPatterns  []*regexp.Regexp

	// PreflightSettleDuration bounds the failure-aggregation settle window for multi-replica
	// preflight checks (0 uses default 3s; negative disables settling).
	PreflightSettleDuration time.Duration

	// MaxConcurrentReconciles bounds parallel TrainTask reconciles (defaults to 16).
	MaxConcurrentReconciles int

	// Now and BackoffJitter are overridable for deterministic tests.
	Now           func() time.Time
	BackoffJitter func(base time.Duration) time.Duration

	// Lock-free node health snapshot populated synchronously by the Node watch predicate
	// (with cache fallback when SetupWithManager has not enabled the watch snapshot).
	trackerOnce sync.Once
	nodeTracker diagnosis.NodeHealthTracker

	// Bounded per-JobSet throttle map for direct Event API lookups during startup diagnosis.
	eventChecksMu sync.Mutex
	eventChecks   map[string]eventCheckEntry
}

// +kubebuilder:rbac:groups=training.scclabs.dev,resources=traintasks,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=training.scclabs.dev,resources=traintasks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=jobset.x-k8s.io,resources=jobsets,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=create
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
	origStatus := *task.Status.DeepCopy()
	prevObservedGen := task.Status.ObservedGeneration
	delta := &roundMetricDelta{}

	var result ctrl.Result
	var err error
	beginRejected := false
	if task.Spec.RunID != task.Status.RunID {
		if task.Status.RunID != 0 && task.Spec.WantsRunning() && !r.validateDefenseInDepth(&task, 0) {
			// Preserve the active run intact when a rerun spec fails defense-in-depth validation.
			beginRejected = true
		} else {
			r.beginRun(&task, now, delta)
			prevObservedGen = 0
		}
	}

	if !beginRejected {
		r.applyResumeToken(&task)
		if task.Status.Phase != trainingv1alpha1.PhaseDebugHolding {
			r.applyDebugReleaseToken(&task)
		}
		task.Status.ObservedGeneration = task.Generation
		result, err = r.reconcile(ctx, &task, prevObservedGen, now, delta)
		if err != nil {
			return ctrl.Result{}, err
		}
	} else {
		task.Status.ObservedGeneration = task.Generation
		// Even when a rerun spec fails defense-in-depth validation, keep enforcing MaxRuntimeSeconds
		// on the active run so GPU workloads cannot run past their runtime ceiling.
		if !task.Status.Phase.IsTerminal() && task.Status.SegmentStartedAt != nil {
			if limit := task.Spec.EffectiveMaxRuntimeSeconds(); limit > 0 {
				liveSec := task.Status.LiveMeteredSeconds(now)
				if liveSec >= limit {
					r.endRun(&task, now, trainingv1alpha1.ReasonMaxRuntimeExceeded, delta)
					result = r.maybeCleanupTTL(ctx, &task, now, delta)
				} else {
					result = ctrl.Result{RequeueAfter: time.Duration(max(limit-liveSec, 1)) * time.Second}
				}
			}
		}
	}

	if !equalStatus(&origStatus, &task.Status) {
		base := &trainingv1alpha1.TrainTask{
			Name:            task.Name,
			Namespace:       task.Namespace,
			ResourceVersion: task.ResourceVersion,
			Status:          origStatus,
		}
		target := &trainingv1alpha1.TrainTask{
			Name:            task.Name,
			Namespace:       task.Namespace,
			ResourceVersion: task.ResourceVersion,
			Status:          task.Status,
		}
		if err := r.Status().Patch(ctx, target,
			client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: 200 * time.Millisecond}, nil
			}
			if apierrors.IsNotFound(err) {
				return ctrl.Result{}, nil
			}
			return ctrl.Result{}, err
		}
		task.ResourceVersion = target.ResourceVersion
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

func (r *TrainTaskReconciler) validationOptions() validation.Options {
	return validation.Options{
		EnforceDefaultQueue:         r.EnforceDefaultQueue && r.DefaultQueueName != "" && r.DefaultQueueName != render.NoQueue,
		AllowCustomServiceAccount:   r.AllowCustomServiceAccount,
		AllowHostNetwork:            !r.DisallowHostNetwork,
		RequireNonRoot:              r.RequireNonRoot,
		DisableAutoSSHSecret:        r.DisableAutoSSHSecret,
		RuntimeImageDisabled:        !render.UsesBuiltinRuntime(r.Options),
		DefaultPreflightMinReplicas: r.DefaultPreflightMinReplicas,
		DeniedPriorityClasses:       r.DeniedPriorityClasses,
		AllowedRuntimeClasses:       r.AllowedRuntimeClasses,
		AllowedSchedulers:           r.AllowedSchedulers,
		PassthroughLabelPrefixes:    r.PassthroughLabelPrefixes,
		GPUResourceNames:            r.EffectiveGPUResourceNames(),
		RDMAResourceName:            r.RDMAResourceName,
	}
}

func (r *TrainTaskReconciler) validateDefenseInDepth(task *trainingv1alpha1.TrainTask, prevObservedGen int64) bool {
	opts := r.validationOptions()
	specUnchanged := prevObservedGen > 0 && prevObservedGen == task.Generation &&
		!meta.IsStatusConditionFalse(task.Status.Conditions, trainingv1alpha1.ConditionSpecValid)

	var errs field.ErrorList
	if specUnchanged {
		errs = validation.ValidateTrainTaskMetadata(task, opts)
	} else {
		errs = validation.ValidateTrainTaskCreate(task, opts)
	}
	if len(errs) == 0 {
		meta.RemoveStatusCondition(&task.Status.Conditions, trainingv1alpha1.ConditionSpecValid)
		return true
	}
	msg := errs.ToAggregate().Error()
	task.Status.Message = "Invalid spec: " + msg
	r.setCondition(task, trainingv1alpha1.ConditionSpecValid, metav1.ConditionFalse, "InvalidSpec", msg)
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

func (r *TrainTaskReconciler) applyDebugReleaseToken(task *trainingv1alpha1.TrainTask) {
	if tok := debugReleaseToken(task); tok != "" && tok != task.Status.ObservedDebugReleaseToken {
		task.Status.ObservedDebugReleaseToken = tok
	}
}

func sanitizeExcludedNodes(nodes []string) []string {
	if len(nodes) == 0 {
		return nil
	}
	out := make([]string, 0, len(nodes))
	for _, raw := range nodes {
		name := strings.TrimSpace(raw)
		if isValidExcludedNodeName(name) && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func isValidExcludedNodeName(name string) bool {
	return name != "" && len(name) <= 63 &&
		naming.ValidateResourceName(name) == nil &&
		len(k8svalidation.IsValidLabelValue(name)) == 0
}

func (r *TrainTaskReconciler) beginRun(
	task *trainingv1alpha1.TrainTask,
	now time.Time,
	delta *roundMetricDelta,
) {
	oldRun := task.Status.RunID
	if oldRun != 0 {
		if task.Status.SegmentStartedAt != nil {
			r.closeSegment(task, now, trainingv1alpha1.ReasonUserStopped)
			delta.roundTermination(trainingv1alpha1.ReasonUserStopped)
		}
		if task.Spec.WantsRunning() {
			keepName := render.JobSetName(task, render.Round{RunID: task.Spec.RunID, Round: 1})
			delta.deferDeleteStaleJobSets(keepName)
			if !taskHasExposedPorts(task) {
				delta.deferNetworkCleanup()
			}
		} else {
			delta.deferDeleteAllJobSets()
			delta.deferNetworkCleanup()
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
	task.Status.ExcludedNodes = sanitizeExcludedNodes(task.Spec.ExcludedNodes)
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
	meta.RemoveStatusCondition(&task.Status.Conditions, trainingv1alpha1.ConditionDebugHolding)

	if !task.Spec.WantsRunning() {
		task.Status.Phase = trainingv1alpha1.PhaseStopped
		task.Status.Reason = trainingv1alpha1.ReasonUserStopped
		task.Status.Message = "Stopped: created or started in suspended state"
		task.Status.CompletionTime = nil
		r.setCondition(task, trainingv1alpha1.ConditionStopped, metav1.ConditionTrue, "UserStopped", "stopped by the user")
		r.setCondition(task, trainingv1alpha1.ConditionWorkersReady, metav1.ConditionFalse, "Stopped", "task stopped by user")
		return
	}

	task.Status.Phase = trainingv1alpha1.PhaseQueued
	task.Status.Message = "Queued"
	r.setCondition(task, trainingv1alpha1.ConditionStopped, metav1.ConditionFalse, "RunStarted", "run started")
	if oldRun != 0 {
		delta.deferEvent(corev1.EventTypeNormal, "RunStarted", fmt.Sprintf("run %d started", task.Spec.RunID))
	}
}

func (r *TrainTaskReconciler) syncSpecExcludedNodes(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	now time.Time,
	delta *roundMetricDelta,
) (bool, ctrl.Result) {
	if task.Status.Phase.IsTerminal() {
		return false, ctrl.Result{}
	}
	if len(task.Spec.ExcludedNodes) == 0 && len(task.Status.ExcludedNodes) == 0 {
		return false, ctrl.Result{}
	}
	// Prune excess auto-excluded entries beyond maxAutoExcludedNodes so status.excludedNodes
	// stays strictly O(1) bounded even across repeated in-place spec.excludedNodes edits.
	r.pruneExcludedNodes(task)

	var newlyAdded bool
	var affectedRunning bool
	for _, rawNode := range task.Spec.ExcludedNodes {
		nodeName := strings.TrimSpace(rawNode)
		if !isValidExcludedNodeName(nodeName) || slices.Contains(task.Status.ExcludedNodes, nodeName) {
			continue
		}
		r.excludeNode(task, nodeName, delta)
		newlyAdded = true
	}

	// Look up the current round JobSet (if present) so we avoid deleting an already-admitted or
	// completed JobSet, and filter pods strictly by its UID.
	h, hasJS, jsErr := r.getRoundJobSet(ctx, task, round)
	var currentUID types.UID
	if jsErr == nil && hasJS && h.controlledByTask {
		if h.done && h.outcomeReason == trainingv1alpha1.ReasonSucceeded {
			return false, ctrl.Result{}
		}
		currentUID = h.uid
	}

	for _, nodeName := range task.Status.ExcludedNodes {
		if nodeName == "" {
			continue
		}
		if r.taskHasPodOnNode(ctx, task, currentUID, round, nodeName) {
			if slices.Contains(task.Spec.ExcludedNodes, nodeName) {
				r.reportSuspectedNode(task, round, nodeName, "user", "UserExcludedNode",
					fmt.Sprintf("user excluded node %s via spec.excludedNodes", nodeName), delta)
			}
			affectedRunning = true
		}
	}
	if affectedRunning {
		return true, r.finishRound(ctx, task, round, now, trainingv1alpha1.ReasonNodeFailure, "", delta)
	}
	// If new excluded nodes arrived while the round JobSet is still queued (suspended),
	// recreate it so its NodeAffinity immediately reflects the updated exclusion list.
	if newlyAdded && task.Status.Phase == trainingv1alpha1.PhaseQueued && task.Status.StartedRound == round.Round &&
		jsErr == nil && hasJS && h.controlledByTask && h.suspended && !h.done {
		task.Status.StartedRound = 0
		delta.deferDelete(round)
		delta.deferEvent(corev1.EventTypeNormal, "ExcludedNodesUpdated",
			"recreating queued JobSet with updated spec.excludedNodes")
		return true, ctrl.Result{RequeueAfter: time.Second}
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
			if err := r.Create(ctx, desired); err != nil {
				if apierrors.IsAlreadyExists(err) {
					return fmt.Errorf("endpoint service %s already exists and is not owned by TrainTask %s",
						desired.Name, task.Name)
				}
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
		default:
			return fmt.Errorf("endpoint service %s is owned by another object", desired.Name)
		}
	}
	existingSvcs, err := r.listTaskServices(ctx, task)
	if err != nil {
		return fmt.Errorf("list endpoint services: %w", err)
	}
	for i := range existingSvcs {
		svc := &existingSvcs[i]
		if !metav1.IsControlledBy(svc, task) {
			continue
		}
		if _, keep := desiredNames[svc.Name]; !keep {
			if err := client.IgnoreNotFound(r.Delete(ctx, svc)); err != nil {
				return fmt.Errorf("delete obsolete endpoint service %s: %w", svc.Name, err)
			}
		}
	}
	task.Status.Endpoints = endpoints
	return nil
}

// SetupWithManager sets up the controller, field indexes, and lock-free Node health snapshot.
func (r *TrainTaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("training")
	}
	if err := RegisterTrainTaskFieldIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return err
	}
	r.tracker().EnableSnapshot()

	workers := r.MaxConcurrentReconciles
	if workers <= 0 {
		workers = 16
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&trainingv1alpha1.TrainTask{}, builder.WithPredicates(trainTaskEventPredicate())).
		Owns(&jobsetv1alpha2.JobSet{}, builder.WithPredicates(jobSetEventPredicate())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToTask),
			builder.WithPredicates(podEventPredicate())).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.mapNodeToTasks),
			builder.WithPredicates(r.nodeHealthTransitionPredicate())).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: workers}).
		Named("traintask").
		Complete(r)
}

func (r *TrainTaskReconciler) mapPodToTask(_ context.Context, obj client.Object) []ctrl.Request {
	labels := obj.GetLabels()
	if taskName, ok := labels[taskLabel]; ok && taskName != "" {
		return []ctrl.Request{{Namespace: obj.GetNamespace(), Name: taskName}}
	}
	return nil
}

// equalStatus performs a typed equality check across every TrainTaskStatus field
// while ignoring condition LastTransitionTime churn.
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
		a.ObservedDebugReleaseToken == b.ObservedDebugReleaseToken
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
		equalRoleStatuses(a.Roles, b.Roles) &&
		slices.Equal(a.ExcludedNodes, b.ExcludedNodes) &&
		slices.Equal(a.Endpoints, b.Endpoints) &&
		equalConditions(a.Conditions, b.Conditions)
}

func equalRoleStatuses(a, b []trainingv1alpha1.RoleStatus) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name ||
			a[i].Replicas != b[i].Replicas ||
			a[i].GPUType != b[i].GPUType ||
			a[i].GPUs != b[i].GPUs ||
			a[i].Pending != b[i].Pending ||
			a[i].Running != b[i].Running ||
			a[i].Ready != b[i].Ready ||
			a[i].Succeeded != b[i].Succeeded ||
			a[i].Failed != b[i].Failed ||
			!validation.ResourceListSemanticEqual(a[i].Resources, b[i].Resources) {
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
	r.setCondition(task, trainingv1alpha1.ConditionAdmitted, status, reason, message)
}

func (r *TrainTaskReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
