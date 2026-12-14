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
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/metrics"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/naming"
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

	// ConditionReasonAdmitted / NotAdmitted qualify ConditionQueued.
	ConditionReasonAdmitted    = "Admitted"
	ConditionReasonNotAdmitted = "NotAdmitted"

	taskLabel  = render.TaskLabel
	roundLabel = render.RoundLabel

	queueRequeue     = 10 * time.Second
	startupTimeout   = 15 * time.Minute
	nodeUnknownGrace = time.Minute
	maxExcludedNodes = 8
)

// TrainTaskReconciler reconciles a TrainTask object.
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
	RDMAResourceName               string
	RDMAPerWorker                  int32
	DatasetCSIDriver               string
	DefaultMasterPort              int32
	DefaultCheckpointGraceSeconds  int64
	DefaultQueueName               string
	EnforceDefaultQueue            bool
	DisallowHostNetwork            bool
	RelaxedWorkerSecurity          bool
	EnableTaskNetworkPolicy        bool
	PassthroughLabelPrefixes       []string
	AllowedModelNamespaces         []string
	DefaultTTLSecondsAfterFinished *int32

	UnhealthyNodeConditions []NodeConditionRule
	UnhealthyNodeTaints     []NodeTaintRule

	// DisableNodeReporting turns off automatic/manual NodeReport submission.
	DisableNodeReporting bool
	// DisableWorkspaceIntegration decouples workspace.scclabs.dev InstanceType resolution and watch.
	DisableWorkspaceIntegration bool
	// DisableModelHubIntegration decouples modelhub.scclabs.dev ModelCache resolution and watch.
	DisableModelHubIntegration bool

	// ShardCount and ShardID enable horizontal multi-replica sharding by TrainTask key hash.
	ShardCount int
	ShardID    int

	// LogTimestampReader reads worker container log timestamps for active stall detection.
	LogTimestampReader LogTimestampReader

	// GPUUtilizationReader queries DCGM/Prometheus SM utilization for hardware GPU-idle governance.
	GPUUtilizationReader GPUUtilizationReader

	// UseFieldIndex enables O(1) indexed lookups when registered with a Manager.
	UseFieldIndex bool

	// MaxConcurrentReconciles bounds parallel TrainTask reconciles (defaults to 16 in SetupWithManager).
	MaxConcurrentReconciles int

	// Now is overridable for tests.
	Now func() time.Time

	stall stallTracker
}

// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintasks,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintasks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintasks/finalizers,verbs=update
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
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes,verbs=get;list;watch
// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=modelcaches,verbs=get;list;watch

// Reconcile drives one TrainTask through its lifecycle with a single status persistence point.
func (r *TrainTaskReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	if !r.ownsShard(req.Namespace, req.Name) {
		return ctrl.Result{}, nil
	}

	var task trainjobv1alpha1.TrainTask
	if err := r.Get(ctx, req.NamespacedName, &task); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !task.DeletionTimestamp.IsZero() {
		r.stall.delete(task.Namespace + "/" + task.Name)
		return ctrl.Result{}, nil
	}

	now := r.now()
	origTask := task.DeepCopy()
	origStatus := origTask.Status.DeepCopy()

	delta := &roundMetricDelta{}

	if task.Spec.RunID != task.Status.RunID {
		if err := r.beginRun(ctx, &task, delta); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Declarative continue from terminal states via spec.resumeToken.
	r.applyResumeToken(&task)

	task.Status.ObservedGeneration = task.Generation

	result, err := r.reconcile(ctx, &task, now, delta)
	if err != nil {
		return ctrl.Result{}, err
	}

	if !equalStatus(origStatus, &task.Status) {
		if err := r.Status().Update(ctx, &task); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: time.Second}, nil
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

func (r *TrainTaskReconciler) reconcile(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	now time.Time, delta *roundMetricDelta) (ctrl.Result, error) {
	if !task.Spec.WantsRunning() {
		if task.Status.Phase != trainjobv1alpha1.PhaseStopped {
			r.stopRound(task, now, trainjobv1alpha1.ReasonUserStopped, delta)
			task.Status.Phase = trainjobv1alpha1.PhaseStopped
			task.Status.Reason = trainjobv1alpha1.ReasonUserStopped
			task.Status.Message = "已停止：用户停止运行，worker 已释放"
			task.Status.CompletionTime = timePtr(now)
			r.setCondition(task, ConditionStopped, metav1.ConditionTrue, "UserStopped", "stopped by the user")
			r.setCondition(task, ConditionWorkersReady, metav1.ConditionFalse, "Stopped", "task stopped by user")
			meta.RemoveStatusCondition(&task.Status.Conditions, ConditionDebugHolding)
			delta.terminalTransition(trainjobv1alpha1.PhaseStopped, trainjobv1alpha1.ReasonUserStopped)
			delta.deferEvent(corev1.EventTypeNormal, "Stopped", "task stopped by user")
		}
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	if task.Status.Phase == trainjobv1alpha1.PhaseStopped {
		r.resumeStopped(task)
	}

	if task.Status.CurrentWorkers <= 0 {
		task.Status.CurrentWorkers = task.Spec.DesiredTotalWorkers()
	}

	round := render.Round{
		RunID:            task.Spec.RunID,
		Round:            max(task.Status.Round, 1),
		RestartCount:     task.Status.RestartCount,
		EffectiveWorkers: task.Status.CurrentWorkers,
		ExcludedNodes:    task.Status.ExcludedNodes,
	}

	// Sync declarative spec.excludedNodes into status.excludedNodes and reschedule if
	// a newly excluded node currently hosts an active worker pod.
	if handled, res := r.syncSpecExcludedNodes(ctx, task, round, now, delta); handled {
		return res, nil
	}

	if task.Status.Phase.IsTerminal() {
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	effective, flavor, roleFlavors, err := r.resolveInstanceType(ctx, task)
	if err != nil {
		r.markInstanceTypeFailed(task, err)
		return ctrl.Result{}, nil
	}
	if !r.resolveModelMounts(ctx, task, effective) {
		return ctrl.Result{}, nil
	}

	round.Flavor = flavor
	round.RoleFlavors = roleFlavors
	round.ExcludedNodes = task.Status.ExcludedNodes
	task.Status.Round = round.Round
	task.Status.RunID = task.Spec.RunID

	liveSec, _ := task.Status.LiveMeteredTotals(now)
	if limit := task.Spec.FaultTolerance.MaxRuntimeSeconds; limit > 0 && liveSec >= limit {
		r.endRun(task, now, trainjobv1alpha1.ReasonMaxRuntimeExceeded, delta)
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	if task.Status.Phase == trainjobv1alpha1.PhaseRecovering && task.Status.NextRoundAfter != nil {
		if remaining := task.Status.NextRoundAfter.Sub(now); remaining > 0 {
			return ctrl.Result{RequeueAfter: remaining}, nil
		}
		task.Status.NextRoundAfter = nil
	}

	var tj trainerv1alpha1.TrainJob
	err = r.Get(ctx, types.NamespacedName{Namespace: task.Namespace, Name: render.Names(task.Name, round)}, &tj)
	switch {
	case apierrors.IsNotFound(err):
		if task.Status.StartedRound == round.Round && round.Round > 0 {
			log.FromContext(ctx).V(1).Info("Round TrainJob vanished",
				"trainTask", task.Name, "round", round.Round, "phase", task.Status.Phase)
			return r.finishRound(ctx, task, round, now, trainjobv1alpha1.ReasonPreempted,
				fmt.Sprintf("round %d was removed by the platform", round.Round), delta), nil
		}
		if free, err := r.roundNameAvailable(ctx, task, round); err != nil {
			return ctrl.Result{}, err
		} else if !free {
			log.FromContext(ctx).V(1).Info("Waiting for leftover round objects to go",
				"trainTask", task.Name, "round", round.Round)
			delta.deferEvent(corev1.EventTypeNormal, "RoundNameBusy",
				fmt.Sprintf("round %d name still held by leftover objects", round.Round))
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return r.startOrQueue(ctx, task, effective, round, now, delta)
	case err != nil:
		return ctrl.Result{}, err
	}

	if !metav1.IsControlledBy(&tj, task) {
		task.Status.StartedRound = 0
		if !tj.DeletionTimestamp.IsZero() {
			log.FromContext(ctx).V(1).Info("Waiting for foreign TrainJob to terminate",
				"trainTask", task.Name, "trainJob", tj.Name)
			delta.deferEvent(corev1.EventTypeNormal, "ForeignTrainJobTerminating",
				fmt.Sprintf("waiting for leftover TrainJob %s to go", tj.Name))
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		if err := r.Delete(ctx, &tj); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("delete foreign train job: %w", err)
		}
		delta.deferEvent(corev1.EventTypeNormal, "ForeignTrainJobDeleted",
			fmt.Sprintf("deleted leftover TrainJob %s owned by another TrainTask", tj.Name))
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	return r.observeRound(ctx, task, effective, &tj, round, now, delta)
}

// syncSpecExcludedNodes merges declarative spec.excludedNodes into status.excludedNodes.
// If any newly added node hosts an active worker pod, it reports a user Suspected NodeReport
// and reschedules the current round under the NodeFailure budget.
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
		if nodeName == "" {
			continue
		}
		if slices.Contains(task.Status.ExcludedNodes, nodeName) {
			continue
		}
		r.excludeNode(task, nodeName, delta)
		if taskHasWorkerOnNode(task, nodeName) {
			r.fileSuspectedNodeReport(ctx, task, round, nodeName, "user", "UserExcludedNode",
				fmt.Sprintf("user excluded node %s via spec.excludedNodes", nodeName))
			affectedRunning = true
		}
	}
	if affectedRunning && !task.Status.Phase.IsTerminal() {
		return true, r.finishRound(ctx, task, round, now, trainjobv1alpha1.ReasonNodeFailure, "", delta)
	}
	return false, ctrl.Result{}
}

func (r *TrainTaskReconciler) roundNameAvailable(ctx context.Context,
	task *trainjobv1alpha1.TrainTask, round render.Round) (bool, error) {
	name := render.Names(task.Name, round)
	key := types.NamespacedName{Namespace: task.Namespace, Name: name}

	var rt trainerv1alpha1.TrainingRuntime
	switch err := r.Get(ctx, key, &rt); {
	case err == nil:
		if !metav1.IsControlledBy(&rt, task) {
			return false, nil
		}
	case !apierrors.IsNotFound(err):
		return false, err
	}

	var js jobsetv1alpha2.JobSet
	switch err := r.Get(ctx, key, &js); {
	case err == nil:
		owner := metav1.GetControllerOf(&js)
		if owner == nil || owner.Kind != "TrainJob" {
			return false, nil
		}
		var tj trainerv1alpha1.TrainJob
		if err := r.Get(ctx, types.NamespacedName{Namespace: task.Namespace, Name: owner.Name}, &tj); err != nil {
			return false, nil
		}
		if tj.UID != owner.UID || !metav1.IsControlledBy(&tj, task) {
			return false, nil
		}
		return true, nil
	case !apierrors.IsNotFound(err):
		return false, err
	}

	var jobs batchv1.JobList
	listOpts := []client.ListOption{client.InNamespace(task.Namespace)}
	if r.UseFieldIndex {
		listOpts = append(listOpts, client.MatchingFields{JobSetNameIndexField: name})
	} else {
		listOpts = append(listOpts, client.MatchingLabels{"jobset.sigs.k8s.io/jobset-name": name})
	}
	if err := r.List(ctx, &jobs, listOpts...); err != nil {
		return false, err
	}
	return len(jobs.Items) == 0, nil
}

func (r *TrainTaskReconciler) startOrQueue(ctx context.Context, task, effective *trainjobv1alpha1.TrainTask,
	round render.Round, now time.Time, delta *roundMetricDelta) (ctrl.Result, error) {
	if task.Status.QueuedSince == nil {
		task.Status.QueuedSince = timePtr(now)
	}
	if r.queueExpired(task, now, delta) {
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	tj, err := r.startRound(ctx, task, effective, round)
	if err != nil {
		return ctrl.Result{}, err
	}
	task.Status.StartedRound = round.Round
	task.Status.CurrentWorkers = render.TotalWorkersForRound(effective, round)

	if !suspended(tj) {
		task.Status.Phase = trainjobv1alpha1.PhaseStarting
		task.Status.QueuedSince = nil
		task.Status.StartingSince = timePtr(now)
		task.Status.Message = "启动中：等待 worker 调度"
		r.setCondition(task, ConditionQueued, metav1.ConditionTrue, ConditionReasonAdmitted, "queueing disabled")
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	task.Status.Phase = trainjobv1alpha1.PhaseQueued
	task.Status.Message = "排队中：等待 Kueue 准入"
	r.setCondition(task, ConditionQueued, metav1.ConditionFalse, ConditionReasonNotAdmitted, "waiting for Kueue admission")
	delta.deferEvent(corev1.EventTypeNormal, "Queued", "TrainJob created suspended, waiting for Kueue admission")
	return ctrl.Result{RequeueAfter: queueRequeue}, nil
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
	}
}

func (r *TrainTaskReconciler) queueExpired(task *trainjobv1alpha1.TrainTask,
	now time.Time, delta *roundMetricDelta) bool {
	timeout := time.Duration(task.Spec.FaultTolerance.QueueTimeoutSeconds) * time.Second
	if timeout <= 0 || task.Status.QueuedSince == nil || now.Sub(task.Status.QueuedSince.Time) <= timeout {
		return false
	}
	r.stopRound(task, now, trainjobv1alpha1.ReasonQueueTimeout, delta)
	task.Status.Phase = trainjobv1alpha1.PhaseInterrupted
	task.Status.Reason = trainjobv1alpha1.ReasonQueueTimeout
	task.Status.Message = "已中断：排队超时，未获得资源"
	task.Status.CompletionTime = timePtr(now)
	r.setCondition(task, ConditionQueued, metav1.ConditionFalse, trainjobv1alpha1.ReasonQueueTimeout, "queue timeout")
	delta.terminalTransition(trainjobv1alpha1.PhaseInterrupted, trainjobv1alpha1.ReasonQueueTimeout)
	delta.deferEvent(corev1.EventTypeWarning, "QueueTimeout", "task waited longer than the queue timeout")
	return true
}

func (r *TrainTaskReconciler) ensureTaskNetworkPolicy(ctx context.Context, task *trainjobv1alpha1.TrainTask) error {
	if !r.EnableTaskNetworkPolicy {
		return nil
	}
	np := render.TaskNetworkPolicy(task)
	if err := controllerutil.SetControllerReference(task, np, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, np); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create network policy: %w", err)
	}
	return nil
}

func (r *TrainTaskReconciler) ensureTaskServices(ctx context.Context, task, effective *trainjobv1alpha1.TrainTask, round render.Round) error {
	svcs, endpoints := render.TaskServices(effective, round)
	if len(svcs) == 0 {
		task.Status.Endpoints = nil
		return nil
	}
	for _, desired := range svcs {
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
		default:
			if metav1.IsControlledBy(&existing, task) {
				existing.Spec.Selector = desired.Spec.Selector
				existing.Spec.Ports = desired.Spec.Ports
				if err := r.Update(ctx, &existing); err != nil {
					return fmt.Errorf("update endpoint service %s: %w", desired.Name, err)
				}
			}
		}
	}
	task.Status.Endpoints = endpoints
	return nil
}

func (r *TrainTaskReconciler) startRound(ctx context.Context, task, effective *trainjobv1alpha1.TrainTask, round render.Round) (*trainerv1alpha1.TrainJob, error) {
	if err := r.ensureTaskNetworkPolicy(ctx, task); err != nil {
		return nil, err
	}
	if err := r.ensureTaskServices(ctx, task, effective, round); err != nil {
		return nil, err
	}
	opts := r.renderOptions()

	rt := render.TrainingRuntime(effective, round, opts)
	if err := controllerutil.SetControllerReference(task, rt, r.Scheme); err != nil {
		return nil, err
	}
	if err := r.Create(ctx, rt); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("create training runtime: %w", err)
		}
		var existing trainerv1alpha1.TrainingRuntime
		if getErr := r.Get(ctx, client.ObjectKeyFromObject(rt), &existing); getErr != nil {
			return nil, fmt.Errorf("get existing training runtime: %w", getErr)
		}
		if !metav1.IsControlledBy(&existing, task) {
			return nil, fmt.Errorf("training runtime %s already exists and is not owned by TrainTask %s", rt.Name, task.Name)
		}
	}

	tj := render.TrainJob(effective, round, opts)
	if err := controllerutil.SetControllerReference(task, tj, r.Scheme); err != nil {
		return nil, err
	}
	if err := r.Create(ctx, tj); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("create train job: %w", err)
		}
		var existing trainerv1alpha1.TrainJob
		if getErr := r.Get(ctx, client.ObjectKeyFromObject(tj), &existing); getErr != nil {
			return nil, fmt.Errorf("get existing train job: %w", getErr)
		}
		if !metav1.IsControlledBy(&existing, task) {
			return nil, fmt.Errorf("train job %s already exists and is not owned by TrainTask %s", tj.Name, task.Name)
		}
		return &existing, nil
	}
	return tj, nil
}

const (
	stallActionWarn = "Warn"
	stallActionFail = "Fail"
)

func (r *TrainTaskReconciler) observeRound(ctx context.Context, task, effective *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob, round render.Round, now time.Time, delta *roundMetricDelta) (ctrl.Result, error) {

	pods, err := r.roundPods(ctx, task, tj, round)
	if err != nil {
		return ctrl.Result{}, err
	}

	if res, handled := r.observeQueuedRound(ctx, task, tj, now, delta); handled {
		return res, nil
	}

	if suspended(tj) {
		return r.finishRound(ctx, task, round, now, trainjobv1alpha1.ReasonPreempted,
			"Kueue suspended the TrainJob to reclaim its quota", delta), nil
	}

	r.refreshWorkers(task, pods)
	wantWorkers := int(render.TotalWorkersForRound(effective, round))

	if task.Status.Phase == trainjobv1alpha1.PhaseStarting || task.Status.Phase == trainjobv1alpha1.PhaseRecovering {
		return r.observeStartingRound(ctx, task, effective, tj, round, pods, wantWorkers, now, delta), nil
	}
	if task.Status.Phase == trainjobv1alpha1.PhaseDebugHolding {
		return r.observeDebugHoldingRound(ctx, task, tj, round, pods, now, delta), nil
	}
	return r.observeRunningRound(ctx, task, tj, round, pods, now, delta), nil
}

func (r *TrainTaskReconciler) observeQueuedRound(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob, now time.Time, delta *roundMetricDelta) (ctrl.Result, bool) {
	if task.Status.Phase != trainjobv1alpha1.PhaseQueued && task.Status.Phase != "" &&
		(task.Status.Phase != trainjobv1alpha1.PhaseRecovering || !suspended(tj)) {
		return ctrl.Result{}, false
	}
	if suspended(tj) {
		if task.Status.QueuedSince == nil {
			task.Status.QueuedSince = timePtr(now)
		}
		if r.queueExpired(task, now, delta) {
			return r.maybeCleanupTTL(ctx, task, now), true
		}
		task.Status.Phase = trainjobv1alpha1.PhaseQueued
		task.Status.Message = "排队中：等待 Kueue 准入"
		r.setCondition(task, ConditionQueued, metav1.ConditionFalse, ConditionReasonNotAdmitted, "waiting for Kueue admission")
		return ctrl.Result{RequeueAfter: queueRequeue}, true
	}
	if task.Status.QueuedSince != nil {
		qName := render.QueueName(task, r.renderOptions())
		if qName == "" {
			qName = "none"
		}
		delta.observeQueueWait(qName, max(now.Sub(task.Status.QueuedSince.Time).Seconds(), 0))
	}
	task.Status.Phase = trainjobv1alpha1.PhaseStarting
	task.Status.QueuedSince = nil
	if task.Status.StartingSince == nil {
		task.Status.StartingSince = timePtr(now)
	}
	r.setCondition(task, ConditionQueued, metav1.ConditionTrue, ConditionReasonAdmitted, "admitted by Kueue")
	delta.deferEvent(corev1.EventTypeNormal, "Admitted", "Kueue admitted the TrainJob")
	return ctrl.Result{}, false
}

func (r *TrainTaskReconciler) observeStartingRound(ctx context.Context, task, effective *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob, round render.Round, pods []corev1.Pod, wantWorkers int,
	now time.Time, delta *roundMetricDelta) ctrl.Result {
	if allRunning(pods, wantWorkers) {
		if task.Status.StartingSince != nil {
			it := task.Status.InstanceType
			if it == "" {
				it = "custom"
			}
			delta.observeStartup(it, max(now.Sub(task.Status.StartingSince.Time).Seconds(), 0))
		}
		r.markRunning(task, effective, round, pods, now)
		delta.deferEvent(corev1.EventTypeNormal, "Running", "all workers are running")
		return r.runningRequeueResult(task, now)
	}
	// Fast-failing commands under hold-on-failure may flip Ready=False before the
	// controller observes PhaseRunning; enter DebugHolding immediately.
	if holdPod := detectDebugHoldPod(task, pods, now); holdPod != nil {
		r.openSegmentFromPods(task, effective, round, pods, now)
		return r.enterDebugHolding(task, holdPod, now, delta)
	}
	r.updateStartingStep(task, pods)
	if stepFailed := r.detectStartupFailure(ctx, task, round, pods, now, delta); stepFailed != "" {
		return r.finishRound(ctx, task, round, now, stepFailed, "", delta)
	}
	if done, reason := trainJobOutcome(tj); done {
		reason = r.enrichTerminalFailure(ctx, task, round, pods, now, reason, delta)
		r.openSegmentFromPods(task, effective, round, pods, now)
		return r.concludeRound(ctx, task, round, now, reason, delta)
	}
	return ctrl.Result{RequeueAfter: 5 * time.Second}
}

func (r *TrainTaskReconciler) observeDebugHoldingRound(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob, round render.Round, pods []corev1.Pod,
	now time.Time, delta *roundMetricDelta) ctrl.Result {
	if done, reason := trainJobOutcome(tj); done {
		reason = r.enrichTerminalFailure(ctx, task, round, pods, now, reason, delta)
		return r.concludeRound(ctx, task, round, now, reason, delta)
	}
	if task.Spec.Debug != nil && task.Spec.Debug.Release {
		delta.deferEvent(corev1.EventTypeNormal, "DebugHoldReleased", "debug hold released by user")
		return r.finishRound(ctx, task, round, now, trainjobv1alpha1.ReasonExitCode, "", delta)
	}
	if task.Status.DebugHoldUntil != nil && !now.Before(task.Status.DebugHoldUntil.Time) {
		return r.finishRound(ctx, task, round, now, trainjobv1alpha1.ReasonExitCode, "", delta)
	}
	if failed := r.detectWorkerFailure(ctx, task, round, pods, now, delta); failed != "" {
		return r.finishRound(ctx, task, round, now, failed, "", delta)
	}
	if task.Status.DebugHoldUntil != nil {
		return ctrl.Result{RequeueAfter: max(task.Status.DebugHoldUntil.Sub(now), time.Second)}
	}
	return ctrl.Result{RequeueAfter: 10 * time.Second}
}

func (r *TrainTaskReconciler) observeRunningRound(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob, round render.Round, pods []corev1.Pod,
	now time.Time, delta *roundMetricDelta) ctrl.Result {
	if done, reason := trainJobOutcome(tj); done {
		reason = r.enrichTerminalFailure(ctx, task, round, pods, now, reason, delta)
		return r.concludeRound(ctx, task, round, now, reason, delta)
	}
	if holdPod := detectDebugHoldPod(task, pods, now); holdPod != nil {
		return r.enterDebugHolding(task, holdPod, now, delta)
	}
	if failed := r.detectWorkerFailure(ctx, task, round, pods, now, delta); failed != "" {
		return r.finishRound(ctx, task, round, now, failed, "", delta)
	}
	if detected, stallReason, summary, stallRequeue := r.checkStall(ctx, task, pods, now); detected {
		redacted := naming.RedactSecrets(summary)
		cfg := task.Spec.FaultTolerance.StallDetection
		if cfg != nil && cfg.Action == stallActionWarn {
			r.setCondition(task, ConditionGPUUtilizationLow, metav1.ConditionTrue, stallReason, redacted)
			delta.deferEvent(corev1.EventTypeWarning, stallReason, redacted)
			return r.runningRequeueResult(task, now)
		}
		task.Status.LastFailureSummary = redacted
		if cfg != nil && cfg.Action == stallActionFail {
			r.endRun(task, now, stallReason, delta)
			if stallReason == trainjobv1alpha1.ReasonGPUIdleDetected {
				task.Status.Message = "失败：检测到 GPU 长期低利用率空转，任务终止"
			} else {
				task.Status.Message = "失败：检测到训练僵死，任务终止"
			}
			return r.maybeCleanupTTL(ctx, task, now)
		}
		return r.finishRound(ctx, task, round, now, stallReason, "", delta)
	} else if stallRequeue > 0 {
		res := r.runningRequeueResult(task, now)
		if res.RequeueAfter == 0 || stallRequeue < res.RequeueAfter {
			res.RequeueAfter = stallRequeue
		}
		return res
	}
	return r.runningRequeueResult(task, now)
}

func detectDebugHoldPod(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod, now time.Time) *corev1.Pod {
	if task.Spec.Debug == nil || task.Spec.Debug.RetainOnFailureSeconds <= 0 || task.Spec.Debug.Release {
		return nil
	}
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name != render.NodeContainerName {
				continue
			}
			if cs.State.Running == nil || cs.Ready {
				continue
			}
			// Require either we already observed Running or the container has been up
			// long enough (>=5s) for its initial readiness probe to distinguish hold vs startup.
			if task.Status.Phase == trainjobv1alpha1.PhaseRunning ||
				(!cs.State.Running.StartedAt.IsZero() && now.Sub(cs.State.Running.StartedAt.Time) >= 5*time.Second) {
				return p
			}
		}
	}
	return nil
}

func (r *TrainTaskReconciler) enterDebugHolding(
	task *trainjobv1alpha1.TrainTask,
	holdPod *corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) ctrl.Result {
	retain := time.Duration(task.Spec.Debug.RetainOnFailureSeconds) * time.Second
	until := now.Add(retain)
	task.Status.Phase = trainjobv1alpha1.PhaseDebugHolding
	task.Status.Reason = trainjobv1alpha1.ReasonDebugHolding
	task.Status.DebugHoldUntil = timePtr(until)
	task.Status.Message = fmt.Sprintf("保留现场中：worker %s 异常退出，容器保留至 %s 供排查（可 exec 排查或设置 spec.debug.release=true 提前释放）",
		holdPod.Name, until.UTC().Format(time.RFC3339))
	r.setCondition(task, ConditionDebugHolding, metav1.ConditionTrue, "RetainOnFailure",
		fmt.Sprintf("pod %s held for inspection until %s", holdPod.Name, until.UTC().Format(time.RFC3339)))
	r.setCondition(task, ConditionWorkersReady, metav1.ConditionFalse, "DebugHolding", "worker container held on failure")
	delta.deferEvent(corev1.EventTypeWarning, "DebugHolding",
		fmt.Sprintf("worker pod %s exited non-zero and is retained for %s", holdPod.Name, retain))
	return ctrl.Result{RequeueAfter: retain}
}

func (r *TrainTaskReconciler) runningRequeueResult(task *trainjobv1alpha1.TrainTask, now time.Time) ctrl.Result {
	var requeue time.Duration
	if limit := task.Spec.FaultTolerance.MaxRuntimeSeconds; limit > 0 {
		liveSec, _ := task.Status.LiveMeteredTotals(now)
		rem := max(limit-liveSec, 1)
		requeue = time.Duration(rem) * time.Second
	}
	if threshold := effectiveStallThreshold(task.Spec.FaultTolerance.StallDetection); threshold > 0 && r.LogTimestampReader != nil {
		probe := min(max(threshold/3, 15*time.Second), 5*time.Minute)
		if requeue == 0 || probe < requeue {
			requeue = probe
		}
	}
	if _, gpuWindow := effectiveGPUIdleThreshold(task.Spec.FaultTolerance.StallDetection); gpuWindow > 0 && r.GPUUtilizationReader != nil {
		probe := min(max(gpuWindow/3, 15*time.Second), 5*time.Minute)
		if requeue == 0 || probe < requeue {
			requeue = probe
		}
	}
	if requeue == 0 {
		return ctrl.Result{}
	}
	return ctrl.Result{RequeueAfter: requeue}
}

type deferredEvent struct {
	eventType string
	reason    string
	message   string
}

type queueWaitObs struct {
	queue   string
	seconds float64
}

type startupObs struct {
	instanceType string
	seconds      float64
}

type roundMetricDelta struct {
	roundTerminations map[string]int
	taskTerminal      map[terminalKey]int
	deletions         []render.Round
	events            []deferredEvent
	queueWaits        []queueWaitObs
	startups          []startupObs
}

func (d *roundMetricDelta) deferDelete(round render.Round) {
	d.deletions = append(d.deletions, round)
}

func (d *roundMetricDelta) deferEvent(eventType, reason, message string) {
	d.events = append(d.events, deferredEvent{eventType: eventType, reason: reason, message: message})
}

func (d *roundMetricDelta) observeQueueWait(queue string, seconds float64) {
	d.queueWaits = append(d.queueWaits, queueWaitObs{queue: queue, seconds: seconds})
}

func (d *roundMetricDelta) observeStartup(instanceType string, seconds float64) {
	d.startups = append(d.startups, startupObs{instanceType: instanceType, seconds: seconds})
}

func (r *TrainTaskReconciler) runDeferredDeletes(ctx context.Context, task *trainjobv1alpha1.TrainTask, delta *roundMetricDelta) {
	for _, round := range delta.deletions {
		r.deleteRound(ctx, task, round)
	}
	delta.deletions = nil
}

type terminalKey struct {
	phase  string
	reason string
}

func (d *roundMetricDelta) roundTermination(reason string) {
	if d.roundTerminations == nil {
		d.roundTerminations = map[string]int{}
	}
	d.roundTerminations[reason]++
}

func (d *roundMetricDelta) terminalTransition(phase trainjobv1alpha1.TrainTaskPhase, reason string) {
	if d.taskTerminal == nil {
		d.taskTerminal = map[terminalKey]int{}
	}
	d.taskTerminal[terminalKey{phase: string(phase), reason: reason}]++
}

func (d *roundMetricDelta) apply(r *TrainTaskReconciler, task *trainjobv1alpha1.TrainTask) {
	for reason, n := range d.roundTerminations {
		metrics.RoundTerminationsTotal.WithLabelValues(reason).Add(float64(n))
	}
	for key, n := range d.taskTerminal {
		metrics.TaskTerminalTotal.WithLabelValues(key.phase, key.reason).Add(float64(n))
	}
	for _, obs := range d.queueWaits {
		metrics.QueueWaitSeconds.WithLabelValues(obs.queue).Observe(obs.seconds)
	}
	for _, obs := range d.startups {
		metrics.StartupSeconds.WithLabelValues(obs.instanceType).Observe(obs.seconds)
	}
	for _, ev := range d.events {
		r.event(task, ev.eventType, ev.reason, ev.message)
	}
	clear(d.roundTerminations)
	clear(d.taskTerminal)
	d.events = nil
	d.queueWaits = nil
	d.startups = nil
}

// finishRound closes the segment, computes budgets (including elastic scale-down on
// infra failures), and schedules round deletion and events after status persistence.
func (r *TrainTaskReconciler) finishRound(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	round render.Round, now time.Time, reason string, preemptNote string,
	delta *roundMetricDelta) ctrl.Result {

	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)
	task.Status.DebugHoldUntil = nil
	meta.RemoveStatusCondition(&task.Status.Conditions, ConditionDebugHolding)

	if reason == trainjobv1alpha1.ReasonSucceeded {
		task.Status.Phase = trainjobv1alpha1.PhaseSucceeded
		task.Status.Reason = reason
		task.Status.Message = "成功：任务正常退出"
		task.Status.CompletionTime = timePtr(now)
		delta.terminalTransition(trainjobv1alpha1.PhaseSucceeded, reason)
		delta.deferEvent(corev1.EventTypeNormal, "Succeeded", "all target workers exited successfully")
		return r.maybeCleanupTTL(ctx, task, now)
	}

	switch reason {
	case trainjobv1alpha1.ReasonPreempted:
		task.Status.PreemptionCount++
	case trainjobv1alpha1.ReasonNodeFailure, trainjobv1alpha1.ReasonPreflightFailed:
		task.Status.NodeFailureCount++
	default:
		task.Status.RestartCount++
	}
	task.Status.Message = fmt.Sprintf("恢复中：第 %d 轮结束（%s）", round.Round, reason)

	maxRestarts := task.Spec.EffectiveMaxRestarts()
	maxPreemptions := task.Spec.EffectiveMaxPreemptions()
	maxNodeFailures := task.Spec.EffectiveMaxNodeFailures()
	task.Status.MaxRestarts = maxRestarts
	task.Status.MaxPreemptions = maxPreemptions
	task.Status.MaxNodeFailures = maxNodeFailures

	var terminalReason string
	res := ctrl.Result{}
	switch {
	case task.Status.PreemptionCount > maxPreemptions:
		terminalReason = trainjobv1alpha1.ReasonPreemptionsExhausted
		r.terminal(task, now, trainjobv1alpha1.PhaseInterrupted, terminalReason, "已中断：抢占重排次数已达上限", delta)
	case task.Status.NodeFailureCount > maxNodeFailures:
		terminalReason = trainjobv1alpha1.ReasonNodeFailuresExhausted
		r.terminal(task, now, trainjobv1alpha1.PhaseInterrupted, terminalReason, "已中断：节点故障恢复次数已达上限", delta)
	case task.Status.RestartCount > maxRestarts:
		terminalReason = trainjobv1alpha1.ReasonRestartsExhausted
		r.terminal(task, now, trainjobv1alpha1.PhaseFailed, terminalReason, "失败：自动重启次数已达上限", delta)
	default:
		// Elastic shrink-on-infra-failure: step down workers toward minWorkers so training
		// resumes immediately on remaining healthy capacity without stalling in queue.
		if el := task.Spec.Elastic; el != nil &&
			(reason == trainjobv1alpha1.ReasonNodeFailure || reason == trainjobv1alpha1.ReasonPreflightFailed || reason == trainjobv1alpha1.ReasonPreempted) &&
			task.Status.CurrentWorkers > el.MinWorkers {
			prev := task.Status.CurrentWorkers
			task.Status.CurrentWorkers = max(prev-1, el.MinWorkers)
			delta.deferEvent(corev1.EventTypeNormal, "ElasticScaleDown",
				fmt.Sprintf("scaled elastic workers from %d to %d after %s", prev, task.Status.CurrentWorkers, reason))
		}
		backoff := time.Duration(min(10*int(task.Status.RestartCount)+5, 60)) * time.Second
		task.Status.Phase = trainjobv1alpha1.PhaseRecovering
		task.Status.Reason = reason
		task.Status.Round = round.Round + 1
		task.Status.QueuedSince = nil
		task.Status.NextRoundAfter = timePtr(now.Add(backoff))
		task.Status.StartingStep = ""
		task.Status.StartingSince = nil
		res = ctrl.Result{RequeueAfter: backoff}
	}

	task.Status.StartedRound = 0
	delta.deferDelete(round)
	if preemptNote != "" {
		delta.deferEvent(corev1.EventTypeWarning, "Preempted", preemptNote)
	}
	delta.deferEvent(corev1.EventTypeWarning, "RoundFailed", fmt.Sprintf("round %d ended: %s", round.Round, reason))
	if terminalReason != "" {
		delta.deferEvent(corev1.EventTypeWarning, terminalReason, task.Status.Message)
	}
	return res
}

func (r *TrainTaskReconciler) terminal(task *trainjobv1alpha1.TrainTask,
	now time.Time, phase trainjobv1alpha1.TrainTaskPhase, reason, message string, delta *roundMetricDelta) {
	task.Status.Phase = phase
	task.Status.Reason = reason
	task.Status.Message = message
	task.Status.CompletionTime = timePtr(now)
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
	delta.terminalTransition(phase, reason)
}

func (r *TrainTaskReconciler) endRun(task *trainjobv1alpha1.TrainTask,
	now time.Time, reason string, delta *roundMetricDelta) {
	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)
	round := render.Round{RunID: task.Spec.RunID, Round: max(task.Status.Round, 1)}
	task.Status.StartedRound = 0
	delta.deferDelete(round)
	phase := trainjobv1alpha1.PhaseFailed
	if reason == trainjobv1alpha1.ReasonUserStopped {
		phase = trainjobv1alpha1.PhaseStopped
	}
	task.Status.Phase = phase
	task.Status.Reason = reason
	task.Status.Message = "失败：已达最长运行时长，任务终止"
	task.Status.CompletionTime = timePtr(now)
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
	meta.RemoveStatusCondition(&task.Status.Conditions, ConditionDebugHolding)
	delta.terminalTransition(phase, reason)
	delta.deferEvent(corev1.EventTypeWarning, reason, task.Status.Message)
}

func (r *TrainTaskReconciler) stopRound(task *trainjobv1alpha1.TrainTask,
	now time.Time, reason string, delta *roundMetricDelta) {
	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)
	round := render.Round{RunID: task.Spec.RunID, Round: max(task.Status.Round, 1)}
	task.Status.StartedRound = 0
	delta.deferDelete(round)
	task.Status.Workers = nil
	task.Status.StartingStep = ""
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
}

func (r *TrainTaskReconciler) maybeCleanupTTL(ctx context.Context, task *trainjobv1alpha1.TrainTask, now time.Time) ctrl.Result {
	if task.Status.StartedRound == 0 || task.Status.CompletionTime == nil {
		return ctrl.Result{}
	}
	var ttl *int32
	if task.Spec.TTLSecondsAfterFinished != nil {
		ttl = task.Spec.TTLSecondsAfterFinished
	} else if r.DefaultTTLSecondsAfterFinished != nil {
		ttl = r.DefaultTTLSecondsAfterFinished
	}
	if ttl == nil {
		return ctrl.Result{}
	}
	expireAt := task.Status.CompletionTime.Add(time.Duration(*ttl) * time.Second)
	if remaining := expireAt.Sub(now); remaining > 0 {
		return ctrl.Result{RequeueAfter: remaining}
	}
	round := render.Round{RunID: task.Status.RunID, Round: task.Status.StartedRound}
	r.deleteRound(ctx, task, round)
	r.event(task, corev1.EventTypeNormal, "TTLCleanup", fmt.Sprintf("cleaned up round %d resources after TTL", round.Round))
	return ctrl.Result{}
}

func (r *TrainTaskReconciler) beginRun(ctx context.Context, task *trainjobv1alpha1.TrainTask, delta *roundMetricDelta) error {
	oldRun := task.Status.RunID

	listOpts := []client.ListOption{client.InNamespace(task.Namespace)}
	if r.UseFieldIndex {
		listOpts = append(listOpts, client.MatchingFields{TaskLabelIndexField: task.Name})
	} else {
		listOpts = append(listOpts, client.MatchingLabels{taskLabel: task.Name})
	}

	var tjs trainerv1alpha1.TrainJobList
	if err := r.List(ctx, &tjs, listOpts...); err != nil {
		return err
	}
	for i := range tjs.Items {
		if ref := metav1.GetControllerOf(&tjs.Items[i]); ref == nil || ref.UID != task.UID {
			continue
		}
		if err := r.Delete(ctx, &tjs.Items[i]); client.IgnoreNotFound(err) != nil {
			return err
		}
	}

	var rts trainerv1alpha1.TrainingRuntimeList
	if err := r.List(ctx, &rts, listOpts...); err != nil {
		return err
	}
	for i := range rts.Items {
		if ref := metav1.GetControllerOf(&rts.Items[i]); ref == nil || ref.UID != task.UID {
			continue
		}
		if err := r.Delete(ctx, &rts.Items[i]); client.IgnoreNotFound(err) != nil {
			return err
		}
	}

	task.Status.RunID = task.Spec.RunID
	task.Status.Round = 1
	task.Status.StartedRound = 0
	task.Status.CurrentWorkers = task.Spec.DesiredTotalWorkers()
	task.Status.RestartCount = 0
	task.Status.PreemptionCount = 0
	task.Status.NodeFailureCount = 0
	task.Status.LastFailureSummary = ""
	task.Status.ExcludedNodes = nil
	task.Status.ObservedResumeToken = strings.TrimSpace(task.Spec.ResumeToken)
	task.Status.MeteredSeconds = 0
	task.Status.MeteredGPUSeconds = 0
	task.Status.ArchivedMeteredSeconds = 0
	task.Status.ArchivedMeteredGPUSeconds = 0
	task.Status.Segments = nil
	task.Status.Workers = nil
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
	task.Status.Phase = trainjobv1alpha1.PhaseQueued
	task.Status.Message = "排队中"
	r.setCondition(task, ConditionStopped, metav1.ConditionFalse, "RunStarted", "run started")
	meta.RemoveStatusCondition(&task.Status.Conditions, ConditionDebugHolding)
	meta.RemoveStatusCondition(&task.Status.Conditions, ConditionGPUUtilizationLow)
	if oldRun != 0 {
		delta.deferEvent(corev1.EventTypeNormal, "RunStarted", fmt.Sprintf("run %d started", task.Spec.RunID))
	}
	return nil
}

func (r *TrainTaskReconciler) deleteRound(ctx context.Context, task *trainjobv1alpha1.TrainTask, round render.Round) {
	task.Status.StartedRound = 0
	name := render.Names(task.Name, round)
	_ = r.Delete(ctx, &trainerv1alpha1.TrainJob{Name: name, Namespace: task.Namespace})
	_ = r.Delete(ctx, &trainerv1alpha1.TrainingRuntime{Name: name, Namespace: task.Namespace})
}

func (r *TrainTaskReconciler) roundPods(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob, round render.Round) ([]corev1.Pod, error) {
	var currentJobSet types.UID
	var js jobsetv1alpha2.JobSet
	switch err := r.Get(ctx, types.NamespacedName{
		Namespace: task.Namespace, Name: render.Names(task.Name, round),
	}, &js); {
	case err == nil:
		if owner := metav1.GetControllerOf(&js); owner != nil && owner.UID == tj.UID {
			currentJobSet = js.UID
		}
	case !apierrors.IsNotFound(err):
		return nil, err
	}

	roundStr := strconv.Itoa(int(round.Round))
	var pods corev1.PodList
	listOpts := []client.ListOption{client.InNamespace(task.Namespace)}
	if r.UseFieldIndex {
		listOpts = append(listOpts, client.MatchingFields{PodTaskRoundIndexField: task.Name + "/" + roundStr})
	} else {
		listOpts = append(listOpts, client.MatchingLabels{
			taskLabel:  task.Name,
			roundLabel: roundStr,
		})
	}
	if err := r.List(ctx, &pods, listOpts...); err != nil {
		return nil, err
	}
	wantRun := strconv.Itoa(int(round.RunID))
	out := make([]corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		p := &pods.Items[i]
		if v, ok := p.Labels[render.RunIDLabel]; ok && v != wantRun {
			continue
		}
		if currentJobSet != "" {
			if v, ok := p.Labels[jobsetv1alpha2.JobSetUIDKey]; ok && v != string(currentJobSet) {
				continue
			}
		}
		if p.Labels[render.TrainerNodeLabel] == "trainer" || p.Labels[render.RoleLabel] != "" {
			out = append(out, *p)
		}
	}
	slices.SortFunc(out, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func allRunning(pods []corev1.Pod, want int) bool {
	if len(pods) < want {
		return false
	}
	for i := range pods {
		if pods[i].Status.Phase != corev1.PodRunning || !podReady(&pods[i]) {
			return false
		}
	}
	return true
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return p.Status.Phase == corev1.PodRunning
}

func (r *TrainTaskReconciler) updateStartingStep(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod) {
	step := trainjobv1alpha1.StepAllocatingResources
	for i := range pods {
		p := &pods[i]
		switch p.Status.Phase {
		case corev1.PodPending:
			for _, ics := range p.Status.InitContainerStatuses {
				if ics.Name == render.PreflightContainerName && (ics.State.Running != nil || ics.State.Waiting != nil) {
					step = laterStep(step, trainjobv1alpha1.StepPreflightCheck)
				}
			}
			for _, cs := range p.Status.ContainerStatuses {
				if cs.State.Waiting == nil {
					continue
				}
				reason := cs.State.Waiting.Reason
				switch {
				case reason == "ContainerCreating":
					step = laterStep(step, trainjobv1alpha1.StepMountingStorage)
				case reason == "CreateContainerConfigError" || reason == "CreateContainerError":
					step = laterStep(step, trainjobv1alpha1.StepMountingStorage)
				case strings.Contains(reason, "ImagePull") || reason == "ErrImagePull":
					step = laterStep(step, trainjobv1alpha1.StepPullingImage)
				default:
					step = laterStep(step, trainjobv1alpha1.StepStartingContainers)
				}
			}
			for _, cond := range p.Status.Conditions {
				if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse &&
					cond.Reason == corev1.PodReasonUnschedulable {
					step = trainjobv1alpha1.StepAllocatingResources
				}
			}
		case corev1.PodRunning:
			step = laterStep(step, trainjobv1alpha1.StepStartingContainers)
		}
	}
	task.Status.StartingStep = step
	task.Status.Message = fmt.Sprintf("启动中：%s", step)
}

var startingStepOrder = map[string]int{
	trainjobv1alpha1.StepAllocatingResources: 0,
	trainjobv1alpha1.StepMountingStorage:     1,
	trainjobv1alpha1.StepPullingImage:        2,
	trainjobv1alpha1.StepPreflightCheck:      3,
	trainjobv1alpha1.StepStartingContainers:  4,
}

func laterStep(cur, next string) string {
	if startingStepOrder[next] > startingStepOrder[cur] {
		return next
	}
	return cur
}

func (r *TrainTaskReconciler) detectStartupFailure(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	round render.Round, pods []corev1.Pod, now time.Time, delta *roundMetricDelta) string {
	// Detect preflight initContainer failures first: attribute to infrastructure (NodeFailure)
	// and exclude the faulty node without burning user maxRestarts budget.
	for i := range pods {
		p := &pods[i]
		for _, ics := range p.Status.InitContainerStatuses {
			if ics.Name != render.PreflightContainerName {
				continue
			}
			if term := ics.State.Terminated; term != nil && term.ExitCode != 0 {
				msg := strings.TrimSpace(term.Message)
				if msg == "" {
					msg = fmt.Sprintf("preflight check exited with code %d on pod %s", term.ExitCode, p.Name)
				}
				redacted := naming.RedactSecrets(truncateSummary(msg))
				task.Status.LastFailureSummary = redacted
				task.Status.Message = "预检失败：" + redacted
				if p.Spec.NodeName != "" {
					r.excludeNode(task, p.Spec.NodeName, delta)
					r.fileSuspectedNodeReport(ctx, task, round, p.Spec.NodeName,
						"trainjob", "PreflightCheckFailed", redacted)
				}
				return trainjobv1alpha1.ReasonPreflightFailed
			}
		}
	}

	for i := range pods {
		for _, cs := range pods[i].Status.ContainerStatuses {
			if cs.State.Waiting == nil {
				continue
			}
			switch cs.State.Waiting.Reason {
			case "ImagePullBackOff", "ErrImagePull", "InvalidImageName":
				task.Status.Message = "启动失败：" + cs.State.Waiting.Message
				return trainjobv1alpha1.ReasonStartupCheckFailed
			case "CreateContainerConfigError":
				task.Status.Message = "启动失败：" + cs.State.Waiting.Message
				return trainjobv1alpha1.ReasonStartupCheckFailed
			}
		}
	}

	timedOut := task.Status.StartingSince != nil && now.Sub(task.Status.StartingSince.Time) > startupTimeout
	if !timedOut {
		for i := range pods {
			if started := pods[i].Status.StartTime; started != nil && now.Sub(started.Time) > startupTimeout {
				timedOut = true
				break
			}
		}
	}
	if timedOut {
		for i := range pods {
			if pods[i].Spec.NodeName != "" && !podReady(&pods[i]) {
				r.excludeNode(task, pods[i].Spec.NodeName, delta)
				r.fileSuspectedNodeReport(ctx, task, round, pods[i].Spec.NodeName,
					"trainjob", "StartupTimeout", "worker pod failed to become Ready within startup timeout")
			}
		}
		return trainjobv1alpha1.ReasonStartupCheckFailed
	}
	return ""
}

func (r *TrainTaskReconciler) enrichTerminalFailure(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	round render.Round, pods []corev1.Pod, now time.Time, reason string, delta *roundMetricDelta) string {
	if reason != trainjobv1alpha1.ReasonExitCode {
		return reason
	}
	summary, firstNode := extractFirstFailure(pods)
	if summary != "" {
		task.Status.LastFailureSummary = naming.RedactSecrets(summary)
	}
	if r.excludeUnhealthyPodNodes(ctx, task, pods, now, delta) {
		return trainjobv1alpha1.ReasonNodeFailure
	}
	if firstNode != "" && isSuspectedHardwareOrCommFault(summary) {
		r.excludeNode(task, firstNode, delta)
		r.fileSuspectedNodeReport(ctx, task, round, firstNode, "trainjob", "SuspectedHardwareOrCommFault", summary)
	}
	return reason
}

func (r *TrainTaskReconciler) excludeUnhealthyPodNodes(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod, now time.Time, delta *roundMetricDelta) bool {
	foundUnhealthy := false
	seen := make(map[string]struct{}, len(pods))
	for i := range pods {
		nodeName := pods[i].Spec.NodeName
		if nodeName == "" {
			continue
		}
		if _, done := seen[nodeName]; done {
			continue
		}
		seen[nodeName] = struct{}{}
		var node corev1.Node
		if err := r.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				r.excludeNode(task, nodeName, delta)
				foundUnhealthy = true
			}
			continue
		}
		if r.isNodeUnhealthy(&node, now) {
			r.excludeNode(task, nodeName, delta)
			foundUnhealthy = true
		}
	}
	return foundUnhealthy
}

func (r *TrainTaskReconciler) detectWorkerFailure(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	round render.Round, pods []corev1.Pod, now time.Time, delta *roundMetricDelta) string {

	var hasExitFailure bool
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodFailed {
			if p.Status.Reason == "Evicted" {
				return trainjobv1alpha1.ReasonPreempted
			}
			if p.Status.Reason == "NodeAffinity" || p.Status.Reason == "Shutdown" || p.Status.Reason == "NodeShutdown" {
				if p.Spec.NodeName != "" {
					r.excludeNode(task, p.Spec.NodeName, delta)
				}
				return trainjobv1alpha1.ReasonNodeFailure
			}
			hasExitFailure = true
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
				hasExitFailure = true
			}
		}
	}

	var summary, firstNode string
	if hasExitFailure {
		summary, firstNode = extractFirstFailure(pods)
		if summary != "" {
			task.Status.LastFailureSummary = naming.RedactSecrets(summary)
		}
	}

	if r.excludeUnhealthyPodNodes(ctx, task, pods, now, delta) {
		return trainjobv1alpha1.ReasonNodeFailure
	}
	if hasExitFailure {
		if firstNode != "" && isSuspectedHardwareOrCommFault(summary) {
			r.excludeNode(task, firstNode, delta)
			r.fileSuspectedNodeReport(ctx, task, round, firstNode, "trainjob", "SuspectedHardwareOrCommFault", summary)
		}
		return trainjobv1alpha1.ReasonExitCode
	}

	for i := range pods {
		if pods[i].DeletionTimestamp != nil {
			return trainjobv1alpha1.ReasonPreempted
		}
	}
	return ""
}

func (r *TrainTaskReconciler) excludeNode(task *trainjobv1alpha1.TrainTask, node string, delta *roundMetricDelta) {
	if slices.Contains(task.Status.ExcludedNodes, node) {
		return
	}
	if len(task.Status.ExcludedNodes) >= maxExcludedNodes {
		// Evict the oldest auto-excluded node that is not pinned in spec.excludedNodes.
		evicted := false
		for i, existing := range task.Status.ExcludedNodes {
			if !slices.Contains(task.Spec.ExcludedNodes, existing) {
				task.Status.ExcludedNodes = slices.Delete(task.Status.ExcludedNodes, i, i+1)
				evicted = true
				break
			}
		}
		if !evicted && !slices.Contains(task.Spec.ExcludedNodes, node) {
			return
		}
	}
	task.Status.ExcludedNodes = append(task.Status.ExcludedNodes, node)
	delta.deferEvent(corev1.EventTypeWarning, "NodeExcluded",
		fmt.Sprintf("node %s excluded for the rest of run %d", node, task.Spec.RunID))
}

func nodeUnhealthy(n *corev1.Node, now time.Time) bool {
	for _, c := range n.Status.Conditions {
		if c.Type != corev1.NodeReady {
			continue
		}
		switch c.Status {
		case corev1.ConditionTrue:
			return false
		case corev1.ConditionFalse:
			return true
		case corev1.ConditionUnknown:
			if c.LastTransitionTime.IsZero() {
				return true
			}
			return now.Sub(c.LastTransitionTime.Time) > nodeUnknownGrace
		}
	}
	return true
}

func (r *TrainTaskReconciler) refreshWorkers(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod) {
	workers := make([]trainjobv1alpha1.WorkerPod, 0, len(pods))
	for i := range pods {
		p := &pods[i]
		idx, _ := strconv.Atoi(p.Annotations["batch.kubernetes.io/job-completion-index"])
		workers = append(workers, trainjobv1alpha1.WorkerPod{
			Name:        p.Name,
			Role:        p.Labels[render.RoleLabel],
			WorkerIndex: int32(idx),
			Node:        p.Spec.NodeName,
			Phase:       string(p.Status.Phase),
			Ready:       podReady(p),
		})
	}
	task.Status.Workers = workers
}

func suspended(tj *trainerv1alpha1.TrainJob) bool {
	return tj.Spec.Suspend != nil && *tj.Spec.Suspend
}

func (r *TrainTaskReconciler) concludeRound(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	round render.Round, now time.Time, reason string, delta *roundMetricDelta) ctrl.Result {
	if reason == trainjobv1alpha1.ReasonMaxRuntimeExceeded {
		r.endRun(task, now, reason, delta)
		return r.maybeCleanupTTL(ctx, task, now)
	}
	return r.finishRound(ctx, task, round, now, reason, "", delta)
}

func trainJobOutcome(tj *trainerv1alpha1.TrainJob) (bool, string) {
	for _, c := range tj.Status.Conditions {
		if c.Status != metav1.ConditionTrue {
			continue
		}
		switch c.Type {
		case trainerv1alpha1.TrainJobComplete:
			return true, trainjobv1alpha1.ReasonSucceeded
		case trainerv1alpha1.TrainJobFailed:
			if c.Reason == trainerv1alpha1.TrainJobDeadlineExceededReason {
				return true, trainjobv1alpha1.ReasonMaxRuntimeExceeded
			}
			return true, trainjobv1alpha1.ReasonExitCode
		}
	}
	return false, ""
}

func (r *TrainTaskReconciler) resumeStopped(task *trainjobv1alpha1.TrainTask) {
	r.resetForContinue(task, "Resumed", "resumed via spec")
}

func (r *TrainTaskReconciler) resetForContinue(task *trainjobv1alpha1.TrainTask, condReason, condMsg string) {
	task.Status.RestartCount = 0
	task.Status.PreemptionCount = 0
	task.Status.NodeFailureCount = 0
	task.Status.LastFailureSummary = ""
	task.Status.ExcludedNodes = slices.Clone(task.Spec.ExcludedNodes)
	task.Status.CurrentWorkers = task.Spec.DesiredTotalWorkers()
	task.Status.Round = max(task.Status.Round, 0) + 1
	task.Status.StartedRound = 0
	task.Status.Workers = nil
	task.Status.Phase = trainjobv1alpha1.PhaseQueued
	task.Status.Reason = ""
	task.Status.StartingStep = ""
	task.Status.Message = "排队中"
	task.Status.CompletionTime = nil
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
	r.setCondition(task, ConditionStopped, metav1.ConditionFalse, condReason, condMsg)
	meta.RemoveStatusCondition(&task.Status.Conditions, ConditionDebugHolding)
	meta.RemoveStatusCondition(&task.Status.Conditions, ConditionGPUUtilizationLow)
}

func (r *TrainTaskReconciler) setCondition(task *trainjobv1alpha1.TrainTask, condType string,
	status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&task.Status.Conditions, metav1.Condition{
		Type:               condType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: task.Generation,
		LastTransitionTime: metav1.NewTime(r.now()),
	})
}

func (r *TrainTaskReconciler) event(task *trainjobv1alpha1.TrainTask, eventType, reason, message string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(task, nil, eventType, reason, reason, "%s", message)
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

// SetupWithManager sets up the controller with the Manager.
func (r *TrainTaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("trainjob")
	}
	if err := RegisterTrainTaskFieldIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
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

	if !r.DisableWorkspaceIntegration {
		if _, err := mgr.GetRESTMapper().RESTMapping(render.InstanceTypeGVK.GroupKind()); err == nil {
			flavor := &unstructured.Unstructured{}
			flavor.SetGroupVersionKind(render.InstanceTypeGVK)
			b = b.Watches(flavor, handler.EnqueueRequestsFromMapFunc(r.tasksForInstanceType),
				builder.WithPredicates(predicate.GenerationChangedPredicate{}))
		}
	}
	if !r.DisableModelHubIntegration {
		if _, err := mgr.GetRESTMapper().RESTMapping(ModelCacheGVK.GroupKind()); err == nil {
			cache := &unstructured.Unstructured{}
			cache.SetGroupVersionKind(ModelCacheGVK)
			b = b.Watches(cache, handler.EnqueueRequestsFromMapFunc(r.tasksForModelCache),
				builder.WithPredicates(modelCacheEventPredicate()))
		}
	}
	return b.Named("traintask").Complete(r)
}

func (r *TrainTaskReconciler) ownsShard(namespace, name string) bool {
	if r.ShardCount <= 1 {
		return true
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(namespace))
	_, _ = h.Write([]byte{'/'})
	_, _ = h.Write([]byte(name))
	return int(h.Sum32()%uint32(r.ShardCount)) == r.ShardID
}

func (r *TrainTaskReconciler) mapJobSetToTask(ctx context.Context, obj client.Object) []reconcile.Request {
	ns := obj.GetNamespace()
	name := obj.GetName()
	var tj trainerv1alpha1.TrainJob
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &tj); err != nil {
		return nil
	}
	if taskName, ok := tj.Labels[taskLabel]; ok {
		return []reconcile.Request{{Namespace: ns, Name: taskName}}
	}
	return nil
}

func (r *TrainTaskReconciler) mapPodToTask(_ context.Context, obj client.Object) []reconcile.Request {
	labels := obj.GetLabels()
	if taskName, ok := labels[taskLabel]; ok && taskName != "" {
		return []reconcile.Request{{Namespace: obj.GetNamespace(), Name: taskName}}
	}
	return nil
}
