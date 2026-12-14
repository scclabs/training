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
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/naming"
)

const (
	stallActionWarn = "Warn"
	stallActionFail = "Fail"
)

func (r *TrainTaskReconciler) reconcile(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	now time.Time,
	delta *roundMetricDelta,
) (ctrl.Result, error) {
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

	if handled, res := r.syncSpecExcludedNodes(ctx, task, round, now, delta); handled {
		return res, nil
	}

	if task.Status.Phase.IsTerminal() {
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	if !r.validateDefenseInDepth(task) {
		return ctrl.Result{}, nil
	}

	effective, flavor, roleFlavors, err := r.resolveFlavor(ctx, task)
	if err != nil {
		r.markFlavorFailed(task, err)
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
	task.Status.ResolvedTotalGPUs = render.TotalGPUsForRound(effective, round)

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
		if free, freeErr := r.roundNameAvailable(ctx, task, round); freeErr != nil {
			return ctrl.Result{}, freeErr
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
		if delErr := r.Delete(ctx, &tj); delErr != nil && !apierrors.IsNotFound(delErr) {
			return ctrl.Result{}, fmt.Errorf("delete foreign train job: %w", delErr)
		}
		delta.deferEvent(corev1.EventTypeNormal, "ForeignTrainJobDeleted",
			fmt.Sprintf("deleted leftover TrainJob %s owned by another TrainTask", tj.Name))
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	return r.observeRound(ctx, task, effective, &tj, round, now, delta)
}

func (r *TrainTaskReconciler) roundNameAvailable(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	round render.Round,
) (bool, error) {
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

	jobs, err := r.listJobSetJobs(ctx, task.Namespace, name)
	if err != nil {
		return false, err
	}
	return len(jobs) == 0, nil
}

func (r *TrainTaskReconciler) startOrQueue(
	ctx context.Context,
	task, effective *trainjobv1alpha1.TrainTask,
	round render.Round,
	now time.Time,
	delta *roundMetricDelta,
) (ctrl.Result, error) {
	if task.Status.QueuedSince == nil {
		task.Status.QueuedSince = timePtr(now)
	}
	if r.queueExpired(task, now, delta) {
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	tj, err := r.startRound(ctx, task, effective, round, delta)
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
		return ctrl.Result{RequeueAfter: startupTimeout}, nil
	}

	task.Status.Phase = trainjobv1alpha1.PhaseQueued
	task.Status.Message = "排队中：等待 Kueue 准入"
	r.setCondition(task, ConditionQueued, metav1.ConditionFalse, ConditionReasonNotAdmitted, "waiting for Kueue admission")
	delta.deferEvent(corev1.EventTypeNormal, "Queued", "TrainJob created suspended, waiting for Kueue admission")
	return queueRequeueResult(task, now), nil
}

func (r *TrainTaskReconciler) startRound(
	ctx context.Context,
	task, effective *trainjobv1alpha1.TrainTask,
	round render.Round,
	delta *roundMetricDelta,
) (*trainerv1alpha1.TrainJob, error) {
	opts := r.renderOptions()
	if err := r.ensureTaskNetworkPolicy(ctx, task, opts); err != nil {
		return nil, err
	}
	if err := r.ensureTaskServices(ctx, task, effective, round); err != nil {
		return nil, err
	}

	rt := render.TrainingRuntime(effective, round, opts)
	if r.EnableTaskNetworkPolicy && runtimeUsesHostNetwork(rt) {
		delta.deferEvent(corev1.EventTypeWarning, "NetworkPolicyHostNetworkBypass",
			"worker pods use hostNetwork for RDMA; Kubernetes NetworkPolicy is not enforced on hostNetwork pods")
	}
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

func runtimeUsesHostNetwork(rt *trainerv1alpha1.TrainingRuntime) bool {
	for i := range rt.Spec.Template.Spec.ReplicatedJobs {
		if rt.Spec.Template.Spec.ReplicatedJobs[i].Template.Spec.Template.Spec.HostNetwork {
			return true
		}
	}
	return false
}

func (r *TrainTaskReconciler) observeRound(
	ctx context.Context,
	task, effective *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob,
	round render.Round,
	now time.Time,
	delta *roundMetricDelta,
) (ctrl.Result, error) {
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

func (r *TrainTaskReconciler) observeQueuedRound(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob,
	now time.Time,
	delta *roundMetricDelta,
) (ctrl.Result, bool) {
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
		return queueRequeueResult(task, now), true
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

func queueRequeueResult(task *trainjobv1alpha1.TrainTask, now time.Time) ctrl.Result {
	timeout := time.Duration(task.Spec.FaultTolerance.QueueTimeoutSeconds) * time.Second
	if timeout <= 0 || task.Status.QueuedSince == nil {
		return ctrl.Result{}
	}
	rem := task.Status.QueuedSince.Add(timeout).Sub(now)
	if rem <= 0 {
		return ctrl.Result{RequeueAfter: time.Second}
	}
	return ctrl.Result{RequeueAfter: rem}
}

func (r *TrainTaskReconciler) observeStartingRound(
	ctx context.Context,
	task, effective *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob,
	round render.Round,
	pods []corev1.Pod,
	wantWorkers int,
	now time.Time,
	delta *roundMetricDelta,
) ctrl.Result {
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
	if holdPod, wait := detectDebugHoldPod(task, pods, now); holdPod != nil {
		r.openSegmentFromPods(task, effective, round, pods, now)
		return r.enterDebugHolding(task, holdPod, now, delta)
	} else if wait > 0 {
		return ctrl.Result{RequeueAfter: wait}
	}
	if done, reason := trainJobOutcome(tj); done {
		reason = r.enrichTerminalFailure(ctx, task, round, pods, now, reason, delta)
		r.openSegmentFromPods(task, effective, round, pods, now)
		return r.concludeRound(ctx, task, round, now, reason, delta)
	}
	r.updateStartingStep(task, pods)
	if stepFailed := r.detectStartupFailure(ctx, task, round, pods, now, delta); stepFailed != "" {
		return r.finishRound(ctx, task, round, now, stepFailed, "", delta)
	}
	return startingRequeueResult(task, pods, now)
}

func startingRequeueResult(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod, now time.Time) ctrl.Result {
	earliest := now
	hasRef := false
	if task.Status.StartingSince != nil {
		earliest = task.Status.StartingSince.Time
		hasRef = true
	}
	for i := range pods {
		if st := pods[i].Status.StartTime; st != nil && (!hasRef || st.Time.Before(earliest)) {
			earliest = st.Time
			hasRef = true
		}
	}
	if !hasRef {
		return ctrl.Result{RequeueAfter: startupTimeout}
	}
	rem := earliest.Add(startupTimeout).Sub(now)
	if rem <= 0 {
		return ctrl.Result{RequeueAfter: time.Second}
	}
	return ctrl.Result{RequeueAfter: rem}
}

func (r *TrainTaskReconciler) observeDebugHoldingRound(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) ctrl.Result {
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
	return ctrl.Result{}
}

func (r *TrainTaskReconciler) observeRunningRound(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) ctrl.Result {
	if done, reason := trainJobOutcome(tj); done {
		reason = r.enrichTerminalFailure(ctx, task, round, pods, now, reason, delta)
		return r.concludeRound(ctx, task, round, now, reason, delta)
	}
	if holdPod, _ := detectDebugHoldPod(task, pods, now); holdPod != nil {
		return r.enterDebugHolding(task, holdPod, now, delta)
	}
	if failed := r.detectWorkerFailure(ctx, task, round, pods, now, delta); failed != "" {
		return r.finishRound(ctx, task, round, now, failed, "", delta)
	}
	outcome := r.evaluateStall(ctx, task, pods, now)
	if outcome.gpuRecovered {
		if cond := meta.FindStatusCondition(task.Status.Conditions, ConditionGPUUtilizationLow); cond != nil &&
			cond.Status == metav1.ConditionTrue {
			r.setCondition(task, ConditionGPUUtilizationLow, metav1.ConditionFalse, "GPUUtilizationRecovered",
				"GPU utilization recovered above configured threshold")
		}
	}
	if outcome.detected {
		redacted := naming.RedactSecrets(outcome.summary)
		cfg := task.Spec.FaultTolerance.StallDetection
		if cfg != nil && cfg.Action == stallActionWarn {
			prev := meta.FindStatusCondition(task.Status.Conditions, ConditionGPUUtilizationLow)
			r.setCondition(task, ConditionGPUUtilizationLow, metav1.ConditionTrue, outcome.reason, redacted)
			if prev == nil || prev.Status != metav1.ConditionTrue || prev.Reason != outcome.reason {
				delta.deferEvent(corev1.EventTypeWarning, outcome.reason, redacted)
			}
			return r.runningRequeueResult(task, now)
		}
		task.Status.LastFailureSummary = redacted
		if cfg != nil && cfg.Action == stallActionFail {
			r.endRun(task, now, outcome.reason, delta)
			if outcome.reason == trainjobv1alpha1.ReasonGPUIdleDetected {
				task.Status.Message = "失败：检测到 GPU 长期低利用率空转，任务终止"
			} else {
				task.Status.Message = "失败：检测到训练僵死，任务终止"
			}
			return r.maybeCleanupTTL(ctx, task, now)
		}
		return r.finishRound(ctx, task, round, now, outcome.reason, "", delta)
	}
	res := r.runningRequeueResult(task, now)
	if outcome.requeueAfter > 0 && (res.RequeueAfter == 0 || outcome.requeueAfter < res.RequeueAfter) {
		res.RequeueAfter = outcome.requeueAfter
	}
	return res
}

func detectDebugHoldPod(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod, now time.Time) (*corev1.Pod, time.Duration) {
	if task.Spec.Debug == nil || task.Spec.Debug.RetainOnFailureSeconds <= 0 || task.Spec.Debug.Release {
		return nil, 0
	}
	var minWait time.Duration
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		// If the pod explicitly opted out (annotation set to false), never enter debug hold.
		if v, has := p.Annotations[render.DebugHoldAnnotation]; has && v != "true" {
			continue
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name != render.NodeContainerName || cs.State.Running == nil || cs.Ready {
				continue
			}
			if task.Status.Phase == trainjobv1alpha1.PhaseRunning {
				return p, 0
			}
			if !cs.State.Running.StartedAt.IsZero() {
				age := now.Sub(cs.State.Running.StartedAt.Time)
				if age >= 5*time.Second {
					return p, 0
				}
				wait := 5*time.Second - age
				if minWait == 0 || wait < minWait {
					minWait = wait
				}
			}
		}
	}
	return nil, minWait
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
	task.Status.Message = fmt.Sprintf(
		"保留现场中：worker %s 异常退出，容器保留至 %s 供排查（可 exec 排查或设置 spec.debug.release=true 提前释放）",
		holdPod.Name, until.UTC().Format(time.RFC3339),
	)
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
	// When async TelemetryProber is running, it wakes Reconcile via GenericEvent;
	// only schedule reconcile-driven stall polling in synchronous fallback mode.
	if r.TelemetryProber == nil {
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
	}
	if requeue == 0 {
		return ctrl.Result{}
	}
	return ctrl.Result{RequeueAfter: requeue}
}

func (r *TrainTaskReconciler) finishRound(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	round render.Round,
	now time.Time,
	reason string,
	preemptNote string,
	delta *roundMetricDelta,
) ctrl.Result {
	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)
	task.Status.DebugHoldUntil = nil
	meta.RemoveStatusCondition(&task.Status.Conditions, ConditionDebugHolding)

	if reason == trainjobv1alpha1.ReasonSucceeded {
		task.Status.Phase = trainjobv1alpha1.PhaseSucceeded
		task.Status.Reason = reason
		task.Status.Message = "成功：任务正常退出"
		task.Status.CompletionTime = timePtr(now)
		task.Status.Workers = nil
		task.Status.Endpoints = nil
		delta.deferNetworkCleanup()
		delta.terminalTransition(trainjobv1alpha1.PhaseSucceeded, reason)
		delta.deferEvent(corev1.EventTypeNormal, "Succeeded", "all target workers exited successfully")
		return r.maybeCleanupTTL(ctx, task, now)
	}

	var failureClassCount int32
	switch reason {
	case trainjobv1alpha1.ReasonPreempted:
		task.Status.PreemptionCount++
		failureClassCount = task.Status.PreemptionCount
	case trainjobv1alpha1.ReasonNodeFailure, trainjobv1alpha1.ReasonPreflightFailed:
		task.Status.NodeFailureCount++
		failureClassCount = task.Status.NodeFailureCount
	default:
		task.Status.RestartCount++
		failureClassCount = task.Status.RestartCount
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
		if el := task.Spec.Elastic; el != nil &&
			(reason == trainjobv1alpha1.ReasonNodeFailure ||
				reason == trainjobv1alpha1.ReasonPreflightFailed ||
				reason == trainjobv1alpha1.ReasonPreempted) &&
			task.Status.CurrentWorkers > el.MinWorkers {
			prev := task.Status.CurrentWorkers
			task.Status.CurrentWorkers = max(prev-1, el.MinWorkers)
			delta.deferEvent(corev1.EventTypeNormal, "ElasticScaleDown",
				fmt.Sprintf("scaled elastic workers from %d to %d after %s", prev, task.Status.CurrentWorkers, reason))
		}
		backoff := failureBackoff(failureClassCount)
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

func failureBackoff(count int32) time.Duration {
	if count <= 1 {
		return 5 * time.Second
	}
	shift := min(int(count)-1, 4)
	return time.Duration(min(5*(1<<shift), 60)) * time.Second
}

func (r *TrainTaskReconciler) terminal(
	task *trainjobv1alpha1.TrainTask,
	now time.Time,
	phase trainjobv1alpha1.TrainTaskPhase,
	reason, message string,
	delta *roundMetricDelta,
) {
	task.Status.Phase = phase
	task.Status.Reason = reason
	task.Status.Message = message
	task.Status.CompletionTime = timePtr(now)
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
	task.Status.Workers = nil
	task.Status.Endpoints = nil
	delta.deferNetworkCleanup()
	delta.terminalTransition(phase, reason)
}

func (r *TrainTaskReconciler) endRun(
	task *trainjobv1alpha1.TrainTask,
	now time.Time,
	reason string,
	delta *roundMetricDelta,
) {
	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)
	round := render.Round{RunID: task.Spec.RunID, Round: max(task.Status.Round, 1)}
	task.Status.StartedRound = 0
	delta.deferDelete(round)
	delta.deferNetworkCleanup()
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
	task.Status.Workers = nil
	task.Status.Endpoints = nil
	meta.RemoveStatusCondition(&task.Status.Conditions, ConditionDebugHolding)
	delta.terminalTransition(phase, reason)
	delta.deferEvent(corev1.EventTypeWarning, reason, task.Status.Message)
}

func (r *TrainTaskReconciler) stopRound(
	task *trainjobv1alpha1.TrainTask,
	now time.Time,
	reason string,
	delta *roundMetricDelta,
) {
	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)
	round := render.Round{RunID: task.Spec.RunID, Round: max(task.Status.Round, 1)}
	task.Status.StartedRound = 0
	delta.deferDelete(round)
	delta.deferNetworkCleanup()
	task.Status.Workers = nil
	task.Status.Endpoints = nil
	task.Status.StartingStep = ""
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
}

func (r *TrainTaskReconciler) queueExpired(
	task *trainjobv1alpha1.TrainTask,
	now time.Time,
	delta *roundMetricDelta,
) bool {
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

func (r *TrainTaskReconciler) concludeRound(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	round render.Round,
	now time.Time,
	reason string,
	delta *roundMetricDelta,
) ctrl.Result {
	if reason == trainjobv1alpha1.ReasonMaxRuntimeExceeded {
		r.endRun(task, now, reason, delta)
		return r.maybeCleanupTTL(ctx, task, now)
	}
	return r.finishRound(ctx, task, round, now, reason, "", delta)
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
	task.Status.WorkerSummary = nil
	task.Status.Endpoints = nil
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

func (r *TrainTaskReconciler) refreshWorkers(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod) {
	summary := &trainjobv1alpha1.WorkerSummary{Total: int32(len(pods))}
	workers := make([]trainjobv1alpha1.WorkerPod, 0, len(pods))
	for i := range pods {
		p := &pods[i]
		ready := podReady(p)
		switch p.Status.Phase {
		case corev1.PodPending:
			summary.Pending++
		case corev1.PodRunning:
			summary.Running++
			if ready {
				summary.Ready++
			}
		case corev1.PodFailed:
			summary.Failed++
		}
		if r.CompactWorkerStatus && ready && p.Status.Phase == corev1.PodRunning {
			continue
		}
		idx, _ := strconv.Atoi(p.Annotations["batch.kubernetes.io/job-completion-index"])
		workers = append(workers, trainjobv1alpha1.WorkerPod{
			Name:        p.Name,
			Role:        p.Labels[render.RoleLabel],
			WorkerIndex: int32(idx),
			Node:        p.Spec.NodeName,
			Phase:       string(p.Status.Phase),
			Ready:       ready,
		})
	}
	task.Status.WorkerSummary = summary
	task.Status.Workers = workers
}

func suspended(tj *trainerv1alpha1.TrainJob) bool {
	return tj.Spec.Suspend != nil && *tj.Spec.Suspend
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
