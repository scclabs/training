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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/metrics"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

func (r *TrainTaskReconciler) reconcile(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	prevObservedGen int64,
	now time.Time,
	delta *roundMetricDelta,
) (ctrl.Result, error) {
	if !task.Spec.WantsRunning() {
		// Never overwrite already-finished terminal phases (Succeeded/Failed/Interrupted) with
		// PhaseStopped on suspend=true, which would erase CompletionTime and silently re-run on unsuspend.
		if !task.Status.Phase.IsTerminal() {
			r.stopRound(task, now, trainingv1alpha1.ReasonUserStopped, delta)
			task.Status.Phase = trainingv1alpha1.PhaseStopped
			task.Status.Reason = trainingv1alpha1.ReasonUserStopped
			task.Status.Message = "Stopped: user suspended execution and workers were released"
			task.Status.CompletionTime = nil
			r.setCondition(task, trainingv1alpha1.ConditionStopped, metav1.ConditionTrue, "UserStopped", "stopped by the user")
			r.setCondition(task, trainingv1alpha1.ConditionWorkersReady, metav1.ConditionFalse, "Stopped", "task stopped by user")
			meta.RemoveStatusCondition(&task.Status.Conditions, trainingv1alpha1.ConditionDebugHolding)
			delta.terminalTransition(trainingv1alpha1.PhaseStopped, trainingv1alpha1.ReasonUserStopped)
			delta.deferEvent(corev1.EventTypeNormal, "Stopped", "task stopped by user")
		}
		return r.maybeCleanupTTL(ctx, task, now, delta), nil
	}

	if task.Status.Phase == trainingv1alpha1.PhaseStopped {
		r.resumeStopped(task)
	}

	if task.Status.CurrentWorkers <= 0 {
		task.Status.CurrentWorkers = task.Spec.DesiredTotalWorkers()
	}

	roundNum := max(task.Status.Round, 1)
	round := render.Round{
		RunID:                     task.Spec.RunID,
		Round:                     roundNum,
		RestartCount:              task.Status.RestartCount,
		ExcludedNodes:             task.Status.ExcludedNodes,
		RecoveringFromNodeFailure: task.Status.Reason == trainingv1alpha1.ReasonNodeFailure && roundNum > 1,
	}

	if task.Status.Phase.IsTerminal() {
		return r.maybeCleanupTTL(ctx, task, now, delta), nil
	}

	// Enforce MaxRuntimeSeconds BEFORE defense-in-depth validation or node exclusion handling so
	// an invalid metadata/spec edit can never bypass runtime ceilings on an actively running workload.
	liveSec := task.Status.LiveMeteredSeconds(now)
	if limit := task.Spec.EffectiveMaxRuntimeSeconds(); limit > 0 && liveSec >= limit {
		r.endRun(task, now, trainingv1alpha1.ReasonMaxRuntimeExceeded, delta)
		return r.maybeCleanupTTL(ctx, task, now, delta), nil
	}

	specValid := r.validateDefenseInDepth(task, prevObservedGen)
	if !specValid && task.Status.StartedRound == 0 {
		return ctrl.Result{}, nil
	}

	if handled, res := r.syncSpecExcludedNodes(ctx, task, round, now, delta); handled {
		return res, nil
	}

	if task.Status.Phase == trainingv1alpha1.PhaseRecovering && task.Status.NextRoundAfter != nil {
		if remaining := task.Status.NextRoundAfter.Sub(now); remaining > 0 {
			return ctrl.Result{RequeueAfter: remaining}, nil
		}
		task.Status.NextRoundAfter = nil
	}

	h, found, err := r.getRoundJobSet(ctx, task, round)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !found {
		if task.Status.StartedRound == round.Round && round.Round > 0 {
			existsDirect, directErr := r.roundJobSetExistsDirect(ctx, task, round)
			if directErr != nil {
				return ctrl.Result{}, directErr
			}
			if existsDirect {
				log.FromContext(ctx).V(1).Info("Round workload pending informer cache sync",
					"trainTask", task.Name, "round", round.Round)
				return ctrl.Result{RequeueAfter: 200 * time.Millisecond}, nil
			}
			log.FromContext(ctx).V(1).Info("Round workload vanished",
				"trainTask", task.Name, "round", round.Round, "phase", task.Status.Phase)
			return r.finishRound(ctx, task, round, now, trainingv1alpha1.ReasonPreempted,
				fmt.Sprintf("round %d was removed by the platform", round.Round), delta), nil
		}
		if !specValid {
			return ctrl.Result{}, nil
		}
		return r.prepareAndStartRound(ctx, task, round, now, delta)
	}

	if !h.controlledByTask {
		if !canDeleteForeignJobSet(h.obj, task) {
			log.FromContext(ctx).Info("Refusing to delete foreign JobSet with colliding name",
				"trainTask", task.Name, "jobSet", h.name)
			delta.deferTransientEvent(corev1.EventTypeWarning, "WorkloadNameCollision",
				fmt.Sprintf("existing JobSet %s is not owned by a predecessor of TrainTask %s; refusing to delete",
					h.name, task.Name))
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		task.Status.StartedRound = 0
		if h.deleting {
			log.FromContext(ctx).V(1).Info("Waiting for foreign round workload to terminate",
				"trainTask", task.Name, "workload", h.name)
			delta.deferTransientEvent(corev1.EventTypeNormal, "ForeignWorkloadTerminating",
				fmt.Sprintf("waiting for leftover JobSet %s to go", h.name))
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		if delErr := r.Delete(ctx, h.obj); delErr != nil && !apierrors.IsNotFound(delErr) {
			return ctrl.Result{}, fmt.Errorf("delete foreign JobSet: %w", delErr)
		}
		delta.deferTransientEvent(corev1.EventTypeNormal, "ForeignWorkloadDeleted",
			fmt.Sprintf("deleted leftover JobSet %s owned by another TrainTask", h.name))
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	task.Status.Round = round.Round
	task.Status.RunID = task.Spec.RunID
	// Self-heal StartedRound if a conflict lost the status patch immediately after CreateRound.
	if task.Status.StartedRound != round.Round {
		task.Status.StartedRound = round.Round
		r.recordFilteredPassthrough(ctx, task, round, delta)
	}

	return r.observeRound(ctx, task, h, round, now, delta)
}

func canDeleteForeignJobSet(js *jobsetv1alpha2.JobSet, task *trainingv1alpha1.TrainTask) bool {
	if js == nil {
		return false
	}
	ref := metav1.GetControllerOf(js)
	if ref != nil {
		return strings.HasPrefix(ref.APIVersion, "training.scclabs.dev/") &&
			ref.Kind == "TrainTask" &&
			ref.Name == task.Name &&
			ref.UID != task.UID
	}
	taskLbl := js.Labels[render.TaskLabel]
	return js.Labels[render.ManagedByLabel] == render.ManagedByValue &&
		(taskLbl == "" || taskLbl == task.Name)
}

func (r *TrainTaskReconciler) hasStaleOwnedJobSet(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	keepName string,
) bool {
	jss, err := r.listTaskJobSets(ctx, task)
	if err != nil {
		return false
	}
	for i := range jss {
		if keepName != "" && jss[i].Name == keepName {
			continue
		}
		if metav1.IsControlledBy(&jss[i], task) {
			return true
		}
	}
	return false
}

func (r *TrainTaskReconciler) prepareAndStartRound(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	now time.Time,
	delta *roundMetricDelta,
) (ctrl.Result, error) {
	round.ExcludedNodes = task.Status.ExcludedNodes
	task.Status.Round = round.Round
	task.Status.RunID = task.Spec.RunID
	keepName := render.JobSetName(task, round)

	// When beginRun queued post-patch stale deletion for a new runID and an old-run JobSet is
	// still active, commit status + delete old JobSet first so old and new runs never double-book GPUs.
	if delta.deleteStaleJobSets {
		if r.hasStaleOwnedJobSet(ctx, task, keepName) {
			return ctrl.Result{RequeueAfter: 500 * time.Millisecond}, nil
		}
	} else {
		// Self-heal any stale-round owned JobSets left behind if the controller crashed between
		// status patch and deferred deletion, and wait until terminating stale JobSets (e.g. held
		// by Kueue or foreground-deletion finalizers) are gone so GPUs are never double-booked.
		if err := r.deleteOwnedJobSetsExcept(ctx, task, keepName); err != nil {
			return ctrl.Result{}, err
		}
		if r.hasStaleOwnedJobSet(ctx, task, keepName) {
			return ctrl.Result{RequeueAfter: 500 * time.Millisecond}, nil
		}
	}

	if free, freeErr := r.roundNameAvailable(ctx, task, round); freeErr != nil {
		return ctrl.Result{}, freeErr
	} else if !free {
		log.FromContext(ctx).V(1).Info("Waiting for leftover round objects to go",
			"trainTask", task.Name, "round", round.Round)
		delta.deferTransientEvent(corev1.EventTypeNormal, "RoundNameBusy",
			fmt.Sprintf("round %d name still held by leftover objects", round.Round))
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return r.startOrQueue(ctx, task, round, now, delta)
}

// syncRoleSpecsFromJobSet populates status.roles[] (compute shape) and
// status.resolvedTotalGPUs directly from the persisted JobSet (including any
// fields injected by external Mutating Webhooks), preserving live replica counts.
// When status.roles[] already matches the persisted JobSet, it returns with zero allocations.
func (r *TrainTaskReconciler) syncRoleSpecsFromJobSet(
	task *trainingv1alpha1.TrainTask,
	js *jobsetv1alpha2.JobSet,
) {
	if js == nil || len(task.Spec.Roles) == 0 {
		return
	}
	if r.roleSpecsMatchJobSet(task, js) {
		return
	}
	prevByName := make(map[string]trainingv1alpha1.RoleStatus, len(task.Status.Roles))
	for i := range task.Status.Roles {
		prevByName[task.Status.Roles[i].Name] = task.Status.Roles[i]
	}

	roles := make([]trainingv1alpha1.RoleStatus, 0, len(task.Spec.Roles))
	var totalGPUs int32
	for i := range task.Spec.Roles {
		specRole := &task.Spec.Roles[i]
		rs := trainingv1alpha1.RoleStatus{
			Name:     specRole.Name,
			Replicas: max(specRole.Replicas, 1),
		}
		if prev, ok := prevByName[specRole.Name]; ok {
			rs.Pending = prev.Pending
			rs.Running = prev.Running
			rs.Ready = prev.Ready
			rs.Succeeded = prev.Succeeded
			rs.Failed = prev.Failed
		}

		if rj := findReplicatedJob(js, specRole.Name); rj != nil {
			if rj.Template.Spec.Completions != nil && *rj.Template.Spec.Completions > 0 {
				rs.Replicas = *rj.Template.Spec.Completions
			}
			res := mainContainerResources(rj.Template.Spec.Template.Spec.Containers)
			rs.Resources = clonePositiveResources(res)
			rs.GPUs = render.ExtractRoleGPUs(rs.Resources, r.Options)
			rs.GPUType = render.InferRoleGPUType(rj.Template.Spec.Template.Spec.NodeSelector, rs.GPUs > 0, r.Options)
		} else if len(js.Spec.ReplicatedJobs) == 0 {
			// Minimal stub JobSet (e.g., synthetic tests without ReplicatedJobs): fall back to spec shape.
			mergedRes := validation.MergeResourceLists(task.Spec.Resources, specRole.Resources)
			rs.Resources = clonePositiveResources(mergedRes)
			rs.GPUs = render.ExtractRoleGPUs(rs.Resources, r.Options)
			mergedNS := validation.MergeStringMaps(task.Spec.NodeSelector, specRole.NodeSelector)
			rs.GPUType = render.InferRoleGPUType(mergedNS, rs.GPUs > 0, r.Options)
		}

		totalGPUs += rs.Replicas * rs.GPUs
		roles = append(roles, rs)
	}
	task.Status.Roles = roles
	task.Status.ResolvedTotalGPUs = totalGPUs
}

func (r *TrainTaskReconciler) roleSpecsMatchJobSet(
	task *trainingv1alpha1.TrainTask,
	js *jobsetv1alpha2.JobSet,
) bool {
	if len(task.Status.Roles) != len(task.Spec.Roles) {
		return false
	}
	var totalGPUs int32
	for i := range task.Spec.Roles {
		specRole := &task.Spec.Roles[i]
		cur := &task.Status.Roles[i]
		if cur.Name != specRole.Name {
			return false
		}
		wantReplicas := max(specRole.Replicas, 1)
		if rj := findReplicatedJob(js, specRole.Name); rj != nil {
			if rj.Template.Spec.Completions != nil && *rj.Template.Spec.Completions > 0 {
				wantReplicas = *rj.Template.Spec.Completions
			}
			if cur.Replicas != wantReplicas {
				return false
			}
			res := mainContainerResources(rj.Template.Spec.Template.Spec.Containers)
			if !positiveResourcesEqual(cur.Resources, res) {
				return false
			}
			gpus := render.ExtractRoleGPUs(res, r.Options)
			gpuType := render.InferRoleGPUType(rj.Template.Spec.Template.Spec.NodeSelector, gpus > 0, r.Options)
			if cur.GPUs != gpus || cur.GPUType != gpuType {
				return false
			}
			totalGPUs += wantReplicas * gpus
		} else if len(js.Spec.ReplicatedJobs) == 0 {
			if cur.Replicas != wantReplicas {
				return false
			}
			// Stub JobSet without ReplicatedJobs: only fast-path when spec has no unmerged overrides.
			if len(specRole.Resources) > 0 || len(task.Spec.Resources) > 0 ||
				len(specRole.NodeSelector) > 0 || len(task.Spec.NodeSelector) > 0 {
				return false
			}
			if len(cur.Resources) != 0 || cur.GPUs != 0 || cur.GPUType != "" {
				return false
			}
		} else {
			if cur.Replicas != wantReplicas || len(cur.Resources) != 0 || cur.GPUs != 0 || cur.GPUType != "" {
				return false
			}
		}
	}
	return task.Status.ResolvedTotalGPUs == totalGPUs
}

func positiveResourcesEqual(cur, src corev1.ResourceList) bool {
	var posCount int
	for k, qty := range src {
		if qty.Sign() <= 0 {
			continue
		}
		posCount++
		got, ok := cur[k]
		if !ok || got.Cmp(qty) != 0 {
			return false
		}
	}
	return posCount == len(cur)
}

func findReplicatedJob(js *jobsetv1alpha2.JobSet, name string) *jobsetv1alpha2.ReplicatedJob {
	for i := range js.Spec.ReplicatedJobs {
		if js.Spec.ReplicatedJobs[i].Name == name {
			return &js.Spec.ReplicatedJobs[i]
		}
	}
	return nil
}

func mainContainerResources(containers []corev1.Container) corev1.ResourceList {
	for i := range containers {
		if containers[i].Name == render.NodeContainerName {
			if len(containers[i].Resources.Limits) > 0 {
				return containers[i].Resources.Limits
			}
			return containers[i].Resources.Requests
		}
	}
	if len(containers) > 0 {
		if len(containers[0].Resources.Limits) > 0 {
			return containers[0].Resources.Limits
		}
		return containers[0].Resources.Requests
	}
	return nil
}

func clonePositiveResources(src corev1.ResourceList) corev1.ResourceList {
	if len(src) == 0 {
		return nil
	}
	var out corev1.ResourceList
	for k, qty := range src {
		if qty.Sign() <= 0 {
			continue
		}
		if out == nil {
			out = make(corev1.ResourceList, len(src))
		}
		out[k] = qty.DeepCopy()
	}
	return out
}

func (r *TrainTaskReconciler) startOrQueue(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	now time.Time,
	delta *roundMetricDelta,
) (ctrl.Result, error) {
	if task.Status.QueuedSince == nil {
		task.Status.QueuedSince = timePtr(now)
	}
	if r.queueExpired(task, now, delta) {
		return r.maybeCleanupTTL(ctx, task, now, delta), nil
	}

	h, err := r.startRound(ctx, task, round, delta)
	if err != nil {
		if isWorkloadNameCollision(err) {
			log.FromContext(ctx).Info("Refusing to overwrite foreign JobSet with colliding name",
				"trainTask", task.Name, "jobSet", render.JobSetName(task, round))
			delta.deferTransientEvent(corev1.EventTypeWarning, "WorkloadNameCollision", err.Error())
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		if isAdmissionRejection(err) {
			return r.recordAdmissionRejection(ctx, task, round, now, err, delta), nil
		}
		return ctrl.Result{}, err
	}
	task.Status.StartedRound = round.Round
	task.Status.CurrentWorkers = render.TotalWorkersForRound(task)
	r.syncRoleSpecsFromJobSet(task, h.obj)
	r.recordFilteredPassthrough(ctx, task, round, delta)

	if !h.suspended {
		task.Status.Phase = trainingv1alpha1.PhaseStarting
		task.Status.QueuedSince = nil
		task.Status.StartingSince = timePtr(now)
		task.Status.Message = "Starting: waiting for worker scheduling"
		r.setAdmittedCondition(task, metav1.ConditionTrue, trainingv1alpha1.ConditionReasonAdmitted, "queueing disabled")
		requeue := r.minStartupTimeout(task)
		if r.APIReader != nil && jobCreationCheckInterval < requeue {
			requeue = jobCreationCheckInterval
		}
		return ctrl.Result{RequeueAfter: requeue}, nil
	}

	task.Status.Phase = trainingv1alpha1.PhaseQueued
	task.Status.Message = "Queued: waiting for Kueue admission"
	r.setAdmittedCondition(task, metav1.ConditionFalse, trainingv1alpha1.ConditionReasonNotAdmitted, "waiting for Kueue admission")
	delta.deferEvent(corev1.EventTypeNormal, "Queued",
		"JobSet created suspended, waiting for Kueue admission")
	return queueRequeueResult(task, now), nil
}

func (r *TrainTaskReconciler) recordAdmissionRejection(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	now time.Time,
	err error,
	delta *roundMetricDelta,
) ctrl.Result {
	msg := naming.RedactAndTruncateHead(err.Error(), maxAdmissionMessageBytes)
	prev := meta.FindStatusCondition(task.Status.Conditions, trainingv1alpha1.ConditionAdmitted)
	changed := prev == nil || prev.Status != metav1.ConditionFalse ||
		prev.Reason != trainingv1alpha1.ConditionReasonAdmissionRejected || prev.Message != msg

	task.Status.Phase = trainingv1alpha1.PhaseQueued
	task.Status.Message = "Admission rejected: " + msg
	r.setAdmittedCondition(task, metav1.ConditionFalse, trainingv1alpha1.ConditionReasonAdmissionRejected, msg)
	if changed {
		delta.admissionRejection(admissionErrorReason(err))
		delta.deferEvent(corev1.EventTypeWarning, trainingv1alpha1.ConditionReasonAdmissionRejected, msg)
		r.recordFilteredPassthrough(ctx, task, round, delta)
	}
	log.FromContext(ctx).Info("TrainTask round rejected by admission",
		"trainTask", task.Name, "round", round.Round, "error", msg)

	requeue := admissionRetryInterval
	if qRes := queueRequeueResult(task, now); qRes.RequeueAfter > 0 && qRes.RequeueAfter < requeue {
		requeue = qRes.RequeueAfter
	}
	return ctrl.Result{RequeueAfter: requeue}
}

const reasonPassthroughFiltered = "PassthroughFiltered"

func (r *TrainTaskReconciler) recordFilteredPassthrough(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	delta *roundMetricDelta,
) {
	if msg := validation.FormatFilteredPassthroughWarning(task, r.PassthroughLabelPrefixes); msg != "" {
		note := naming.TruncateHeadUTF8(msg, maxAdmissionMessageBytes)
		log.FromContext(ctx).Info("Filtered non-allowlisted pod metadata on TrainTask",
			"trainTask", task.Name, "round", round.Round, "detail", note)
		delta.deferEvent(corev1.EventTypeWarning, reasonPassthroughFiltered, note)
	}
}

func (r *TrainTaskReconciler) startRound(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	delta *roundMetricDelta,
) (roundJobSet, error) {
	// Create JobSet before endpoint Services so admission rejections never leak orphan Services.
	h, err := r.createRoundJobSet(ctx, task, round, r.Options)
	if err != nil {
		return roundJobSet{}, err
	}
	if err := r.ensureTaskServices(ctx, task, round); err != nil {
		// Never fail round tracking after JobSet creation succeeded; observeRound will retry
		// endpoint reconciliation while keeping lifecycle and metering active.
		log.FromContext(ctx).Info("Failed to reconcile endpoint Services after JobSet creation; will retry",
			"trainTask", task.Name, "round", round.Round, "error", err.Error())
		delta.deferTransientEvent(corev1.EventTypeWarning, "EndpointServiceError",
			naming.RedactAndTruncateHead(err.Error(), maxAdmissionMessageBytes))
	}
	return h, nil
}

func taskHasExposedPorts(task *trainingv1alpha1.TrainTask) bool {
	for i := range task.Spec.Roles {
		for _, p := range task.Spec.Roles[i].Ports {
			if p.Expose {
				return true
			}
		}
	}
	for i := range task.Spec.Sidecars {
		for _, p := range task.Spec.Sidecars[i].Ports {
			if p.Expose {
				return true
			}
		}
	}
	return false
}

func (r *TrainTaskReconciler) observeRound(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	round render.Round,
	now time.Time,
	delta *roundMetricDelta,
) (ctrl.Result, error) {
	// Self-heal any stale owned JobSets from previous runs/rounds that survived a deferred-delete error.
	if !delta.deleteStaleJobSets && r.hasStaleOwnedJobSet(ctx, task, h.name) {
		delta.deferDeleteStaleJobSets(h.name)
	}

	// Self-heal endpoint Services if a transient error occurred after JobSet creation; never
	// block lifecycle/metering observation of a live GPU JobSet when Service creation fails.
	if !h.done && len(task.Status.Endpoints) == 0 && taskHasExposedPorts(task) {
		if err := r.ensureTaskServices(ctx, task, round); err != nil {
			log.FromContext(ctx).Info("Failed to reconcile endpoint Services for active round; continuing observation",
				"trainTask", task.Name, "round", round.Round, "error", err.Error())
			delta.deferTransientEvent(corev1.EventTypeWarning, "EndpointServiceError",
				naming.RedactAndTruncateHead(err.Error(), maxAdmissionMessageBytes))
		}
	}

	r.syncRoleSpecsFromJobSet(task, h.obj)

	rawPods, err := r.roundPods(ctx, task, h.uid, round)
	if err != nil {
		return ctrl.Result{}, err
	}
	pods := latestPodsPerIndex(rawPods)

	if res, handled := r.observeQueuedRound(ctx, task, h, now, delta); handled {
		return res, nil
	}

	// If the owned JobSet already completed cleanly, let concludeRound record Succeeded even if
	// suspend was toggled simultaneously; otherwise handle external deletion or preemption first.
	if !h.done || h.outcomeReason != trainingv1alpha1.ReasonSucceeded {
		if h.deleting {
			return r.finishRound(ctx, task, round, now, trainingv1alpha1.ReasonPreempted,
				fmt.Sprintf("round %d JobSet is being deleted externally", round.Round), delta), nil
		}
		if h.suspended {
			return r.finishRound(ctx, task, round, now, trainingv1alpha1.ReasonPreempted,
				"Kueue suspended the JobSet to reclaim its quota", delta), nil
		}
	}

	r.refreshWorkers(task, pods)

	if task.Status.Phase == trainingv1alpha1.PhaseStarting || task.Status.Phase == trainingv1alpha1.PhaseRecovering {
		return r.observeStartingRound(ctx, task, h, round, pods, now, delta), nil
	}
	if task.Status.Phase == trainingv1alpha1.PhaseDebugHolding {
		return r.observeDebugHoldingRound(ctx, task, h, round, pods, now, delta), nil
	}
	return r.observeRunningRound(ctx, task, h, round, pods, now, delta), nil
}

func (r *TrainTaskReconciler) observeQueuedRound(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	now time.Time,
	delta *roundMetricDelta,
) (ctrl.Result, bool) {
	if task.Status.Phase != trainingv1alpha1.PhaseQueued && task.Status.Phase != "" &&
		task.Status.Phase != trainingv1alpha1.PhaseRecovering {
		return ctrl.Result{}, false
	}
	if h.suspended {
		if task.Status.QueuedSince == nil {
			task.Status.QueuedSince = timePtr(now)
		}
		if r.queueExpired(task, now, delta) {
			return r.maybeCleanupTTL(ctx, task, now, delta), true
		}
		task.Status.Phase = trainingv1alpha1.PhaseQueued
		task.Status.Message = "Queued: waiting for Kueue admission"
		r.setAdmittedCondition(task, metav1.ConditionFalse, trainingv1alpha1.ConditionReasonNotAdmitted, "waiting for Kueue admission")
		return queueRequeueResult(task, now), true
	}

	qName := render.QueueName(task, r.Options)
	task.Status.Phase = trainingv1alpha1.PhaseStarting
	if task.Status.StartingSince == nil {
		task.Status.StartingSince = timePtr(now)
	}
	if qName == "" {
		task.Status.QueuedSince = nil
		r.setAdmittedCondition(task, metav1.ConditionTrue, trainingv1alpha1.ConditionReasonAdmitted, "queueing disabled")
		return ctrl.Result{}, false
	}
	if task.Status.QueuedSince != nil {
		delta.observeQueueWait(qName, max(now.Sub(task.Status.QueuedSince.Time).Seconds(), 0))
	}
	task.Status.QueuedSince = nil
	r.setAdmittedCondition(task, metav1.ConditionTrue, trainingv1alpha1.ConditionReasonAdmitted, "admitted by Kueue")
	delta.deferEvent(corev1.EventTypeNormal, "Admitted", "Kueue admitted the JobSet")
	return ctrl.Result{}, false
}

func queueRequeueResult(task *trainingv1alpha1.TrainTask, now time.Time) ctrl.Result {
	timeout := time.Duration(task.Spec.EffectiveQueueTimeoutSeconds()) * time.Second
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
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	round render.Round,
	pods []*corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) ctrl.Result {
	if h.done {
		if h.outcomeReason != trainingv1alpha1.ReasonSucceeded {
			if pfReason, pfSettle, isPreflight := r.evaluatePreflightFailure(task, h, round, pods, now, delta); isPreflight {
				if pfReason != "" {
					return r.concludeRound(ctx, task, round, now, pfReason, delta)
				}
				if pfSettle > 0 {
					return ctrl.Result{RequeueAfter: pfSettle}
				}
			}
		}
		reason := r.enrichTerminalFailure(ctx, task, round, pods, now, h.outcomeReason, delta)
		r.openSegmentFromPods(task, pods, now, reason == trainingv1alpha1.ReasonSucceeded)
		return r.concludeRound(ctx, task, round, now, reason, delta)
	}
	wantStartupWorkers := expectedStartupWorkers(task)
	readyToRun := rootRolesReadyOrSucceeded(task, pods)
	if readyToRun {
		if task.Status.StartingSince != nil {
			gpuType := metrics.StartupGPUTypeLabel(task, r.EffectiveGPUResourceNames()...)
			elapsed := max(now.Sub(task.Status.StartingSince.Time).Seconds(), 0)
			delta.observeStartup(gpuType, elapsed)
			if r.rootRolesHavePreflight(task) {
				delta.observePreflight(gpuType, elapsed)
				delta.preflightResult("passed", "all")
			}
		}
		if anyPodSucceeded(pods) {
			r.openSegmentFromPods(task, pods, now, true)
		}
		r.markRunning(task, now)
		eventMsg := "all workers are running"
		if hasRoleDependencies(task) {
			eventMsg = "all startup roles are running"
		}
		delta.deferEvent(corev1.EventTypeNormal, "Running", eventMsg)
		return r.runningRequeueResult(ctx, task, h, pods, now, 0, 0)
	}
	if pfReason, pfSettle, isPreflight := r.evaluatePreflightFailure(task, h, round, pods, now, delta); isPreflight {
		if pfReason != "" {
			return r.finishRound(ctx, task, round, now, pfReason, "", delta)
		}
		if pfSettle > 0 {
			r.updateStartingStep(task, pods)
			return ctrl.Result{RequeueAfter: pfSettle}
		}
	}
	if unhealthy, unknownWait := r.excludeUnhealthyPodNodes(ctx, task, round, pods, now, true, delta); unhealthy {
		return r.finishRound(ctx, task, round, now, trainingv1alpha1.ReasonNodeFailure, "", delta)
	} else {
		holdPod, holdWait := detectDebugHoldPod(task, pods, now)
		if holdPod != nil {
			r.openSegmentFromPods(task, pods, now, false)
			res := r.enterDebugHolding(task, holdPod, now, delta)
			if unknownWait > 0 && (res.RequeueAfter == 0 || unknownWait < res.RequeueAfter) {
				res.RequeueAfter = unknownWait
			}
			return res
		}
		r.updateStartingStep(task, pods)
		stepFailed, eventDelay := r.detectStartupFailure(ctx, task, h, round, pods, now, delta)
		if stepFailed != "" {
			return r.finishRound(ctx, task, round, now, stepFailed, "", delta)
		}
		res := r.startingRequeueResult(task, pods, now)
		if len(pods) < wantStartupWorkers && eventDelay > 0 && (res.RequeueAfter == 0 || eventDelay < res.RequeueAfter) {
			res.RequeueAfter = eventDelay
		}
		if holdWait > 0 && (res.RequeueAfter == 0 || holdWait < res.RequeueAfter) {
			res.RequeueAfter = holdWait
		}
		if unknownWait > 0 && (res.RequeueAfter == 0 || unknownWait < res.RequeueAfter) {
			res.RequeueAfter = unknownWait
		}
		return res
	}
}

func (r *TrainTaskReconciler) rootRolesHavePreflight(task *trainingv1alpha1.TrainTask) bool {
	hasDeps := hasRoleDependencies(task)
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if hasDeps && len(role.DependsOn) > 0 {
			continue
		}
		if render.RoleHasPreflight(&task.Spec, role, r.Options) {
			return true
		}
	}
	return false
}

func (r *TrainTaskReconciler) startingRequeueResult(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod, now time.Time) ctrl.Result {
	var minRem time.Duration
	hasDeps := hasRoleDependencies(task)
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if hasDeps && len(role.DependsOn) > 0 {
			continue
		}
		timeout := r.roleStartupTimeout(task, role)
		earliest := now
		hasRef := false
		if task.Status.StartingSince != nil {
			earliest = task.Status.StartingSince.Time
			hasRef = true
		}
		for _, p := range pods {
			if !podMatchesRole(task, p, role.Name) {
				continue
			}
			if st := p.Status.StartTime; st != nil && (!hasRef || st.Time.Before(earliest)) {
				earliest = st.Time
				hasRef = true
			}
		}
		rem := timeout
		if hasRef {
			rem = earliest.Add(timeout).Sub(now)
			if rem <= 0 {
				rem = time.Second
			}
		}
		if minRem == 0 || rem < minRem {
			minRem = rem
		}
	}
	if minRem == 0 {
		minRem = r.minStartupTimeout(task)
	}
	return ctrl.Result{RequeueAfter: minRem}
}

func (r *TrainTaskReconciler) runningRequeueResult(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	pods []*corev1.Pod,
	now time.Time,
	dsEventDelay time.Duration,
	unknownWait time.Duration,
) ctrl.Result {
	var requeue time.Duration
	if limit := task.Spec.EffectiveMaxRuntimeSeconds(); limit > 0 {
		liveSec := task.Status.LiveMeteredSeconds(now)
		requeue = time.Duration(max(limit-liveSec, 1)) * time.Second
	}
	if hasRoleDependencies(task) {
		if dsRem := r.downstreamRequeueDuration(ctx, task, h, pods, now, dsEventDelay); dsRem > 0 && (requeue == 0 || dsRem < requeue) {
			requeue = dsRem
		}
	}
	if unknownWait > 0 && (requeue == 0 || unknownWait < requeue) {
		requeue = unknownWait
	}
	if requeue > 0 {
		return ctrl.Result{RequeueAfter: requeue}
	}
	return ctrl.Result{}
}

func (r *TrainTaskReconciler) resumeStopped(task *trainingv1alpha1.TrainTask) {
	r.resetForContinue(task, "Resumed", "resumed via spec")
}

func (r *TrainTaskReconciler) resetForContinue(task *trainingv1alpha1.TrainTask, condReason, condMsg string) {
	task.Status.RestartCount = 0
	task.Status.PreemptionCount = 0
	task.Status.NodeFailureCount = 0
	task.Status.LastFailureSummary = ""
	task.Status.ExcludedNodes = sanitizeExcludedNodes(task.Spec.ExcludedNodes)
	task.Status.CurrentWorkers = task.Spec.DesiredTotalWorkers()
	task.Status.Round = max(task.Status.Round, 0) + 1
	task.Status.StartedRound = 0
	task.Status.WorkerSummary = nil
	task.Status.Endpoints = nil
	task.Status.Roles = nil
	task.Status.Phase = trainingv1alpha1.PhaseQueued
	task.Status.Reason = ""
	task.Status.StartingStep = ""
	task.Status.Message = "Queued"
	task.Status.CompletionTime = nil
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
	r.setCondition(task, trainingv1alpha1.ConditionStopped, metav1.ConditionFalse, condReason, condMsg)
	meta.RemoveStatusCondition(&task.Status.Conditions, trainingv1alpha1.ConditionDebugHolding)
}
