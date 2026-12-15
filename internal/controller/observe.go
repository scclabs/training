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
	"math/rand/v2"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/naming"
)

func (r *TrainTaskReconciler) observeDebugHoldingRound(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	h roundHandle,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) ctrl.Result {
	if h.done {
		reason := r.enrichTerminalFailure(ctx, task, round, pods, now, h.outcomeReason, delta)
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
	h roundHandle,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) ctrl.Result {
	if h.done {
		reason := r.enrichTerminalFailure(ctx, task, round, pods, now, h.outcomeReason, delta)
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
				task.Status.Message = "Failed: sustained low GPU utilization detected"
			} else {
				task.Status.Message = "Failed: training stall detected"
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
		"DebugHolding: worker %s exited non-zero, retained until %s (set spec.debug.release=true to release early)",
		holdPod.Name, until.UTC().Format(time.RFC3339),
	)
	r.setCondition(task, ConditionDebugHolding, metav1.ConditionTrue, "RetainOnFailure",
		fmt.Sprintf("pod %s held for inspection until %s", holdPod.Name, until.UTC().Format(time.RFC3339)))
	r.setCondition(task, ConditionWorkersReady, metav1.ConditionFalse, "DebugHolding", "worker container held on failure")
	delta.deferEvent(corev1.EventTypeWarning, "DebugHolding",
		fmt.Sprintf("worker pod %s exited non-zero and is retained for %s", holdPod.Name, retain))
	return ctrl.Result{RequeueAfter: retain}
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
		task.Status.Message = "Succeeded: all target workers exited cleanly"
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
	task.Status.Message = fmt.Sprintf("Recovering: round %d ended (%s)", round.Round, reason)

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
		r.terminal(task, now, trainjobv1alpha1.PhaseInterrupted, terminalReason, "Interrupted: preemption budget exhausted", delta)
	case task.Status.NodeFailureCount > maxNodeFailures:
		terminalReason = trainjobv1alpha1.ReasonNodeFailuresExhausted
		r.terminal(task, now, trainjobv1alpha1.PhaseInterrupted, terminalReason, "Interrupted: node failure recovery budget exhausted", delta)
	case task.Status.RestartCount > maxRestarts:
		terminalReason = trainjobv1alpha1.ReasonRestartsExhausted
		r.terminal(task, now, trainjobv1alpha1.PhaseFailed, terminalReason, "Failed: automatic restart budget exhausted", delta)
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
		backoff := r.applyBackoffJitter(failureBackoff(failureClassCount))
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

// applyBackoffJitter adds +-20% jitter (capped at 60s, floor 1s) to prevent
// thundering-herd retries when a rack or switch outage interrupts many tasks simultaneously.
func (r *TrainTaskReconciler) applyBackoffJitter(base time.Duration) time.Duration {
	if r.BackoffJitter != nil {
		return r.BackoffJitter(base)
	}
	// Uniform factor in [0.8, 1.2].
	factor := 0.8 + rand.Float64()*0.4
	jittered := time.Duration(float64(base) * factor)
	return min(max(jittered, time.Second), 60*time.Second)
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
	task.Status.Message = "Failed: maximum runtime limit exceeded"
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
	task.Status.Message = "Interrupted: queue wait timeout exceeded"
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
