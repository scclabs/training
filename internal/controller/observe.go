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
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/metrics"
	"github.com/scclabs/training/internal/render"
)

func (r *TrainTaskReconciler) observeDebugHoldingRound(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	round render.Round,
	pods []*corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) ctrl.Result {
	if h.done {
		reason := r.enrichTerminalFailure(ctx, task, round, pods, now, h.outcomeReason, delta)
		return r.concludeRound(ctx, task, round, now, reason, delta)
	}
	if tok := debugReleaseToken(task); tok != "" && tok != task.Status.ObservedDebugReleaseToken {
		task.Status.ObservedDebugReleaseToken = tok
		delta.deferEvent(corev1.EventTypeNormal, "DebugHoldReleased", "debug hold released by user")
		return r.finishRound(ctx, task, round, now, trainingv1alpha1.ReasonExitCode, "", delta)
	}
	if task.Status.DebugHoldUntil != nil && !now.Before(task.Status.DebugHoldUntil.Time) {
		return r.finishRound(ctx, task, round, now, trainingv1alpha1.ReasonExitCode, "", delta)
	}
	// Self-heal if a pod transiently triggered DebugHolding right after StartupProbe completion
	// before its first ReadinessProbe tick and has since become Ready. Promote to PhaseRunning
	// only when all startup roles are ready; otherwise return to PhaseStarting so remaining
	// startup failures (ImagePullBackOff, startupTimeout) remain monitored.
	if holdPod, holdWait := detectDebugHoldPod(task, pods, now); holdPod == nil && holdWait == 0 &&
		hasAnyReadyRunningPod(task, pods) {
		task.Status.Reason = ""
		task.Status.DebugHoldUntil = nil
		meta.RemoveStatusCondition(&task.Status.Conditions, trainingv1alpha1.ConditionDebugHolding)
		if rootRolesReadyOrSucceeded(task, pods) {
			if task.Status.StartingSince != nil {
				gpuType := metrics.StartupGPUTypeLabel(task, r.EffectiveGPUResourceNames()...)
				elapsed := max(now.Sub(task.Status.StartingSince.Time).Seconds(), 0)
				delta.observeStartup(gpuType, elapsed)
				if r.rootRolesHavePreflight(task) {
					delta.observePreflight(gpuType, elapsed)
					delta.preflightResult("passed", "all")
				}
			}
			r.markRunning(task, now)
			return r.observeRunningRound(ctx, task, h, round, pods, now, delta)
		}
		task.Status.SegmentStartedAt = nil
		if task.Status.MeteredSeconds == 0 {
			task.Status.StartedAt = nil
		}
		task.Status.Phase = trainingv1alpha1.PhaseStarting
		task.Status.Message = "Starting: waiting for remaining workers"
		if task.Status.StartingSince == nil {
			task.Status.StartingSince = timePtr(now)
		}
		return r.observeStartingRound(ctx, task, h, round, pods, now, delta)
	}
	failed, unknownWait := r.detectWorkerFailure(ctx, task, round, pods, now, delta)
	if failed != "" {
		return r.finishRound(ctx, task, round, now, failed, "", delta)
	}
	res := r.runningRequeueResult(ctx, task, h, pods, now, 0, unknownWait)
	if task.Status.DebugHoldUntil != nil {
		holdRem := max(task.Status.DebugHoldUntil.Sub(now), time.Second)
		if res.RequeueAfter == 0 || holdRem < res.RequeueAfter {
			res.RequeueAfter = holdRem
		}
	}
	return res
}

func (r *TrainTaskReconciler) observeRunningRound(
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
		return r.concludeRound(ctx, task, round, now, reason, delta)
	}
	if pfReason, pfSettle, isPreflight := r.evaluatePreflightFailure(task, h, round, pods, now, delta); isPreflight {
		if pfReason != "" {
			return r.finishRound(ctx, task, round, now, pfReason, "", delta)
		}
		if pfSettle > 0 {
			return ctrl.Result{RequeueAfter: pfSettle}
		}
	}
	failed, unknownWait := r.detectWorkerFailure(ctx, task, round, pods, now, delta)
	if failed != "" {
		return r.finishRound(ctx, task, round, now, failed, "", delta)
	}
	holdPod, holdWait := detectDebugHoldPod(task, pods, now)
	if holdPod != nil {
		res := r.enterDebugHolding(task, holdPod, now, delta)
		if unknownWait > 0 && (res.RequeueAfter == 0 || unknownWait < res.RequeueAfter) {
			res.RequeueAfter = unknownWait
		}
		return res
	}
	var dsEventDelay time.Duration
	if hasRoleDependencies(task) {
		var dsFailed string
		dsFailed, dsEventDelay = r.detectDownstreamStartupFailure(ctx, task, h, round, pods, now, delta)
		if dsFailed != "" {
			return r.finishRound(ctx, task, round, now, dsFailed, "", delta)
		}
	}
	res := r.runningRequeueResult(ctx, task, h, pods, now, dsEventDelay, unknownWait)
	if holdWait > 0 && (res.RequeueAfter == 0 || holdWait < res.RequeueAfter) {
		res.RequeueAfter = holdWait
	}
	return res
}

func hasAnyReadyRunningPod(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod) bool {
	for _, p := range pods {
		if isPodRestartRole(task, p) {
			continue
		}
		if p.Status.Phase == corev1.PodRunning && podReady(p) {
			return true
		}
	}
	return false
}

func podReadyFalseSince(p *corev1.Pod) time.Time {
	for _, cond := range p.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionFalse && !cond.LastTransitionTime.IsZero() {
			return cond.LastTransitionTime.Time
		}
	}
	return time.Time{}
}

func debugHoldAnchor(cs corev1.ContainerStatus, readyFalseSince time.Time) time.Time {
	anchor := cs.State.Running.StartedAt.Time
	if !readyFalseSince.IsZero() && (anchor.IsZero() || readyFalseSince.After(anchor)) {
		return readyFalseSince
	}
	return anchor
}

func detectDebugHoldPod(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod, now time.Time) (*corev1.Pod, time.Duration) {
	if task.Spec.Debug == nil || task.Spec.Debug.RetainOnFailureSeconds <= 0 {
		return nil, 0
	}
	var bestPod *corev1.Pod
	var minWait time.Duration
	for _, p := range pods {
		if p.Status.Phase != corev1.PodRunning || isPodRestartRole(task, p) {
			continue
		}
		if v, has := p.Annotations[render.DebugHoldAnnotation]; has && v != "true" {
			continue
		}
		readyFalseSince := podReadyFalseSince(p)
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name != render.NodeContainerName || cs.State.Running == nil || cs.Ready {
				continue
			}
			// Never mistake an in-progress startupProbe (readyCheck/preflight) for a debug-held failure.
			if cs.Started != nil && !*cs.Started {
				continue
			}
			if anchor := debugHoldAnchor(cs, readyFalseSince); !anchor.IsZero() {
				if age := now.Sub(anchor); age < 5*time.Second {
					wait := 5*time.Second - age
					if minWait == 0 || wait < minWait {
						minWait = wait
					}
					continue
				}
			} else if task.Status.Phase != trainingv1alpha1.PhaseRunning {
				continue
			}
			if bestPod == nil || p.Name < bestPod.Name {
				bestPod = p
			}
		}
	}
	if bestPod != nil {
		return bestPod, 0
	}
	return nil, minWait
}

func (r *TrainTaskReconciler) enterDebugHolding(
	task *trainingv1alpha1.TrainTask,
	holdPod *corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) ctrl.Result {
	retain := time.Duration(task.Spec.Debug.RetainOnFailureSeconds) * time.Second
	until := now.Add(retain)
	task.Status.Phase = trainingv1alpha1.PhaseDebugHolding
	task.Status.Reason = trainingv1alpha1.ReasonDebugHolding
	task.Status.DebugHoldUntil = timePtr(until)
	task.Status.Message = fmt.Sprintf(
		"DebugHolding: worker %s exited non-zero, retained until %s (set spec.debug.releaseToken to release early)",
		holdPod.Name, until.UTC().Format(time.RFC3339),
	)
	r.setCondition(task, trainingv1alpha1.ConditionDebugHolding, metav1.ConditionTrue, "RetainOnFailure",
		fmt.Sprintf("pod %s held for inspection until %s", holdPod.Name, until.UTC().Format(time.RFC3339)))
	r.setCondition(task, trainingv1alpha1.ConditionWorkersReady, metav1.ConditionFalse, "DebugHolding", "worker container held on failure")
	delta.deferEvent(corev1.EventTypeWarning, "DebugHolding",
		fmt.Sprintf("worker pod %s exited non-zero and is retained for %s", holdPod.Name, retain))
	res := ctrl.Result{RequeueAfter: retain}
	if limit := task.Spec.EffectiveMaxRuntimeSeconds(); limit > 0 {
		rem := time.Duration(max(limit-task.Status.LiveMeteredSeconds(now), 1)) * time.Second
		if rem < res.RequeueAfter {
			res.RequeueAfter = rem
		}
	}
	return res
}

func (r *TrainTaskReconciler) finishRound(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	now time.Time,
	reason string,
	preemptNote string,
	delta *roundMetricDelta,
) ctrl.Result {
	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)
	task.Status.DebugHoldUntil = nil
	meta.RemoveStatusCondition(&task.Status.Conditions, trainingv1alpha1.ConditionDebugHolding)

	if reason == trainingv1alpha1.ReasonSucceeded {
		task.Status.Phase = trainingv1alpha1.PhaseSucceeded
		task.Status.Reason = reason
		task.Status.Message = "Succeeded: all target workers exited cleanly"
		task.Status.CompletionTime = timePtr(now)
		task.Status.Endpoints = nil
		r.setCondition(task, trainingv1alpha1.ConditionWorkersReady, metav1.ConditionFalse, reason, "all target workers completed")
		delta.deferNetworkCleanup()
		delta.terminalTransition(trainingv1alpha1.PhaseSucceeded, reason)
		delta.deferEvent(corev1.EventTypeNormal, "Succeeded", "all target workers exited successfully")
		return r.maybeCleanupTTL(ctx, task, now, delta)
	}

	if reason == trainingv1alpha1.ReasonFastFailExitCode {
		msg := "Failed: worker exited with fast-fail exit code"
		if task.Status.LastFailureSummary != "" {
			msg = "Failed: fast-fail exit code: " + task.Status.LastFailureSummary
		}
		r.terminal(task, now, trainingv1alpha1.PhaseFailed, reason, msg, delta)
		task.Status.StartedRound = 0
		delta.deferDelete(round)
		delta.deferEvent(corev1.EventTypeWarning, "RoundFailed", fmt.Sprintf("round %d ended: %s", round.Round, reason))
		delta.deferEvent(corev1.EventTypeWarning, reason, msg)
		return r.maybeCleanupTTL(ctx, task, now, delta)
	}

	if reason == trainingv1alpha1.ReasonPreflightFailed &&
		task.Spec.Preflight != nil &&
		task.Spec.Preflight.EffectiveFailurePolicy() == trainingv1alpha1.PreflightFailurePolicyFailFast {
		msg := "Failed: preflight check failed (FailFast policy)"
		if task.Status.LastFailureSummary != "" {
			msg = "Failed: preflight check failed: " + task.Status.LastFailureSummary
		}
		r.terminal(task, now, trainingv1alpha1.PhaseFailed, reason, msg, delta)
		task.Status.StartedRound = 0
		delta.deferDelete(round)
		delta.deferEvent(corev1.EventTypeWarning, "RoundFailed", fmt.Sprintf("round %d ended: %s", round.Round, reason))
		delta.deferEvent(corev1.EventTypeWarning, reason, msg)
		return r.maybeCleanupTTL(ctx, task, now, delta)
	}

	var failureClassCount int32
	switch reason {
	case trainingv1alpha1.ReasonPreempted:
		task.Status.PreemptionCount++
		failureClassCount = task.Status.PreemptionCount
	case trainingv1alpha1.ReasonNodeFailure:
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
		terminalReason = trainingv1alpha1.ReasonPreemptionsExhausted
		r.terminal(task, now, trainingv1alpha1.PhaseInterrupted, terminalReason, "Interrupted: preemption budget exhausted", delta)
	case task.Status.NodeFailureCount > maxNodeFailures:
		terminalReason = trainingv1alpha1.ReasonNodeFailuresExhausted
		r.terminal(task, now, trainingv1alpha1.PhaseInterrupted, terminalReason, "Interrupted: node failure recovery budget exhausted", delta)
	case task.Status.RestartCount > maxRestarts:
		terminalReason = trainingv1alpha1.ReasonRestartsExhausted
		r.terminal(task, now, trainingv1alpha1.PhaseFailed, terminalReason, "Failed: automatic restart budget exhausted", delta)
	default:
		backoff := r.applyBackoffJitter(failureBackoff(failureClassCount))
		task.Status.Phase = trainingv1alpha1.PhaseRecovering
		task.Status.Reason = reason
		task.Status.Round = round.Round + 1
		task.Status.QueuedSince = nil
		task.Status.NextRoundAfter = timePtr(now.Add(backoff))
		task.Status.StartingStep = ""
		task.Status.StartingSince = nil
		task.Status.Endpoints = nil
		r.setCondition(task, trainingv1alpha1.ConditionWorkersReady, metav1.ConditionFalse, reason, "round ended; preparing next attempt")
		res = ctrl.Result{RequeueAfter: backoff}
	}

	task.Status.StartedRound = 0
	delta.deferDelete(round)
	if terminalReason != "" {
		res = r.maybeCleanupTTL(ctx, task, now, delta)
	}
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
	task *trainingv1alpha1.TrainTask,
	now time.Time,
	phase trainingv1alpha1.TrainTaskPhase,
	reason, message string,
	delta *roundMetricDelta,
) {
	task.Status.Phase = phase
	task.Status.Reason = reason
	task.Status.Message = message
	task.Status.CompletionTime = timePtr(now)
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
	task.Status.Endpoints = nil
	r.setCondition(task, trainingv1alpha1.ConditionWorkersReady, metav1.ConditionFalse, reason, message)
	delta.deferNetworkCleanup()
	delta.terminalTransition(phase, reason)
}

func (r *TrainTaskReconciler) endRun(
	task *trainingv1alpha1.TrainTask,
	now time.Time,
	reason string,
	delta *roundMetricDelta,
) {
	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)
	runID := task.Status.RunID
	if runID == 0 {
		runID = task.Spec.RunID
	}
	round := render.Round{RunID: runID, Round: max(task.Status.Round, 1)}
	task.Status.StartedRound = 0
	delta.deferDelete(round)
	delta.deferNetworkCleanup()
	task.Status.Phase = trainingv1alpha1.PhaseFailed
	task.Status.Reason = reason
	task.Status.Message = "Failed: maximum runtime limit exceeded"
	task.Status.CompletionTime = timePtr(now)
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
	task.Status.Endpoints = nil
	r.setCondition(task, trainingv1alpha1.ConditionWorkersReady, metav1.ConditionFalse, reason, task.Status.Message)
	meta.RemoveStatusCondition(&task.Status.Conditions, trainingv1alpha1.ConditionDebugHolding)
	delta.terminalTransition(trainingv1alpha1.PhaseFailed, reason)
	delta.deferEvent(corev1.EventTypeWarning, reason, task.Status.Message)
}

func (r *TrainTaskReconciler) stopRound(
	task *trainingv1alpha1.TrainTask,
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
	task.Status.Endpoints = nil
	task.Status.StartingStep = ""
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
}

func (r *TrainTaskReconciler) queueExpired(
	task *trainingv1alpha1.TrainTask,
	now time.Time,
	delta *roundMetricDelta,
) bool {
	timeout := time.Duration(task.Spec.EffectiveQueueTimeoutSeconds()) * time.Second
	if timeout <= 0 || task.Status.QueuedSince == nil || now.Sub(task.Status.QueuedSince.Time) <= timeout {
		return false
	}
	r.stopRound(task, now, trainingv1alpha1.ReasonQueueTimeout, delta)
	task.Status.Phase = trainingv1alpha1.PhaseInterrupted
	task.Status.Reason = trainingv1alpha1.ReasonQueueTimeout
	task.Status.Message = "Interrupted: queue wait timeout exceeded"
	task.Status.CompletionTime = timePtr(now)
	r.setAdmittedCondition(task, metav1.ConditionFalse, trainingv1alpha1.ReasonQueueTimeout, "queue timeout")
	r.setCondition(task, trainingv1alpha1.ConditionWorkersReady, metav1.ConditionFalse, trainingv1alpha1.ReasonQueueTimeout, "queue wait timeout exceeded")
	delta.terminalTransition(trainingv1alpha1.PhaseInterrupted, trainingv1alpha1.ReasonQueueTimeout)
	delta.deferEvent(corev1.EventTypeWarning, "QueueTimeout", "task waited longer than the queue timeout")
	return true
}

func (r *TrainTaskReconciler) concludeRound(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	now time.Time,
	reason string,
	delta *roundMetricDelta,
) ctrl.Result {
	if reason == trainingv1alpha1.ReasonMaxRuntimeExceeded {
		r.endRun(task, now, reason, delta)
		return r.maybeCleanupTTL(ctx, task, now, delta)
	}
	return r.finishRound(ctx, task, round, now, reason, "", delta)
}

func (r *TrainTaskReconciler) refreshWorkers(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod) {
	summary := &trainingv1alpha1.WorkerSummary{Total: int32(len(pods))}
	for i := range task.Status.Roles {
		task.Status.Roles[i].Pending = 0
		task.Status.Roles[i].Running = 0
		task.Status.Roles[i].Ready = 0
		task.Status.Roles[i].Succeeded = 0
		task.Status.Roles[i].Failed = 0
	}
	for _, p := range pods {
		ready := podReady(p)
		rs := findRoleStatus(task, p)
		switch p.Status.Phase {
		case corev1.PodPending:
			summary.Pending++
			if rs != nil {
				rs.Pending++
			}
		case corev1.PodRunning:
			summary.Running++
			if rs != nil {
				rs.Running++
			}
			if ready {
				summary.Ready++
				if rs != nil {
					rs.Ready++
				}
			}
		case corev1.PodSucceeded:
			summary.Succeeded++
			if rs != nil {
				rs.Succeeded++
			}
		case corev1.PodFailed:
			summary.Failed++
			if rs != nil {
				rs.Failed++
			}
		}
	}
	task.Status.WorkerSummary = summary
}

func findRoleStatus(task *trainingv1alpha1.TrainTask, p *corev1.Pod) *trainingv1alpha1.RoleStatus {
	roleName := p.Labels[render.RoleLabel]
	for i := range task.Status.Roles {
		if task.Status.Roles[i].Name == roleName {
			return &task.Status.Roles[i]
		}
	}
	if roleName == "" && len(task.Status.Roles) == 1 {
		return &task.Status.Roles[0]
	}
	return nil
}

type podIndexKey struct {
	role  string
	index string
}

func podKeyFor(p *corev1.Pod) podIndexKey {
	idx := p.Labels[batchv1.JobCompletionIndexAnnotation]
	if idx == "" {
		idx = p.Annotations[batchv1.JobCompletionIndexAnnotation]
	}
	if idx == "" {
		// Pods without a completion index label (e.g., synthetic tests) stay distinct by Name.
		idx = "name:" + p.Name
	}
	return podIndexKey{role: p.Labels[render.RoleLabel], index: idx}
}

func podIsNewer(candidate, existing *corev1.Pod) bool {
	if !candidate.CreationTimestamp.Equal(&existing.CreationTimestamp) {
		return candidate.CreationTimestamp.After(existing.CreationTimestamp.Time)
	}
	// Kubernetes CreationTimestamp has 1s granularity; under restartPolicy: Pod, prefer a live
	// or succeeded replacement pod over a failed attempt created in the same wall-clock second.
	candFailed := candidate.Status.Phase == corev1.PodFailed
	existFailed := existing.Status.Phase == corev1.PodFailed
	if candFailed != existFailed {
		return !candFailed
	}
	if candidate.UID != existing.UID {
		return candidate.UID > existing.UID
	}
	return candidate.Name > existing.Name
}

// latestPodsPerIndex deduplicates pods belonging to the same (role, completion-index)
// by keeping the newest attempt (used when a role has restartPolicy: Pod).
// The common case without duplicates returns pods unchanged with zero slice copies.
func latestPodsPerIndex(pods []*corev1.Pod) []*corev1.Pod {
	n := len(pods)
	if n <= 1 {
		return pods
	}
	if n <= 16 {
		hasDup := false
		for i := range n {
			ki := podKeyFor(pods[i])
			for j := i + 1; j < n; j++ {
				if ki == podKeyFor(pods[j]) {
					hasDup = true
					break
				}
			}
			if hasDup {
				break
			}
		}
		if !hasDup {
			return pods
		}
	}
	bestIdx := make(map[podIndexKey]int, n)
	hasDup := false
	for i := range n {
		k := podKeyFor(pods[i])
		if prev, ok := bestIdx[k]; ok {
			hasDup = true
			if podIsNewer(pods[i], pods[prev]) {
				bestIdx[k] = i
			}
		} else {
			bestIdx[k] = i
		}
	}
	if !hasDup {
		return pods
	}
	out := make([]*corev1.Pod, 0, len(bestIdx))
	for i := range n {
		if bestIdx[podKeyFor(pods[i])] == i {
			out = append(out, pods[i])
		}
	}
	return out
}

func anyPodSucceeded(pods []*corev1.Pod) bool {
	for _, p := range pods {
		if p.Status.Phase == corev1.PodSucceeded {
			return true
		}
	}
	return false
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == render.NodeContainerName && (!cs.Ready || (cs.Started != nil && !*cs.Started)) {
			return false
		}
	}
	return p.Status.Phase == corev1.PodRunning
}
