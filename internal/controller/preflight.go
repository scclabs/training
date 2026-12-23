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
	"time"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/diagnosis"
	"github.com/scclabs/training/internal/render"
)

func (r *TrainTaskReconciler) preflightSettleDuration() time.Duration {
	if r.PreflightSettleDuration < 0 {
		return 0
	}
	if r.PreflightSettleDuration > 0 {
		return r.PreflightSettleDuration
	}
	return diagnosis.DefaultPreflightSettleWindow
}

// evaluatePreflightFailure inspects round pods for structured preflight failures,
// enforces the aggregation settle window and majority anti-poisoning bounds,
// isolates confirmed minority faulty nodes, and returns the round end reason.
func (r *TrainTaskReconciler) evaluatePreflightFailure(
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	round render.Round,
	pods []*corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) (reason string, settleWait time.Duration, isPreflight bool) {
	groupOf := func(p *corev1.Pod) (string, int) {
		if role := podRoleSpec(task, p); role != nil {
			return role.Name, int(max(role.Replicas, 1))
		}
		return "", 1
	}

	res := diagnosis.EvaluatePreflightFailures(diagnosis.PreflightEvalInput{
		Pods:         pods,
		WorkloadDone: h.done,
		Now:          now,
		SettleWindow: r.preflightSettleDuration(),
		ContainerNameOf: func(_ *corev1.Pod) string {
			return render.NodeContainerName
		},
		SkipPod: func(p *corev1.Pod) bool {
			return !h.done && isPodRestartRole(task, p)
		},
		GroupOf:            groupOf,
		SuspectIndex:       diagnosis.BuildSuspectIndex(h.name, pods, groupOf),
		ExtraFaultPatterns: r.ExtraNodeFaultPatterns,
	})
	if !res.HasFailures {
		return "", 0, false
	}
	if res.SettleWait > 0 {
		return "", res.SettleWait, true
	}

	task.Status.LastFailureSummary = res.Summary
	task.Status.Message = "Preflight failed: " + res.Summary

	isFailFastPolicy := task.Spec.Preflight != nil &&
		task.Spec.Preflight.EffectiveFailurePolicy() == trainingv1alpha1.PreflightFailurePolicyFailFast

	delta.preflightResult("failed", res.Primary.Failure.Class)

	if res.ShouldIsolate {
		for _, nodeName := range res.SuspectNodes {
			r.reportSuspectedNode(task, round, nodeName, "training", res.EventReason, res.Summary, delta)
			if !isFailFastPolicy {
				r.excludeNode(task, nodeName, delta)
			}
		}
		if isFailFastPolicy {
			return trainingv1alpha1.ReasonPreflightFailed, 0, true
		}
		return trainingv1alpha1.ReasonNodeFailure, 0, true
	}

	if isFailFastPolicy {
		return trainingv1alpha1.ReasonPreflightFailed, 0, true
	}
	if isFastFailExitCode(task, res.Primary.Failure.ExitCode, res.Primary.Failure.ExitCode != 0) {
		return trainingv1alpha1.ReasonFastFailExitCode, 0, true
	}
	return trainingv1alpha1.ReasonPreflightFailed, 0, true
}
