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
	"time"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

const maxFailureSummaryLen = 1024

func classifyPodFailureReason(
	p *corev1.Pod,
	task *trainingv1alpha1.TrainTask,
	r *TrainTaskReconciler,
	delta *roundMetricDelta,
) string {
	if p.Status.Phase != corev1.PodFailed {
		return ""
	}
	switch p.Status.Reason {
	case "Evicted":
		return trainingv1alpha1.ReasonPreempted
	case "NodeAffinity", "Shutdown", "NodeShutdown":
		if p.Spec.NodeName != "" {
			r.excludeNode(task, p.Spec.NodeName, delta)
		}
		return trainingv1alpha1.ReasonNodeFailure
	}
	return ""
}

func isFastFailExitCode(task *trainingv1alpha1.TrainTask, exitCode int32, hasExitCode bool) bool {
	if !hasExitCode || len(task.Spec.FaultTolerance.FastFailExitCodes) == 0 {
		return false
	}
	return slices.Contains(task.Spec.FaultTolerance.FastFailExitCodes, exitCode)
}

func (r *TrainTaskReconciler) enrichTerminalFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	pods []*corev1.Pod,
	now time.Time,
	reason string,
	delta *roundMetricDelta,
) string {
	if reason != trainingv1alpha1.ReasonExitCode {
		return reason
	}
	// Preserve Evicted/NodeShutdown budget classification even when JobSet transitions to Failed
	// faster than the Pod watch triggers detectWorkerFailure.
	for _, p := range pods {
		if classified := classifyPodFailureReason(p, task, r, delta); classified != "" {
			return classified
		}
	}
	summary, firstNode, exitCode, hasExitCode := extractFirstFailure(pods, nil)
	if summary != "" {
		task.Status.LastFailureSummary = summary
	}
	if unhealthy, _ := r.excludeUnhealthyPodNodes(ctx, task, pods, now, false, delta); unhealthy {
		return trainingv1alpha1.ReasonNodeFailure
	}
	if firstNode != "" && r.isSuspectedHardwareOrCommFault(summary) {
		r.excludeNode(task, firstNode, delta)
		r.reportSuspectedNode(task, round, firstNode, "training", "SuspectedHardwareOrCommFault", summary, delta)
		return trainingv1alpha1.ReasonNodeFailure
	}
	if isFastFailExitCode(task, exitCode, hasExitCode) {
		return trainingv1alpha1.ReasonFastFailExitCode
	}
	return reason
}

func (r *TrainTaskReconciler) detectWorkerFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	pods []*corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) (string, time.Duration) {
	var hasExitFailure bool
	for _, p := range pods {
		if classified := classifyPodFailureReason(p, task, r, delta); classified != "" {
			return classified, 0
		}
		// Roles with restartPolicy: Pod self-heal via child Job backoffLimit; never abort the
		// round on a transient PodFailed before Job controller creates the replacement pod.
		if isPodRestartRole(task, p) {
			continue
		}
		if p.Status.Phase == corev1.PodFailed {
			hasExitFailure = true
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
				hasExitFailure = true
			}
		}
	}

	var redacted, firstNode string
	var exitCode int32
	var hasExitCode bool
	if hasExitFailure {
		redacted, firstNode, exitCode, hasExitCode = extractFirstFailure(pods, func(p *corev1.Pod) bool {
			return !isPodRestartRole(task, p)
		})
		if redacted != "" {
			task.Status.LastFailureSummary = redacted
		}
	}

	unhealthy, unknownWait := r.excludeUnhealthyPodNodes(ctx, task, pods, now, !hasExitFailure, delta)
	if unhealthy {
		return trainingv1alpha1.ReasonNodeFailure, 0
	}
	if hasExitFailure {
		if firstNode != "" && r.isSuspectedHardwareOrCommFault(redacted) {
			r.excludeNode(task, firstNode, delta)
			r.reportSuspectedNode(task, round, firstNode, "training", "SuspectedHardwareOrCommFault", redacted, delta)
			return trainingv1alpha1.ReasonNodeFailure, 0
		}
		if isFastFailExitCode(task, exitCode, hasExitCode) {
			return trainingv1alpha1.ReasonFastFailExitCode, 0
		}
		return trainingv1alpha1.ReasonExitCode, 0
	}

	// Once SuccessPolicy is satisfied, JobSet terminates remaining/non-target pods immediately.
	// Never misclassify that normal cleanup as a Preemption.
	if successPolicySatisfied(task, pods) {
		return "", 0
	}

	for _, p := range pods {
		if p.DeletionTimestamp != nil && !isPodRestartRole(task, p) {
			return trainingv1alpha1.ReasonPreempted, 0
		}
	}
	return "", unknownWait
}

func successPolicySatisfied(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod) bool {
	if len(task.Spec.Roles) == 0 {
		return false
	}
	op := trainingv1alpha1.SuccessPolicyOperatorAll
	var targets []string
	if sp := task.Spec.SuccessPolicy; sp != nil {
		if sp.Operator == trainingv1alpha1.SuccessPolicyOperatorAny {
			op = trainingv1alpha1.SuccessPolicyOperatorAny
		}
		if len(sp.TargetRoles) > 0 {
			targets = sp.TargetRoles
		}
	}
	if len(targets) == 0 {
		targets = make([]string, 0, len(task.Spec.Roles))
		for i := range task.Spec.Roles {
			targets = append(targets, task.Spec.Roles[i].Name)
		}
	}
	if op == trainingv1alpha1.SuccessPolicyOperatorAny {
		for _, name := range targets {
			if roleSucceeded(task, pods, name) {
				return true
			}
		}
		return false
	}
	for _, name := range targets {
		if !roleSucceeded(task, pods, name) {
			return false
		}
	}
	return len(targets) > 0
}

// extractFirstFailure locks onto the container that failed earliest in the round
// (breaking timestamp ties deterministically by Pod name), preserving its hosting
// node and exit code even when termination-log is empty.
func extractFirstFailure(
	pods []*corev1.Pod,
	include func(*corev1.Pod) bool,
) (string, string, int32, bool) {
	var (
		best       string
		bestReason string
		bestNode   string
		bestPod    string
		bestCode   int32
		bestTime   time.Time
		found      bool
		hasCode    bool
	)
	for _, p := range pods {
		if include != nil && !include(p) {
			continue
		}
		for _, cs := range p.Status.ContainerStatuses {
			term := cs.State.Terminated
			if term == nil {
				continue
			}
			if term.ExitCode == 0 && p.Status.Phase != corev1.PodFailed {
				continue
			}
			msg := strings.TrimSpace(term.Message)
			if msg == "" {
				if term.Reason != "" {
					msg = fmt.Sprintf("container %s terminated (%s, exit code %d)", cs.Name, term.Reason, term.ExitCode)
				} else {
					msg = fmt.Sprintf("container %s exited with code %d", cs.Name, term.ExitCode)
				}
			}
			finished := term.FinishedAt.Time
			if found {
				switch {
				case finished.IsZero() && bestTime.IsZero():
					if p.Name >= bestPod {
						continue
					}
				case finished.IsZero():
					continue
				case !bestTime.IsZero() && finished.After(bestTime):
					continue
				case !bestTime.IsZero() && finished.Equal(bestTime) && p.Name >= bestPod:
					continue
				}
			}
			best, bestReason, bestNode, bestPod, bestCode, bestTime, found =
				msg, term.Reason, p.Spec.NodeName, p.Name, term.ExitCode, finished, true
			hasCode = term.ExitCode != 0
		}
	}
	summary := naming.RedactAndTruncateTail(best, maxFailureSummaryLen)
	if bestReason == "OOMKilled" && summary != "" && !strings.Contains(strings.ToLower(summary), "oomkilled") {
		prefix := fmt.Sprintf("OOMKilled (exit code %d): ", bestCode)
		if len(prefix)+len(summary) > maxFailureSummaryLen {
			summary = naming.TruncateTailUTF8(summary, max(maxFailureSummaryLen-len(prefix)-3, 1))
		}
		summary = prefix + summary
	}
	return summary, bestNode, bestCode, hasCode
}

// greyFaultPatterns require hardware/collective error context to avoid false
// positives on ordinary user Python stack traces (e.g. "maxid" or "nccl_utils.py").
var greyFaultPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\bxid(?:\s*\([^)]{1,32}\))?[\s:=#]*\d+\b`),
	regexp.MustCompile(`(?i)\bnccl\b.*(?:error|unhandled|timeout|watchdog|remote|system error|internal error|failure|fault)`),
	regexp.MustCompile(`(?i)\b(?:watchdog|flight recorder)\b.*(?:timeout|nccl|rccl|hccl|collective)`),
	regexp.MustCompile(`(?i)\b(?:ecc error|uncorrectable.*ecc|ecc.*uncorrectable|uncorrectable.*error|hbm ecc)\b`),
	regexp.MustCompile(`(?i)\bcuda error:\s*(?:hardware|ecc|illegal|uncorrectable|unknown|launch failure|devices-busy)`),
	regexp.MustCompile(`(?i)\b(?:ibv_[a-z0-9_]+|mlx5_[a-z0-9_]*)\b.*(?:fail|err|timeout|fatal|local protection|retry exceeded)`),
	regexp.MustCompile(`(?i)\brdma\b.*(?:error|fail|timeout|disconnect|broken|fatal|retry exceeded)`),
	regexp.MustCompile(`(?i)\brccl\b.*(?:error|timeout|watchdog|fail)`),
	regexp.MustCompile(`(?i)\b(?:hip error|gpu reset|aicore error)\b`),
	regexp.MustCompile(`(?i)\bhccl\b.*(?:error|timeout|fail|abort)`),
}

// isSuspectedHardwareOrCommFault reports whether summary contains contextual
// hardware or collective transport failure evidence warranting node isolation.
func (r *TrainTaskReconciler) isSuspectedHardwareOrCommFault(summary string) bool {
	if summary == "" {
		return false
	}
	for _, re := range greyFaultPatterns {
		if re.MatchString(summary) {
			return true
		}
	}
	for _, re := range r.ExtraNodeFaultPatterns {
		if re != nil && re.MatchString(summary) {
			return true
		}
	}
	return false
}
