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
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

const maxFailureSummaryLen = 1024

func (r *TrainTaskReconciler) updateStartingStep(task *trainingv1alpha1.TrainTask, pods []corev1.Pod) {
	step := trainingv1alpha1.StepAllocatingResources
	for i := range pods {
		p := &pods[i]
		switch p.Status.Phase {
		case corev1.PodPending:
			for _, ics := range p.Status.InitContainerStatuses {
				if ics.Name == render.PreflightContainerName && (ics.State.Running != nil || ics.State.Waiting != nil) {
					step = laterStep(step, trainingv1alpha1.StepPreflightCheck)
				}
			}
			for _, cs := range p.Status.ContainerStatuses {
				if cs.State.Waiting == nil {
					continue
				}
				reason := cs.State.Waiting.Reason
				switch {
				case reason == "ContainerCreating",
					reason == "CreateContainerConfigError",
					reason == "CreateContainerError":
					step = laterStep(step, trainingv1alpha1.StepMountingStorage)
				case strings.Contains(reason, "ImagePull") || reason == "ErrImagePull":
					step = laterStep(step, trainingv1alpha1.StepPullingImage)
				default:
					step = laterStep(step, trainingv1alpha1.StepStartingContainers)
				}
			}
			for _, cond := range p.Status.Conditions {
				if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse &&
					cond.Reason == corev1.PodReasonUnschedulable {
					step = trainingv1alpha1.StepAllocatingResources
				}
			}
		case corev1.PodRunning:
			step = laterStep(step, trainingv1alpha1.StepStartingContainers)
		}
	}
	task.Status.StartingStep = step
	task.Status.Message = fmt.Sprintf("Starting: %s", step)
}

var startingStepOrder = map[string]int{
	trainingv1alpha1.StepAllocatingResources: 0,
	trainingv1alpha1.StepMountingStorage:     1,
	trainingv1alpha1.StepPullingImage:        2,
	trainingv1alpha1.StepPreflightCheck:      3,
	trainingv1alpha1.StepStartingContainers:  4,
}

func laterStep(cur, next string) string {
	if startingStepOrder[next] > startingStepOrder[cur] {
		return next
	}
	return cur
}

func (r *TrainTaskReconciler) detectStartupFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) string {
	// 1. Preflight failures (either dedicated initContainer or main-container preflight gate)
	// are attributed to infrastructure (NodeFailure).
	if reason := r.detectPreflightFailure(ctx, task, round, pods, delta); reason != "" {
		return reason
	}

	// 2. Inspect main containers, initContainers, and native sidecars for image/config/exit failures.
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) {
			continue
		}
		for _, ics := range p.Status.InitContainerStatuses {
			if msg := waitingStartupError(ics); msg != "" {
				task.Status.LastFailureSummary = naming.RedactSecrets(truncateSummary(msg))
				task.Status.Message = "Startup failed: " + task.Status.LastFailureSummary
				return trainingv1alpha1.ReasonStartupCheckFailed
			}
			if ics.Name != render.PreflightContainerName && !isNativeSidecar(task, ics.Name) {
				if term := ics.State.Terminated; term != nil && term.ExitCode != 0 {
					msg := strings.TrimSpace(term.Message)
					if msg == "" {
						msg = fmt.Sprintf("init container %s exited with code %d on pod %s", ics.Name, term.ExitCode, p.Name)
					}
					task.Status.LastFailureSummary = naming.RedactSecrets(truncateSummary(msg))
					task.Status.Message = "Startup failed: " + task.Status.LastFailureSummary
					return trainingv1alpha1.ReasonStartupCheckFailed
				}
			}
		}
		for _, cs := range p.Status.ContainerStatuses {
			if msg := waitingStartupError(cs); msg != "" {
				task.Status.LastFailureSummary = naming.RedactSecrets(truncateSummary(msg))
				task.Status.Message = "Startup failed: " + task.Status.LastFailureSummary
				return trainingv1alpha1.ReasonStartupCheckFailed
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
				r.reportSuspectedNode(ctx, task, round, pods[i].Spec.NodeName,
					"training", "StartupTimeout", "worker pod failed to become Ready within startup timeout")
			}
		}
		return trainingv1alpha1.ReasonStartupCheckFailed
	}
	return ""
}

func waitingStartupError(cs corev1.ContainerStatus) string {
	if cs.State.Waiting == nil {
		return ""
	}
	switch cs.State.Waiting.Reason {
	case "ImagePullBackOff", "ErrImagePull", "InvalidImageName", "CreateContainerConfigError":
		if cs.State.Waiting.Message != "" {
			return cs.State.Waiting.Message
		}
		return fmt.Sprintf("container %s failed with %s", cs.Name, cs.State.Waiting.Reason)
	}
	return ""
}

func isNativeSidecar(task *trainingv1alpha1.TrainTask, containerName string) bool {
	for i := range task.Spec.Sidecars {
		if task.Spec.Sidecars[i].Name == containerName {
			return true
		}
	}
	return false
}

func mainContainerSucceeded(p *corev1.Pod) bool {
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == render.NodeContainerName && cs.State.Terminated != nil && cs.State.Terminated.ExitCode == 0 {
			return true
		}
	}
	return false
}

func (r *TrainTaskReconciler) enrichTerminalFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	reason string,
	delta *roundMetricDelta,
) string {
	if reason != trainingv1alpha1.ReasonExitCode {
		return reason
	}
	if task.Spec.PreflightCheck != nil && task.Spec.PreflightCheck.Enabled {
		if msg, node, ok := extractMainPreflightFailure(pods); ok {
			return r.recordPreflightFailure(ctx, task, round, node, msg, delta)
		}
	}
	summary, firstNode := extractFirstFailure(pods)
	redacted := naming.RedactSecrets(summary)
	if redacted != "" {
		task.Status.LastFailureSummary = redacted
	}
	if r.excludeUnhealthyPodNodes(ctx, task, pods, now, delta) {
		return trainingv1alpha1.ReasonNodeFailure
	}
	if firstNode != "" && isSuspectedHardwareOrCommFault(redacted) {
		r.excludeNode(task, firstNode, delta)
		r.reportSuspectedNode(ctx, task, round, firstNode, "training", "SuspectedHardwareOrCommFault", redacted)
	}
	return reason
}

func (r *TrainTaskReconciler) detectWorkerFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) string {
	var hasExitFailure bool
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodFailed {
			if p.Status.Reason == "Evicted" {
				return trainingv1alpha1.ReasonPreempted
			}
			if p.Status.Reason == "NodeAffinity" || p.Status.Reason == "Shutdown" || p.Status.Reason == "NodeShutdown" {
				if p.Spec.NodeName != "" {
					r.excludeNode(task, p.Spec.NodeName, delta)
				}
				return trainingv1alpha1.ReasonNodeFailure
			}
			hasExitFailure = true
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
				hasExitFailure = true
			}
		}
	}

	var redacted, firstNode string
	if hasExitFailure {
		summary, node := extractFirstFailure(pods)
		firstNode = node
		redacted = naming.RedactSecrets(summary)
		if redacted != "" {
			task.Status.LastFailureSummary = redacted
		}
	}

	if r.excludeUnhealthyPodNodes(ctx, task, pods, now, delta) {
		return trainingv1alpha1.ReasonNodeFailure
	}
	if hasExitFailure {
		if task.Spec.PreflightCheck != nil && task.Spec.PreflightCheck.Enabled {
			if msg, node, ok := extractMainPreflightFailure(pods); ok {
				return r.recordPreflightFailure(ctx, task, round, node, msg, delta)
			}
		}
		if firstNode != "" && isSuspectedHardwareOrCommFault(redacted) {
			r.excludeNode(task, firstNode, delta)
			r.reportSuspectedNode(ctx, task, round, firstNode, "training", "SuspectedHardwareOrCommFault", redacted)
		}
		return trainingv1alpha1.ReasonExitCode
	}

	// Under CompletionPolicy: Leader, JobSet terminates follower pods immediately after the
	// leader role exits 0. Never misclassify that normal shutdown as a Preemption.
	if task.Spec.CompletionPolicy == trainingv1alpha1.CompletionPolicyLeader && leaderRoleSucceeded(task, pods) {
		return ""
	}

	for i := range pods {
		if pods[i].DeletionTimestamp != nil {
			return trainingv1alpha1.ReasonPreempted
		}
	}
	return ""
}

func leaderRoleSucceeded(task *trainingv1alpha1.TrainTask, pods []corev1.Pod) bool {
	leaderRole := render.DefaultRoleName
	if len(task.Spec.Roles) > 0 {
		leaderRole = task.Spec.Roles[0].Name
	}
	var leaderCount, succeeded int
	for i := range pods {
		p := &pods[i]
		role := p.Labels[render.RoleLabel]
		if role == "" {
			role = render.DefaultRoleName
		}
		if role != leaderRole {
			continue
		}
		leaderCount++
		if p.Status.Phase == corev1.PodSucceeded {
			succeeded++
			continue
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name == render.NodeContainerName && cs.State.Terminated != nil && cs.State.Terminated.ExitCode == 0 {
				succeeded++
				break
			}
		}
	}
	return leaderCount > 0 && succeeded == leaderCount
}

func (r *TrainTaskReconciler) detectPreflightFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	pods []corev1.Pod,
	delta *roundMetricDelta,
) string {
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
				return r.recordPreflightFailure(ctx, task, round, p.Spec.NodeName, msg, delta)
			}
		}
	}
	if task.Spec.PreflightCheck != nil && task.Spec.PreflightCheck.Enabled {
		if msg, node, ok := extractMainPreflightFailure(pods); ok {
			return r.recordPreflightFailure(ctx, task, round, node, msg, delta)
		}
	}
	return ""
}

func (r *TrainTaskReconciler) recordPreflightFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	nodeName, msg string,
	delta *roundMetricDelta,
) string {
	redacted := naming.RedactSecrets(truncateSummary(msg))
	task.Status.LastFailureSummary = redacted
	task.Status.Message = "Preflight failed: " + redacted
	if nodeName != "" {
		r.excludeNode(task, nodeName, delta)
		r.reportSuspectedNode(ctx, task, round, nodeName,
			"training", "PreflightCheckFailed", redacted)
	}
	return trainingv1alpha1.ReasonPreflightFailed
}

// extractMainPreflightFailure detects preflight gate failures emitted from the main
// worker container when hardware preflight runs in-container instead of an initContainer.
func extractMainPreflightFailure(pods []corev1.Pod) (string, string, bool) {
	var (
		bestMsg  string
		bestNode string
		bestTime time.Time
		found    bool
	)
	for i := range pods {
		for _, cs := range pods[i].Status.ContainerStatuses {
			if cs.Name != render.NodeContainerName {
				continue
			}
			term := cs.State.Terminated
			if term == nil || term.ExitCode == 0 {
				continue
			}
			idx := strings.Index(term.Message, render.PreflightFailureMarker)
			if idx < 0 {
				continue
			}
			msg := strings.TrimSpace(term.Message[idx+len(render.PreflightFailureMarker):])
			if msg == "" {
				msg = fmt.Sprintf("preflight check exited with code %d on pod %s", term.ExitCode, pods[i].Name)
			}
			finished := term.FinishedAt.Time
			if found && (finished.IsZero() || (!bestTime.IsZero() && !finished.Before(bestTime))) {
				continue
			}
			bestMsg, bestNode, bestTime, found = msg, pods[i].Spec.NodeName, finished, true
		}
	}
	return bestMsg, bestNode, found
}

// extractFirstFailure locks onto the container that failed earliest in the round,
// preserving its hosting node even when termination-log is empty.
func extractFirstFailure(pods []corev1.Pod) (string, string) {
	var (
		best     string
		bestNode string
		bestTime time.Time
		found    bool
	)
	for i := range pods {
		for _, cs := range pods[i].Status.ContainerStatuses {
			term := cs.State.Terminated
			if term == nil {
				continue
			}
			if term.ExitCode == 0 && pods[i].Status.Phase != corev1.PodFailed {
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
			if found && (finished.IsZero() || (!bestTime.IsZero() && !finished.Before(bestTime))) {
				continue
			}
			best, bestNode, bestTime, found = msg, pods[i].Spec.NodeName, finished, true
		}
	}
	return truncateSummary(best), bestNode
}

// greyFaultPatterns require hardware/collective error context to avoid false
// positives on ordinary user Python stack traces (e.g. "maxid" or "nccl_utils.py").
var greyFaultPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\bxid[\s:=#]*\d+\b`),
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
func isSuspectedHardwareOrCommFault(summary string) bool {
	if summary == "" {
		return false
	}
	for _, re := range greyFaultPatterns {
		if re.MatchString(summary) {
			return true
		}
	}
	return false
}

func truncateSummary(msg string) string {
	if len(msg) <= maxFailureSummaryLen {
		return msg
	}
	cut := len(msg) - maxFailureSummaryLen
	for cut < len(msg) && !utf8.RuneStart(msg[cut]) {
		cut++
	}
	msg = msg[cut:]
	if idx := strings.IndexByte(msg, '\n'); idx >= 0 && idx < len(msg)-1 {
		msg = msg[idx+1:]
	}
	return "..." + msg
}
