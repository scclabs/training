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
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

const (
	maxFailureSummaryLen    = 1024
	reasonJobCreationFailed = "JobCreationFailed"
	reasonFailedCreate      = "FailedCreate"
)

func (r *TrainTaskReconciler) updateStartingStep(task *trainingv1alpha1.TrainTask, pods []corev1.Pod) {
	step := trainingv1alpha1.StepAllocatingResources
	for i := range pods {
		p := &pods[i]
		switch p.Status.Phase {
		case corev1.PodPending:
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
	trainingv1alpha1.StepStartingContainers:  3,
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
	h roundJobSet,
	round render.Round,
	pods []corev1.Pod,
	wantWorkers int,
	now time.Time,
	delta *roundMetricDelta,
) string {
	// Inspect main containers, initContainers, native sidecars, and pod-level evictions/shutdowns.
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) {
			continue
		}
		if reason := classifyPodFailureReason(p, task, r, delta); reason != "" {
			return reason
		}
		for _, ics := range p.Status.InitContainerStatuses {
			if msg := waitingStartupError(ics); msg != "" {
				task.Status.LastFailureSummary = redactAndTruncate(msg)
				task.Status.Message = "Startup failed: " + task.Status.LastFailureSummary
				return trainingv1alpha1.ReasonStartupCheckFailed
			}
			if !isNativeSidecar(task, ics.Name) {
				if term := ics.State.Terminated; term != nil && term.ExitCode != 0 {
					msg := strings.TrimSpace(term.Message)
					if msg == "" {
						msg = fmt.Sprintf("init container %s exited with code %d on pod %s", ics.Name, term.ExitCode, p.Name)
					}
					task.Status.LastFailureSummary = redactAndTruncate(msg)
					task.Status.Message = "Startup failed: " + task.Status.LastFailureSummary
					return trainingv1alpha1.ReasonStartupCheckFailed
				}
			}
		}
		for _, cs := range p.Status.ContainerStatuses {
			if msg := waitingStartupError(cs); msg != "" {
				task.Status.LastFailureSummary = redactAndTruncate(msg)
				task.Status.Message = "Startup failed: " + task.Status.LastFailureSummary
				return trainingv1alpha1.ReasonStartupCheckFailed
			}
		}
	}

	// When fewer than wantWorkers Pods exist after admission (including single-role 0 Pods
	// or partial multi-role creation), inspect downstream JobSet/Job warning events lazily
	// via APIReader (zero Event informer cache) so policy/PSA/quota rejections surface
	// within seconds instead of waiting for the 15m startup timeout.
	if len(pods) < wantWorkers {
		if reason := r.detectJobCreationFailure(ctx, task, h, delta); reason != "" {
			return reason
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

func (r *TrainTaskReconciler) detectJobCreationFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	delta *roundMetricDelta,
) string {
	if r.APIReader == nil || h.name == "" {
		return ""
	}
	jobs, err := r.listJobSetJobs(ctx, task.Namespace, h.name)
	if err != nil {
		log.FromContext(ctx).V(1).Info("Failed to list JobSet child Jobs during startup diagnosis",
			"trainTask", task.Name, "jobSet", h.name, "error", err)
		return ""
	}

	expectedJobs := max(len(task.Spec.Roles), 1)
	var bestMsg string
	var bestTime time.Time
	if len(jobs) < expectedJobs {
		bestMsg, bestTime = r.latestWarningEvent(
			ctx, task.Namespace, "JobSet", h.name, h.uid,
			reasonJobCreationFailed, reasonFailedCreate,
		)
	}
	if bestMsg == "" {
		for i := range jobs {
			msg, ts := r.latestWarningEvent(
				ctx, task.Namespace, "Job", jobs[i].Name, jobs[i].UID,
				reasonFailedCreate,
			)
			if msg != "" && (bestMsg == "" || ts.After(bestTime)) {
				bestMsg, bestTime = msg, ts
			}
		}
	}
	if bestMsg == "" {
		return ""
	}

	redacted := redactAndTruncate(bestMsg)
	if isDeterministicCreationRejection(bestMsg) {
		task.Status.LastFailureSummary = redacted
		task.Status.Message = "Startup failed: " + redacted
		delta.deferEvent(corev1.EventTypeWarning, reasonJobCreationFailed, redacted)
		return trainingv1alpha1.ReasonStartupCheckFailed
	}

	prev := task.Status.LastFailureSummary
	task.Status.LastFailureSummary = redacted
	task.Status.Message = "Starting: waiting for job creation: " + redacted
	if prev != redacted {
		delta.deferEvent(corev1.EventTypeWarning, reasonJobCreationFailed, redacted)
	}
	return ""
}

func (r *TrainTaskReconciler) latestWarningEvent(
	ctx context.Context,
	namespace, kind, name string,
	uid types.UID,
	reasons ...string,
) (string, time.Time) {
	var list corev1.EventList
	if err := r.APIReader.List(ctx, &list,
		client.InNamespace(namespace),
		client.MatchingFields{
			"involvedObject.name": name,
			"involvedObject.kind": kind,
		},
	); err != nil {
		// Degrade silently on RBAC/API errors so startup observation never blocks.
		log.FromContext(ctx).V(1).Info("Skipped downstream creation event lookup",
			"kind", kind, "name", name, "error", err)
		return "", time.Time{}
	}
	var bestMsg string
	var bestTime time.Time
	for i := range list.Items {
		ev := &list.Items[i]
		if ev.Type != corev1.EventTypeWarning {
			continue
		}
		if uid != "" && ev.InvolvedObject.UID != "" && ev.InvolvedObject.UID != uid {
			continue
		}
		if !slices.Contains(reasons, ev.Reason) {
			continue
		}
		msg := strings.TrimSpace(ev.Message)
		if msg == "" {
			continue
		}
		ts := eventTimestamp(ev)
		if bestMsg == "" || ts.After(bestTime) {
			bestMsg, bestTime = msg, ts
		}
	}
	return bestMsg, bestTime
}

func eventTimestamp(ev *corev1.Event) time.Time {
	if ev.Series != nil && !ev.Series.LastObservedTime.IsZero() {
		return ev.Series.LastObservedTime.Time
	}
	if !ev.LastTimestamp.IsZero() {
		return ev.LastTimestamp.Time
	}
	if !ev.EventTime.IsZero() {
		return ev.EventTime.Time
	}
	return ev.CreationTimestamp.Time
}

var (
	transientCreationErrorTokens = []string{
		"exceeded quota",
		"quota",
		"too many requests",
		"rate limit",
		"timeout",
		"timed out",
		"deadline exceeded",
		"connection refused",
		"server is currently unable",
		"etcd",
		"try again",
		"conflict",
	}
	deterministicCreationErrorTokens = []string{
		"is forbidden",
		"denied the request",
		"validatingadmissionpolicy",
		"admission webhook",
		"violates podsecurity",
		"is invalid",
		"unauthorized",
	}
)

// isDeterministicCreationRejection distinguishes permanent admission/policy/PSA
// rejections from transient quota or API errors that may clear on retry.
func isDeterministicCreationRejection(msg string) bool {
	lower := strings.ToLower(msg)
	for _, tok := range transientCreationErrorTokens {
		if strings.Contains(lower, tok) {
			return false
		}
	}
	for _, tok := range deterministicCreationErrorTokens {
		if strings.Contains(lower, tok) {
			return true
		}
	}
	return false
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

func redactAndTruncate(msg string) string {
	return truncateSummary(naming.RedactSecrets(msg))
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
	// Preserve Evicted/NodeShutdown budget classification even when JobSet transitions to Failed
	// faster than the Pod watch triggers detectWorkerFailure.
	for i := range pods {
		if classified := classifyPodFailureReason(&pods[i], task, r, delta); classified != "" {
			return classified
		}
	}
	summary, firstNode := extractFirstFailure(pods)
	if summary != "" {
		task.Status.LastFailureSummary = summary
	}
	if r.excludeUnhealthyPodNodes(ctx, task, pods, now, delta) {
		return trainingv1alpha1.ReasonNodeFailure
	}
	if firstNode != "" && isSuspectedHardwareOrCommFault(summary) {
		r.excludeNode(task, firstNode, delta)
		r.reportSuspectedNode(ctx, task, round, firstNode, "training", "SuspectedHardwareOrCommFault", summary)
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
		if classified := classifyPodFailureReason(p, task, r, delta); classified != "" {
			return classified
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
	if hasExitFailure {
		redacted, firstNode = extractFirstFailure(pods)
		if redacted != "" {
			task.Status.LastFailureSummary = redacted
		}
	}

	if r.excludeUnhealthyPodNodes(ctx, task, pods, now, delta) {
		return trainingv1alpha1.ReasonNodeFailure
	}
	if hasExitFailure {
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
	return redactAndTruncate(best), bestNode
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
