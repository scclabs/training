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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/core"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/naming"
)

const maxFailureSummaryLen = 1024

// NodeConditionRule matches a NodeCondition that marks a node unhealthy.
type NodeConditionRule struct {
	Type            corev1.NodeConditionType
	UnhealthyStatus corev1.ConditionStatus
}

// NodeTaintRule matches a Node taint that marks a node unhealthy/quarantined.
type NodeTaintRule struct {
	Key      string
	Value    string
	HasValue bool
}

// ParseNodeConditionRules parses flag entries into NodeConditionRules.
func ParseNodeConditionRules(entries []string) ([]NodeConditionRule, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	rules := make([]NodeConditionRule, 0, len(entries))
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		condType, statusStr, hasEq := strings.Cut(s, "=")
		condType = strings.TrimSpace(condType)
		if condType == "" {
			return nil, fmt.Errorf("node condition rule %q has an empty type", raw)
		}
		status := corev1.ConditionTrue
		if hasEq {
			switch strings.ToLower(strings.TrimSpace(statusStr)) {
			case "true":
				status = corev1.ConditionTrue
			case "false":
				status = corev1.ConditionFalse
			case "unknown":
				status = corev1.ConditionUnknown
			default:
				return nil, fmt.Errorf("node condition rule %q: status must be True, False or Unknown", raw)
			}
		}
		rules = append(rules, NodeConditionRule{
			Type:            corev1.NodeConditionType(condType),
			UnhealthyStatus: status,
		})
	}
	return rules, nil
}

// ParseNodeTaintRules parses flag entries into NodeTaintRules.
func ParseNodeTaintRules(entries []string) ([]NodeTaintRule, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	rules := make([]NodeTaintRule, 0, len(entries))
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		key, val, hasEq := strings.Cut(s, "=")
		key = strings.TrimSpace(key)
		if key == "" {
			return nil, fmt.Errorf("node taint rule %q has an empty key", raw)
		}
		rules = append(rules, NodeTaintRule{
			Key:      key,
			Value:    strings.TrimSpace(val),
			HasValue: hasEq,
		})
	}
	return rules, nil
}

func (r *TrainTaskReconciler) isNodeUnhealthy(n *corev1.Node, now time.Time) bool {
	if nodeUnhealthy(n, now) {
		return true
	}
	for _, rule := range r.UnhealthyNodeConditions {
		for _, c := range n.Status.Conditions {
			if c.Type == rule.Type && c.Status == rule.UnhealthyStatus {
				return true
			}
		}
	}
	for _, rule := range r.UnhealthyNodeTaints {
		for _, t := range n.Spec.Taints {
			if t.Key == rule.Key && (!rule.HasValue || t.Value == rule.Value) {
				return true
			}
		}
	}
	return false
}

func (r *TrainTaskReconciler) nodeHealthTransitionPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			n, ok := e.Object.(*corev1.Node)
			return ok && r.isNodeUnhealthy(n, r.now())
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return false
			}
			now := r.now()
			return !r.isNodeUnhealthy(oldNode, now) && r.isNodeUnhealthy(newNode, now)
		},
		DeleteFunc:  func(_ event.DeleteEvent) bool { return true },
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

func (r *TrainTaskReconciler) mapNodeToTasks(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.listTasksOnNode(ctx, obj.GetName())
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
				case reason == "ContainerCreating",
					reason == "CreateContainerConfigError",
					reason == "CreateContainerError":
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

func (r *TrainTaskReconciler) detectStartupFailure(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) string {
	// 1. Preflight init container failures are attributed to infrastructure (NodeFailure).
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
					r.reportSuspectedNode(ctx, task, round, p.Spec.NodeName,
						"trainjob", "PreflightCheckFailed", redacted)
				}
				return trainjobv1alpha1.ReasonPreflightFailed
			}
		}
	}

	// 2. Inspect both main containers and init/native-sidecar containers for image/config/exit failures
	// so misconfigured initContainers or sidecars fail fast instead of hanging 15m and blaming healthy nodes.
	// Native sidecars (restartPolicy=Always) receive SIGTERM (exit 143/137) during normal pod teardown
	// after the main container exits 0, so only non-sidecar init containers treat non-zero exit as fatal.
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) {
			continue
		}
		for _, ics := range p.Status.InitContainerStatuses {
			if msg := waitingStartupError(ics); msg != "" {
				task.Status.LastFailureSummary = naming.RedactSecrets(truncateSummary(msg))
				task.Status.Message = "启动失败：" + task.Status.LastFailureSummary
				return trainjobv1alpha1.ReasonStartupCheckFailed
			}
			if ics.Name != render.PreflightContainerName && !isNativeSidecar(task, ics.Name) {
				if term := ics.State.Terminated; term != nil && term.ExitCode != 0 {
					msg := strings.TrimSpace(term.Message)
					if msg == "" {
						msg = fmt.Sprintf("init container %s exited with code %d on pod %s", ics.Name, term.ExitCode, p.Name)
					}
					task.Status.LastFailureSummary = naming.RedactSecrets(truncateSummary(msg))
					task.Status.Message = "启动失败：" + task.Status.LastFailureSummary
					return trainjobv1alpha1.ReasonStartupCheckFailed
				}
			}
		}
		for _, cs := range p.Status.ContainerStatuses {
			if msg := waitingStartupError(cs); msg != "" {
				task.Status.LastFailureSummary = naming.RedactSecrets(truncateSummary(msg))
				task.Status.Message = "启动失败：" + task.Status.LastFailureSummary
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
				r.reportSuspectedNode(ctx, task, round, pods[i].Spec.NodeName,
					"trainjob", "StartupTimeout", "worker pod failed to become Ready within startup timeout")
			}
		}
		return trainjobv1alpha1.ReasonStartupCheckFailed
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

func isNativeSidecar(task *trainjobv1alpha1.TrainTask, containerName string) bool {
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
	task *trainjobv1alpha1.TrainTask,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	reason string,
	delta *roundMetricDelta,
) string {
	if reason != trainjobv1alpha1.ReasonExitCode {
		return reason
	}
	summary, firstNode := extractFirstFailure(pods)
	redacted := naming.RedactSecrets(summary)
	if redacted != "" {
		task.Status.LastFailureSummary = redacted
	}
	if r.excludeUnhealthyPodNodes(ctx, task, pods, now, delta) {
		return trainjobv1alpha1.ReasonNodeFailure
	}
	if firstNode != "" && isSuspectedHardwareOrCommFault(redacted) {
		r.excludeNode(task, firstNode, delta)
		r.reportSuspectedNode(ctx, task, round, firstNode, "trainjob", "SuspectedHardwareOrCommFault", redacted)
	}
	return reason
}

func (r *TrainTaskReconciler) excludeUnhealthyPodNodes(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) bool {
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

func (r *TrainTaskReconciler) detectWorkerFailure(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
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
		return trainjobv1alpha1.ReasonNodeFailure
	}
	if hasExitFailure {
		if firstNode != "" && isSuspectedHardwareOrCommFault(redacted) {
			r.excludeNode(task, firstNode, delta)
			r.reportSuspectedNode(ctx, task, round, firstNode, "trainjob", "SuspectedHardwareOrCommFault", redacted)
		}
		return trainjobv1alpha1.ReasonExitCode
	}

	// Under CompletionPolicy: Leader, JobSet terminates follower pods immediately after the
	// leader role exits 0. Never misclassify that normal shutdown as a Preemption.
	if task.Spec.CompletionPolicy == trainjobv1alpha1.CompletionPolicyLeader && leaderRoleSucceeded(task, pods) {
		return ""
	}

	for i := range pods {
		if pods[i].DeletionTimestamp != nil {
			return trainjobv1alpha1.ReasonPreempted
		}
	}
	return ""
}

func leaderRoleSucceeded(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod) bool {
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

// excludeNode adds node to status.excludedNodes using an independent FIFO cap
// for auto-excluded nodes so user-pinned spec.excludedNodes never starve auto-exclusion.
func (r *TrainTaskReconciler) excludeNode(task *trainjobv1alpha1.TrainTask, node string, delta *roundMetricDelta) {
	if slices.Contains(task.Status.ExcludedNodes, node) {
		return
	}
	isUserPinned := slices.Contains(task.Spec.ExcludedNodes, node)
	if !isUserPinned {
		var autoCount int
		firstAutoIdx := -1
		for i, existing := range task.Status.ExcludedNodes {
			if !slices.Contains(task.Spec.ExcludedNodes, existing) {
				autoCount++
				if firstAutoIdx < 0 {
					firstAutoIdx = i
				}
			}
		}
		if autoCount >= maxAutoExcludedNodes && firstAutoIdx >= 0 {
			task.Status.ExcludedNodes = slices.Delete(task.Status.ExcludedNodes, firstAutoIdx, firstAutoIdx+1)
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

func (r *TrainTaskReconciler) reportSuspectedNode(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	round render.Round,
	nodeName, source, reason, evidence string,
) {
	if r.FaultSink == nil || nodeName == "" {
		return
	}
	_ = r.FaultSink.ReportSuspectedNode(ctx, core.SuspectedNodeEvent{
		TaskNamespace: task.Namespace,
		TaskName:      task.Name,
		RunID:         round.RunID,
		Round:         round.Round,
		NodeName:      nodeName,
		Source:        source,
		Reason:        reason,
		Evidence:      naming.RedactSecrets(truncateSummary(evidence)),
	})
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
