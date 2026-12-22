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
	"fmt"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
)

const (
	defaultPreflightSettleWindow = 3 * time.Second
	maxPreflightIsolatedNodes    = 4
)

type preflightPodFailure struct {
	pod        *corev1.Pod
	role       *trainingv1alpha1.RoleSpec
	failure    runtimehelper.PreflightFailure
	finishedAt time.Time
}

func (r *TrainTaskReconciler) preflightSettleDuration() time.Duration {
	if r.PreflightSettleDuration < 0 {
		return 0
	}
	if r.PreflightSettleDuration > 0 {
		return r.PreflightSettleDuration
	}
	return defaultPreflightSettleWindow
}

func podCompletionIndex(p *corev1.Pod) string {
	if idx := p.Labels[batchv1.JobCompletionIndexAnnotation]; idx != "" {
		return idx
	}
	return p.Annotations[batchv1.JobCompletionIndexAnnotation]
}

// buildRoundSuspectIndex maps every active pod in this round (by role:index, pod name,
// and JobSet headless hostname) to its hosting NodeName and RoleSpec. Any tenant-supplied
// suspect not found in this map is discarded so tenants can never target arbitrary cluster nodes.
func buildRoundSuspectIndex(
	task *trainingv1alpha1.TrainTask,
	roundName string,
	pods []*corev1.Pod,
) (map[string]string, map[string]*trainingv1alpha1.RoleSpec) {
	nodeByKey := make(map[string]string, len(pods)*4)
	roleByKey := make(map[string]*trainingv1alpha1.RoleSpec, len(pods)*4)
	for _, p := range pods {
		if p.Spec.NodeName == "" {
			continue
		}
		role := podRoleSpec(task, p)
		nodeByKey[p.Name] = p.Spec.NodeName
		roleByKey[p.Name] = role
		if role == nil {
			continue
		}
		idx := podCompletionIndex(p)
		if idx == "" {
			continue
		}
		roleIdx := role.Name + ":" + idx
		nodeByKey[roleIdx] = p.Spec.NodeName
		roleByKey[roleIdx] = role
		if roundName != "" {
			shortHost := fmt.Sprintf("%s-%s-0-%s", roundName, role.Name, idx)
			fqdn := shortHost + "." + roundName
			nodeByKey[shortHost] = p.Spec.NodeName
			roleByKey[shortHost] = role
			nodeByKey[fqdn] = p.Spec.NodeName
			roleByKey[fqdn] = role
		}
	}
	return nodeByKey, roleByKey
}

func collectPreflightFailures(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod) []preflightPodFailure {
	var failures []preflightPodFailure
	for _, p := range pods {
		if isPodRestartRole(task, p) {
			continue
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name != render.NodeContainerName {
				continue
			}
			term := cs.State.Terminated
			if term == nil || term.ExitCode == 0 {
				continue
			}
			pf, ok := runtimehelper.ParsePreflightFailure(term.Message)
			if !ok {
				continue
			}
			if pf.ExitCode == 0 {
				pf.ExitCode = term.ExitCode
			}
			failures = append(failures, preflightPodFailure{
				pod:        p,
				role:       podRoleSpec(task, p),
				failure:    pf,
				finishedAt: term.FinishedAt.Time,
			})
		}
	}
	return failures
}

func selectPrimaryPreflightFailure(failures []preflightPodFailure) preflightPodFailure {
	best := failures[0]
	for _, f := range failures[1:] {
		switch {
		case f.finishedAt.IsZero() && best.finishedAt.IsZero():
			if f.pod.Name < best.pod.Name {
				best = f
			}
		case f.finishedAt.IsZero():
			continue
		case best.finishedAt.IsZero():
			best = f
		case f.finishedAt.Before(best.finishedAt):
			best = f
		case f.finishedAt.Equal(best.finishedAt) && f.pod.Name < best.pod.Name:
			best = f
		}
	}
	return best
}

func preflightSuspectedEventReason(class string) string {
	switch class {
	case runtimehelper.PreflightClassComm:
		return "PreflightCommFault"
	case runtimehelper.PreflightClassStorage:
		return "PreflightStorageFault"
	default:
		return "PreflightHardwareFault"
	}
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
	failures := collectPreflightFailures(task, pods)
	if len(failures) == 0 {
		return "", 0, false
	}

	primary := selectPrimaryPreflightFailure(failures)
	detail := strings.TrimSpace(primary.failure.Detail)
	if detail == "" {
		detail = fmt.Sprintf("preflight %s check failed (exit code %d)", primary.failure.Check, primary.failure.ExitCode)
	}
	redacted := naming.RedactAndTruncateTail(detail, maxFailureSummaryLen)

	nodeByKey, roleByKey := buildRoundSuspectIndex(task, h.name, pods)

	suspectSet := make(map[string]struct{}, len(failures))
	hasExplicitPeerSuspects := false
	var targetRole *trainingv1alpha1.RoleSpec
	for _, f := range failures {
		if len(f.failure.Suspects) > 0 {
			for _, rawSuspect := range f.failure.Suspects {
				if nodeName, ok := nodeByKey[rawSuspect]; ok && nodeName != "" {
					suspectSet[nodeName] = struct{}{}
					hasExplicitPeerSuspects = true
					if targetRole == nil {
						targetRole = roleByKey[rawSuspect]
					}
				}
			}
			continue
		}
		if f.pod.Spec.NodeName != "" {
			suspectSet[f.pod.Spec.NodeName] = struct{}{}
		}
	}
	if targetRole == nil {
		targetRole = primary.role
	}

	failingRoleReplicas := 1
	if primary.role != nil {
		failingRoleReplicas = int(max(primary.role.Replicas, 1))
	}
	targetReplicas := failingRoleReplicas
	if targetRole != nil {
		targetReplicas = int(max(targetRole.Replicas, 1))
	}

	suspectNodes := make([]string, 0, len(suspectSet))
	for n := range suspectSet {
		suspectNodes = append(suspectNodes, n)
	}
	slices.Sort(suspectNodes)

	maxIsolate := min(max(1, targetReplicas/4), maxPreflightIsolatedNodes)

	// Wait a short settle window when a multi-replica role fails locally before
	// JobSet terminates so widespread failures (script bugs, bad thresholds, global outages)
	// cannot be misclassified as a 1-node minority failure due to Informer arrival order.
	settleWindow := r.preflightSettleDuration()
	if !h.done && settleWindow > 0 && failingRoleReplicas > 1 && !hasExplicitPeerSuspects &&
		primary.failure.Class != runtimehelper.PreflightClassConfig &&
		len(suspectNodes) <= maxIsolate && !primary.finishedAt.IsZero() {
		if elapsed := now.Sub(primary.finishedAt); elapsed < settleWindow {
			rem := max(settleWindow-elapsed, 500*time.Millisecond)
			return "", rem, true
		}
	}

	task.Status.LastFailureSummary = redacted
	task.Status.Message = "Preflight failed: " + redacted

	isFailFastPolicy := task.Spec.Preflight != nil &&
		task.Spec.Preflight.EffectiveFailurePolicy() == trainingv1alpha1.PreflightFailurePolicyFailFast

	shouldIsolate := r.shouldIsolatePreflightNodes(
		task, targetRole, pods, primary, suspectNodes, targetReplicas, maxIsolate,
	)

	delta.preflightResult("failed", primary.failure.Class)

	if shouldIsolate {
		faultReason := preflightSuspectedEventReason(primary.failure.Class)
		for _, nodeName := range suspectNodes {
			r.reportSuspectedNode(task, round, nodeName, "training", faultReason, redacted, delta)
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
	if isFastFailExitCode(task, primary.failure.ExitCode, primary.failure.ExitCode != 0) {
		return trainingv1alpha1.ReasonFastFailExitCode, 0, true
	}
	return trainingv1alpha1.ReasonPreflightFailed, 0, true
}

func (r *TrainTaskReconciler) shouldIsolatePreflightNodes(
	task *trainingv1alpha1.TrainTask,
	targetRole *trainingv1alpha1.RoleSpec,
	pods []*corev1.Pod,
	primary preflightPodFailure,
	suspectNodes []string,
	targetReplicas int,
	maxIsolate int,
) bool {
	if len(suspectNodes) == 0 {
		return false
	}
	cls := primary.failure.Class
	switch cls {
	case runtimehelper.PreflightClassConfig:
		return false
	case runtimehelper.PreflightClassHardware, runtimehelper.PreflightClassComm:
		if targetReplicas == 1 {
			return len(suspectNodes) == 1
		}
		return len(suspectNodes) <= maxIsolate
	case runtimehelper.PreflightClassStorage:
		if targetReplicas < 2 || len(suspectNodes) > maxIsolate {
			return false
		}
		return hasNonFailingRolePeer(task, targetRole, pods, suspectNodes)
	case runtimehelper.PreflightClassTimeout:
		if targetReplicas < 2 || len(suspectNodes) > maxIsolate {
			return false
		}
		return hasReadyOrRunningRolePeer(task, targetRole, pods, suspectNodes)
	case runtimehelper.PreflightClassCustom:
		if !r.isSuspectedHardwareOrCommFault(primary.failure.Detail) {
			return false
		}
		if targetReplicas == 1 {
			return len(suspectNodes) == 1
		}
		return len(suspectNodes) <= maxIsolate
	default:
		return false
	}
}

func hasNonFailingRolePeer(
	task *trainingv1alpha1.TrainTask,
	role *trainingv1alpha1.RoleSpec,
	pods []*corev1.Pod,
	suspectNodes []string,
) bool {
	if role == nil {
		return false
	}
	for _, p := range pods {
		if !podMatchesRole(task, p, role.Name) {
			continue
		}
		if p.Spec.NodeName != "" && slices.Contains(suspectNodes, p.Spec.NodeName) {
			continue
		}
		if p.Status.Phase == corev1.PodRunning || p.Status.Phase == corev1.PodSucceeded {
			return true
		}
	}
	return false
}

func hasReadyOrRunningRolePeer(
	task *trainingv1alpha1.TrainTask,
	role *trainingv1alpha1.RoleSpec,
	pods []*corev1.Pod,
	suspectNodes []string,
) bool {
	if role == nil {
		return false
	}
	for _, p := range pods {
		if !podMatchesRole(task, p, role.Name) {
			continue
		}
		if p.Spec.NodeName != "" && slices.Contains(suspectNodes, p.Spec.NodeName) {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) ||
			(p.Status.Phase == corev1.PodRunning && podReady(p)) {
			return true
		}
	}
	return false
}
