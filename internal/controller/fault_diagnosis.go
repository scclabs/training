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
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

const (
	maxFailureSummaryLen    = 1024
	maxRoleStartupTimeout   = 7200 * time.Second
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

func hasRoleDependencies(task *trainingv1alpha1.TrainTask) bool {
	for i := range task.Spec.Roles {
		if len(task.Spec.Roles[i].DependsOn) > 0 {
			return true
		}
	}
	return false
}

func expectedStartupWorkers(task *trainingv1alpha1.TrainTask) int {
	hasDeps := hasRoleDependencies(task)
	var total int32
	for i := range task.Spec.Roles {
		if hasDeps && len(task.Spec.Roles[i].DependsOn) > 0 {
			continue
		}
		total += max(task.Spec.Roles[i].Replicas, 1)
	}
	return int(total)
}

func podMatchesRole(task *trainingv1alpha1.TrainTask, p *corev1.Pod, roleName string) bool {
	got := p.Labels[render.RoleLabel]
	if got == roleName {
		return true
	}
	return got == "" && len(task.Spec.Roles) == 1 && task.Spec.Roles[0].Name == roleName
}

func podRoleSpec(task *trainingv1alpha1.TrainTask, p *corev1.Pod) *trainingv1alpha1.RoleSpec {
	roleName := p.Labels[render.RoleLabel]
	for i := range task.Spec.Roles {
		if task.Spec.Roles[i].Name == roleName {
			return &task.Spec.Roles[i]
		}
	}
	if roleName == "" && len(task.Spec.Roles) == 1 {
		return &task.Spec.Roles[0]
	}
	return nil
}

func isPodRestartRole(task *trainingv1alpha1.TrainTask, p *corev1.Pod) bool {
	role := podRoleSpec(task, p)
	return role != nil && role.EffectiveRestartPolicy() == trainingv1alpha1.RoleRestartPolicyPod
}

func readyCheckWindow(rc *trainingv1alpha1.ReadyCheckSpec) time.Duration {
	if rc == nil {
		return 0
	}
	initial := int64(max(rc.InitialDelaySeconds, 0))
	period := int64(rc.PeriodSeconds)
	if period <= 0 {
		period = 5
	}
	threshold := int64(rc.FailureThreshold)
	if threshold <= 0 {
		threshold = 30
	}
	return time.Duration(initial+period*threshold+60) * time.Second
}

func roleStartupTimeout(task *trainingv1alpha1.TrainTask, role *trainingv1alpha1.RoleSpec) time.Duration {
	timeout := time.Duration(task.Spec.EffectiveStartupTimeoutSeconds()) * time.Second
	if role != nil {
		if w := readyCheckWindow(role.ReadyCheck); w > timeout {
			timeout = w
		}
		leaderRole := render.EffectiveLeaderRole(task)
		for i := range task.Spec.Sidecars {
			sc := &task.Spec.Sidecars[i]
			if sc.LeaderOnly && role.Name != leaderRole {
				continue
			}
			if w := readyCheckWindow(sc.ReadyCheck); w > timeout {
				timeout = w
			}
		}
	}
	if timeout > maxRoleStartupTimeout {
		timeout = maxRoleStartupTimeout
	}
	return timeout
}

func minStartupTimeout(task *trainingv1alpha1.TrainTask) time.Duration {
	var best time.Duration
	for i := range task.Spec.Roles {
		d := roleStartupTimeout(task, &task.Spec.Roles[i])
		if best == 0 || d < best {
			best = d
		}
	}
	if best == 0 {
		return time.Duration(task.Spec.EffectiveStartupTimeoutSeconds()) * time.Second
	}
	return best
}

func roleReadyOrSucceeded(task *trainingv1alpha1.TrainTask, pods []corev1.Pod, role *trainingv1alpha1.RoleSpec) bool {
	want := int(max(role.Replicas, 1))
	var ready int
	for i := range pods {
		p := &pods[i]
		if !podMatchesRole(task, p, role.Name) {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) ||
			(p.Status.Phase == corev1.PodRunning && podReady(p)) {
			ready++
		}
	}
	return ready >= want
}

func roleSucceeded(task *trainingv1alpha1.TrainTask, pods []corev1.Pod, roleName string) bool {
	var want int
	for i := range task.Spec.Roles {
		if task.Spec.Roles[i].Name == roleName {
			want = int(max(task.Spec.Roles[i].Replicas, 1))
			break
		}
	}
	if want == 0 {
		return false
	}
	var succeeded int
	for i := range pods {
		p := &pods[i]
		if !podMatchesRole(task, p, roleName) {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) {
			succeeded++
		}
	}
	return succeeded >= want
}

func rootRolesReadyOrSucceeded(task *trainingv1alpha1.TrainTask, pods []corev1.Pod) bool {
	var foundRoot bool
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if len(role.DependsOn) > 0 {
			continue
		}
		foundRoot = true
		if !roleReadyOrSucceeded(task, pods, role) {
			return false
		}
	}
	return foundRoot
}

func replicatedJobStatus(js *jobsetv1alpha2.JobSet, roleName string) *jobsetv1alpha2.ReplicatedJobStatus {
	if js == nil {
		return nil
	}
	for i := range js.Status.ReplicatedJobsStatus {
		if js.Status.ReplicatedJobsStatus[i].Name == roleName {
			return &js.Status.ReplicatedJobsStatus[i]
		}
	}
	return nil
}

func dependenciesSatisfied(
	task *trainingv1alpha1.TrainTask,
	role *trainingv1alpha1.RoleSpec,
	h roundJobSet,
	pods []corev1.Pod,
) bool {
	for _, dep := range role.DependsOn {
		rjs := replicatedJobStatus(h.obj, dep.Role)
		if dep.Status == trainingv1alpha1.RoleDependencyComplete {
			if rjs != nil && rjs.Succeeded >= 1 {
				continue
			}
			if roleSucceeded(task, pods, dep.Role) {
				continue
			}
			return false
		}
		if rjs != nil && (rjs.Ready >= 1 || rjs.Succeeded >= 1) {
			continue
		}
		var depRole *trainingv1alpha1.RoleSpec
		for i := range task.Spec.Roles {
			if task.Spec.Roles[i].Name == dep.Role {
				depRole = &task.Spec.Roles[i]
				break
			}
		}
		if depRole != nil && roleReadyOrSucceeded(task, pods, depRole) {
			continue
		}
		return false
	}
	return true
}

func expectedReadyJobs(task *trainingv1alpha1.TrainTask, h roundJobSet, pods []corev1.Pod) int {
	count := 0
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if len(role.DependsOn) == 0 || dependenciesSatisfied(task, role, h, pods) {
			count++
		}
	}
	return max(count, 1)
}

func podStartupContainerFailure(task *trainingv1alpha1.TrainTask, p *corev1.Pod, podRestart bool) string {
	for _, ics := range p.Status.InitContainerStatuses {
		if msg := waitingStartupError(ics); msg != "" {
			return msg
		}
		if !podRestart && !isNativeSidecar(task, ics.Name) {
			if term := ics.State.Terminated; term != nil && term.ExitCode != 0 {
				if msg := strings.TrimSpace(term.Message); msg != "" {
					return msg
				}
				return fmt.Sprintf("init container %s exited with code %d on pod %s", ics.Name, term.ExitCode, p.Name)
			}
		}
	}
	for _, cs := range p.Status.ContainerStatuses {
		if msg := waitingStartupError(cs); msg != "" {
			return msg
		}
	}
	return ""
}

func recordStartupFailure(task *trainingv1alpha1.TrainTask, msg string) string {
	task.Status.LastFailureSummary = redactAndTruncate(msg)
	task.Status.Message = "Startup failed: " + task.Status.LastFailureSummary
	return trainingv1alpha1.ReasonStartupCheckFailed
}

func anyInitialRoleTimedOut(task *trainingv1alpha1.TrainTask, pods []corev1.Pod, now time.Time) bool {
	hasDeps := hasRoleDependencies(task)
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if hasDeps && len(role.DependsOn) > 0 {
			continue
		}
		timeout := roleStartupTimeout(task, role)
		rolePodCount := 0
		for j := range pods {
			p := &pods[j]
			if !podMatchesRole(task, p, role.Name) {
				continue
			}
			rolePodCount++
			if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) ||
				(p.Status.Phase == corev1.PodRunning && podReady(p)) {
				continue
			}
			if st := p.Status.StartTime; st != nil && now.Sub(st.Time) > timeout {
				return true
			}
			if task.Status.StartingSince != nil && now.Sub(task.Status.StartingSince.Time) > timeout {
				return true
			}
		}
		if rolePodCount < int(max(role.Replicas, 1)) &&
			task.Status.StartingSince != nil && now.Sub(task.Status.StartingSince.Time) > timeout {
			return true
		}
	}
	return false
}

func (r *TrainTaskReconciler) detectStartupFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) string {
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) {
			continue
		}
		if reason := classifyPodFailureReason(p, task, r, delta); reason != "" {
			return reason
		}
		if msg := podStartupContainerFailure(task, p, isPodRestartRole(task, p)); msg != "" {
			return recordStartupFailure(task, msg)
		}
	}

	if len(pods) < expectedStartupWorkers(task) {
		if reason := r.detectJobCreationFailure(ctx, task, h, expectedReadyJobs(task, h, pods), delta); reason != "" {
			return reason
		}
	}

	if anyInitialRoleTimedOut(task, pods, now) {
		for i := range pods {
			if pods[i].Spec.NodeName != "" && !podReady(&pods[i]) &&
				pods[i].Status.Phase != corev1.PodSucceeded && !mainContainerSucceeded(&pods[i]) {
				r.excludeNode(task, pods[i].Spec.NodeName, delta)
				r.reportSuspectedNode(task, round, pods[i].Spec.NodeName,
					"training", "StartupTimeout", "worker pod failed to become Ready within startup timeout", delta)
			}
		}
		return trainingv1alpha1.ReasonStartupCheckFailed
	}
	return ""
}

func (r *TrainTaskReconciler) detectDownstreamJobTimeout(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	pods []corev1.Pod,
	now time.Time,
) string {
	jobs, err := r.listJobSetJobs(ctx, task.Namespace, h.name)
	if err != nil {
		return ""
	}
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if len(role.DependsOn) == 0 || roleReadyOrSucceeded(task, pods, role) || !dependenciesSatisfied(task, role, h, pods) {
			continue
		}
		timeout := roleStartupTimeout(task, role)
		for j := range jobs {
			if jobs[j].Labels[jobsetv1alpha2.ReplicatedJobNameKey] != role.Name {
				continue
			}
			if !jobs[j].CreationTimestamp.IsZero() && now.Sub(jobs[j].CreationTimestamp.Time) > timeout {
				msg := fmt.Sprintf("downstream role %s job %s exceeded startup timeout (%s)", role.Name, jobs[j].Name, timeout)
				return recordStartupFailure(task, msg)
			}
		}
	}
	return ""
}

// detectDownstreamStartupFailure guards dependent roles (len(dependsOn) > 0) while
// the TrainTask is already in PhaseRunning, anchoring timeouts on Pod.CreationTimestamp
// (or child Job.CreationTimestamp before pods exist) because status.startingSince is cleared.
func (r *TrainTaskReconciler) detectDownstreamStartupFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	round render.Round,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) string {
	var missingReadyRole bool
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if len(role.DependsOn) == 0 || roleReadyOrSucceeded(task, pods, role) {
			continue
		}
		timeout := roleStartupTimeout(task, role)
		podRestart := role.EffectiveRestartPolicy() == trainingv1alpha1.RoleRestartPolicyPod
		var rolePods int
		for j := range pods {
			p := &pods[j]
			if !podMatchesRole(task, p, role.Name) {
				continue
			}
			rolePods++
			if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) ||
				(p.Status.Phase == corev1.PodRunning && podReady(p)) {
				continue
			}
			if msg := podStartupContainerFailure(task, p, podRestart); msg != "" {
				return recordStartupFailure(task, msg)
			}
			if !p.CreationTimestamp.IsZero() && now.Sub(p.CreationTimestamp.Time) > timeout {
				if p.Spec.NodeName != "" {
					r.excludeNode(task, p.Spec.NodeName, delta)
					r.reportSuspectedNode(task, round, p.Spec.NodeName,
						"training", "StartupTimeout",
						fmt.Sprintf("downstream role %s pod %s failed to become Ready within startup timeout", role.Name, p.Name),
						delta)
				}
				msg := fmt.Sprintf("downstream role %s pod %s exceeded startup timeout (%s)", role.Name, p.Name, timeout)
				return recordStartupFailure(task, msg)
			}
		}
		if rolePods < int(max(role.Replicas, 1)) && dependenciesSatisfied(task, role, h, pods) {
			missingReadyRole = true
		}
	}

	if missingReadyRole {
		if reason := r.detectJobCreationFailure(ctx, task, h, expectedReadyJobs(task, h, pods), delta); reason != "" {
			return reason
		}
		if reason := r.detectDownstreamJobTimeout(ctx, task, h, pods, now); reason != "" {
			return reason
		}
	}
	return ""
}

func (r *TrainTaskReconciler) downstreamRequeueDuration(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	pods []corev1.Pod,
	now time.Time,
) time.Duration {
	var best time.Duration
	var missingReadyRole bool
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if len(role.DependsOn) == 0 || roleReadyOrSucceeded(task, pods, role) {
			continue
		}
		timeout := roleStartupTimeout(task, role)
		var rolePods int
		for j := range pods {
			p := &pods[j]
			if !podMatchesRole(task, p, role.Name) {
				continue
			}
			rolePods++
			if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) ||
				(p.Status.Phase == corev1.PodRunning && podReady(p)) {
				continue
			}
			if !p.CreationTimestamp.IsZero() {
				rem := max(p.CreationTimestamp.Add(timeout).Sub(now), time.Second)
				if best == 0 || rem < best {
					best = rem
				}
			}
		}
		if rolePods < int(max(role.Replicas, 1)) && dependenciesSatisfied(task, role, h, pods) {
			missingReadyRole = true
		}
	}
	if missingReadyRole {
		if r.APIReader != nil && (best == 0 || jobCreationCheckInterval < best) {
			best = jobCreationCheckInterval
		}
		if jobs, err := r.listJobSetJobs(ctx, task.Namespace, h.name); err == nil {
			for i := range task.Spec.Roles {
				role := &task.Spec.Roles[i]
				if len(role.DependsOn) == 0 || roleReadyOrSucceeded(task, pods, role) || !dependenciesSatisfied(task, role, h, pods) {
					continue
				}
				timeout := roleStartupTimeout(task, role)
				for j := range jobs {
					if jobs[j].Labels[jobsetv1alpha2.ReplicatedJobNameKey] != role.Name || jobs[j].CreationTimestamp.IsZero() {
						continue
					}
					rem := max(jobs[j].CreationTimestamp.Add(timeout).Sub(now), time.Second)
					if best == 0 || rem < best {
						best = rem
					}
				}
			}
		}
	}
	return best
}

func (r *TrainTaskReconciler) detectJobCreationFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	expectedJobs int,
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
	if containerName == naming.ReservedContainerSSHD {
		return true
	}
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
	summary, firstNode, exitCode, hasExitCode := extractFirstFailure(pods, nil)
	if summary != "" {
		task.Status.LastFailureSummary = summary
	}
	if r.excludeUnhealthyPodNodes(ctx, task, pods, now, delta) {
		return trainingv1alpha1.ReasonNodeFailure
	}
	if firstNode != "" && r.isSuspectedHardwareOrCommFault(summary) {
		r.excludeNode(task, firstNode, delta)
		r.reportSuspectedNode(task, round, firstNode, "training", "SuspectedHardwareOrCommFault", summary, delta)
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

	if r.excludeUnhealthyPodNodes(ctx, task, pods, now, delta) {
		return trainingv1alpha1.ReasonNodeFailure
	}
	if hasExitFailure {
		if firstNode != "" && r.isSuspectedHardwareOrCommFault(redacted) {
			r.excludeNode(task, firstNode, delta)
			r.reportSuspectedNode(task, round, firstNode, "training", "SuspectedHardwareOrCommFault", redacted, delta)
		}
		if isFastFailExitCode(task, exitCode, hasExitCode) {
			return trainingv1alpha1.ReasonFastFailExitCode
		}
		return trainingv1alpha1.ReasonExitCode
	}

	// Once SuccessPolicy is satisfied, JobSet terminates remaining/non-target pods immediately.
	// Never misclassify that normal cleanup as a Preemption.
	if successPolicySatisfied(task, pods) {
		return ""
	}

	for i := range pods {
		if pods[i].DeletionTimestamp != nil && !isPodRestartRole(task, &pods[i]) {
			return trainingv1alpha1.ReasonPreempted
		}
	}
	return ""
}

func successPolicySatisfied(task *trainingv1alpha1.TrainTask, pods []corev1.Pod) bool {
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

// extractFirstFailure locks onto the container that failed earliest in the round,
// preserving its hosting node and exit code even when termination-log is empty.
func extractFirstFailure(
	pods []corev1.Pod,
	include func(*corev1.Pod) bool,
) (string, string, int32, bool) {
	var (
		best       string
		bestReason string
		bestNode   string
		bestCode   int32
		bestTime   time.Time
		found      bool
		hasCode    bool
	)
	for i := range pods {
		p := &pods[i]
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
			if found && (finished.IsZero() || (!bestTime.IsZero() && !finished.Before(bestTime))) {
				continue
			}
			best, bestReason, bestNode, bestCode, bestTime, found = msg, term.Reason, p.Spec.NodeName, term.ExitCode, finished, true
			hasCode = term.ExitCode != 0
		}
	}
	summary := redactAndTruncate(best)
	if bestReason == "OOMKilled" && summary != "" && !strings.Contains(strings.ToLower(summary), "oomkilled") {
		prefix := fmt.Sprintf("OOMKilled (exit code %d): ", bestCode)
		if len(prefix)+len(summary) > maxFailureSummaryLen {
			summary = truncateSummaryTo(summary, max(maxFailureSummaryLen-len(prefix)-3, 1))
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

func truncateSummary(msg string) string {
	return truncateSummaryTo(msg, maxFailureSummaryLen)
}

func truncateSummaryTo(msg string, limit int) string {
	if limit <= 0 || len(msg) <= limit {
		return msg
	}
	cut := len(msg) - limit
	for cut < len(msg) && !utf8.RuneStart(msg[cut]) {
		cut++
	}
	msg = msg[cut:]
	if idx := strings.IndexByte(msg, '\n'); idx >= 0 && idx < len(msg)-1 {
		msg = msg[idx+1:]
	}
	return "..." + msg
}
