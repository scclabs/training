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
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

const (
	maxRoleStartupTimeout   = 7200 * time.Second
	reasonJobCreationFailed = "JobCreationFailed"
	reasonFailedCreate      = "FailedCreate"
	maxEventCheckBackoff    = 30 * time.Second
	maxEventThrottleEntries = 4096
)

type eventCheckEntry struct {
	nextCheck time.Time
	interval  time.Duration
}

func (r *TrainTaskReconciler) updateStartingStep(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod) {
	step := trainingv1alpha1.StepAllocatingResources
	hasUnschedulable := false
	classifyWaitingReason := func(reason string) string {
		switch {
		case reason == "PodInitializing":
			return ""
		case reason == "ContainerCreating",
			reason == "CreateContainerConfigError",
			reason == "CreateContainerError":
			return trainingv1alpha1.StepMountingStorage
		case strings.Contains(reason, "ImagePull") || reason == "ErrImagePull":
			return trainingv1alpha1.StepPullingImage
		default:
			return trainingv1alpha1.StepStartingContainers
		}
	}
	for _, p := range pods {
		switch p.Status.Phase {
		case corev1.PodPending:
			for _, ics := range p.Status.InitContainerStatuses {
				if ics.State.Waiting != nil {
					if s := classifyWaitingReason(ics.State.Waiting.Reason); s != "" {
						step = laterStep(step, s)
					}
				} else if ics.State.Running != nil && !isNativeSidecar(task, ics.Name) {
					step = laterStep(step, trainingv1alpha1.StepStartingContainers)
				}
			}
			for _, cs := range p.Status.ContainerStatuses {
				if cs.State.Waiting == nil {
					continue
				}
				if s := classifyWaitingReason(cs.State.Waiting.Reason); s != "" {
					step = laterStep(step, s)
				}
			}
			for _, cond := range p.Status.Conditions {
				if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse &&
					cond.Reason == corev1.PodReasonUnschedulable {
					hasUnschedulable = true
				}
			}
		case corev1.PodRunning:
			if r.podInPreflight(task, p) {
				step = laterStep(step, trainingv1alpha1.StepPreflightCheck)
			} else {
				step = laterStep(step, trainingv1alpha1.StepStartingContainers)
			}
		}
	}
	if hasUnschedulable {
		step = trainingv1alpha1.StepAllocatingResources
	}
	task.Status.StartingStep = step
	task.Status.Message = fmt.Sprintf("Starting: %s", step)
}

func (r *TrainTaskReconciler) podInPreflight(task *trainingv1alpha1.TrainTask, p *corev1.Pod) bool {
	role := podRoleSpec(task, p)
	if role == nil || !render.RoleHasPreflight(&task.Spec, role, r.Options) {
		return false
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == render.NodeContainerName && cs.State.Running != nil && cs.Started != nil && !*cs.Started {
			return true
		}
	}
	return false
}

var startingStepOrder = map[string]int{
	trainingv1alpha1.StepAllocatingResources: 0,
	trainingv1alpha1.StepMountingStorage:     1,
	trainingv1alpha1.StepPullingImage:        2,
	trainingv1alpha1.StepStartingContainers:  3,
	trainingv1alpha1.StepPreflightCheck:      4,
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
	return roleStartupTimeoutWithOptions(task, role, render.Options{})
}

func (r *TrainTaskReconciler) roleStartupTimeout(task *trainingv1alpha1.TrainTask, role *trainingv1alpha1.RoleSpec) time.Duration {
	return roleStartupTimeoutWithOptions(task, role, r.Options)
}

func roleStartupTimeoutWithOptions(
	task *trainingv1alpha1.TrainTask,
	role *trainingv1alpha1.RoleSpec,
	opts render.Options,
) time.Duration {
	timeout := time.Duration(task.Spec.EffectiveStartupTimeoutSeconds()) * time.Second
	if role != nil {
		rcWin := readyCheckWindow(role.ReadyCheck)
		if rcWin > timeout {
			timeout = rcWin
		}
		if pfSec := render.RolePreflightTimeoutSeconds(&task.Spec, role, opts); pfSec > 0 {
			pfWin := time.Duration(pfSec)*time.Second + rcWin + 60*time.Second
			if pfWin > timeout {
				timeout = pfWin
			}
		}
		leaderRole := render.EffectiveLeaderRole(task)
		isLeader := role.Name == leaderRole
		for i := range task.Spec.Sidecars {
			sc := &task.Spec.Sidecars[i]
			if !validation.SidecarAppliesToRole(*sc, role.Name, isLeader) {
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

func (r *TrainTaskReconciler) minStartupTimeout(task *trainingv1alpha1.TrainTask) time.Duration {
	var best time.Duration
	for i := range task.Spec.Roles {
		d := r.roleStartupTimeout(task, &task.Spec.Roles[i])
		if best == 0 || d < best {
			best = d
		}
	}
	if best == 0 {
		return time.Duration(task.Spec.EffectiveStartupTimeoutSeconds()) * time.Second
	}
	return best
}

func roleReadyOrSucceeded(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod, role *trainingv1alpha1.RoleSpec) bool {
	want := int(max(role.Replicas, 1))
	var ready int
	for _, p := range pods {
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

func roleSucceeded(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod, roleName string) bool {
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
	for _, p := range pods {
		if !podMatchesRole(task, p, roleName) {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) {
			succeeded++
		}
	}
	return succeeded >= want
}

func rootRolesReadyOrSucceeded(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod) bool {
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
	pods []*corev1.Pod,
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

func expectedReadyJobs(task *trainingv1alpha1.TrainTask, h roundJobSet, pods []*corev1.Pod) int {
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
	task.Status.LastFailureSummary = naming.RedactAndTruncateTail(msg, maxFailureSummaryLen)
	task.Status.Message = "Startup failed: " + task.Status.LastFailureSummary
	return trainingv1alpha1.ReasonStartupCheckFailed
}

func (r *TrainTaskReconciler) anyInitialRoleTimedOut(task *trainingv1alpha1.TrainTask, pods []*corev1.Pod, now time.Time) bool {
	hasDeps := hasRoleDependencies(task)
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if hasDeps && len(role.DependsOn) > 0 {
			continue
		}
		timeout := r.roleStartupTimeout(task, role)
		rolePodCount := 0
		for _, p := range pods {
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

// excludeStartupStragglers isolates suspected straggler nodes only when at least one peer pod
// in the same role succeeded or became Ready and the number of unready nodes is a small minority
// (<= max(1, replicas/4) and <= 4). This prevents global outages (registry/PVC/image issues) or
// single-pod startup hangs from poisoning healthy nodes.
func (r *TrainTaskReconciler) excludeStartupStragglers(
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	role *trainingv1alpha1.RoleSpec,
	pods []*corev1.Pod,
	evidence string,
	delta *roundMetricDelta,
) {
	var readyPods int
	var unreadyNodes []string
	for _, p := range pods {
		if !podMatchesRole(task, p, role.Name) {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) ||
			(p.Status.Phase == corev1.PodRunning && podReady(p)) {
			readyPods++
			continue
		}
		if p.Spec.NodeName != "" && !slices.Contains(unreadyNodes, p.Spec.NodeName) {
			unreadyNodes = append(unreadyNodes, p.Spec.NodeName)
		}
	}
	replicas := int(max(role.Replicas, 1))
	maxStragglers := min(max(1, replicas/4), 4)
	if readyPods < 1 || len(unreadyNodes) == 0 || len(unreadyNodes) > maxStragglers {
		return
	}
	for _, nodeName := range unreadyNodes {
		r.excludeNode(task, nodeName, delta)
		r.reportSuspectedNode(task, round, nodeName, "training", "StartupTimeout", evidence, delta)
	}
}

func (r *TrainTaskReconciler) detectStartupFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	round render.Round,
	pods []*corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) (string, time.Duration) {
	if successPolicySatisfied(task, pods) {
		return "", 0
	}
	for _, p := range pods {
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) {
			continue
		}
		podRestart := isPodRestartRole(task, p)
		if !podRestart {
			if reason := classifyPodFailureReason(p, task, r, delta); reason != "" {
				return reason, 0
			}
		}
		if msg := podStartupContainerFailure(task, p, podRestart); msg != "" {
			return recordStartupFailure(task, msg), 0
		}
	}

	var eventDelay time.Duration
	if len(pods) < expectedStartupWorkers(task) {
		var reason string
		reason, eventDelay = r.detectJobCreationFailure(ctx, task, h, expectedReadyJobs(task, h, pods), now, delta)
		if reason != "" {
			return reason, 0
		}
	}

	if r.anyInitialRoleTimedOut(task, pods, now) {
		hasDeps := hasRoleDependencies(task)
		for i := range task.Spec.Roles {
			role := &task.Spec.Roles[i]
			if hasDeps && len(role.DependsOn) > 0 {
				continue
			}
			r.excludeStartupStragglers(task, round, role, pods,
				"worker pod failed to become Ready within startup timeout", delta)
		}
		return trainingv1alpha1.ReasonStartupCheckFailed, 0
	}
	return "", eventDelay
}

func (r *TrainTaskReconciler) detectDownstreamJobTimeout(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	pods []*corev1.Pod,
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
		timeout := r.roleStartupTimeout(task, role)
		for j := range jobs {
			if jobs[j].Labels[jobsetv1alpha2.ReplicatedJobNameKey] != role.Name {
				continue
			}
			// Once the Job has already started/completed/failed pods, it is past initial Job creation;
			// do not mistake a later restartPolicy: Pod retry after >startupTimeoutSeconds for a stuck Job.
			if jobs[j].Status.Active > 0 || jobs[j].Status.Succeeded > 0 || jobs[j].Status.Failed > 0 {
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
	pods []*corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) (string, time.Duration) {
	if successPolicySatisfied(task, pods) {
		return "", 0
	}
	debugHoldEnabled := task.Spec.Debug != nil && task.Spec.Debug.RetainOnFailureSeconds > 0
	var missingReadyRole bool
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if len(role.DependsOn) == 0 || roleReadyOrSucceeded(task, pods, role) {
			continue
		}
		timeout := r.roleStartupTimeout(task, role)
		podRestart := role.EffectiveRestartPolicy() == trainingv1alpha1.RoleRestartPolicyPod
		var rolePods int
		for _, p := range pods {
			if !podMatchesRole(task, p, role.Name) {
				continue
			}
			rolePods++
			if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) ||
				(p.Status.Phase == corev1.PodRunning && podReady(p)) {
				continue
			}
			// Under restartPolicy: Pod, a previously running pod that failed is waiting for
			// child Job backoffLimit replacement — never kill the entire round as StartupTimeout.
			if podRestart && p.Status.Phase == corev1.PodFailed {
				continue
			}
			// When DebugHolding is enabled and the main container already passed StartupProbe
			// (Started == true), let detectDebugHoldPod handle its grace window instead of
			// killing the round as StartupTimeout.
			if debugHoldEnabled && !podRestart && podMainContainerStartedRunning(p) {
				continue
			}
			if msg := podStartupContainerFailure(task, p, podRestart); msg != "" {
				return recordStartupFailure(task, msg), 0
			}
			if !p.CreationTimestamp.IsZero() && now.Sub(p.CreationTimestamp.Time) > timeout {
				r.excludeStartupStragglers(task, round, role, pods,
					fmt.Sprintf("downstream role %s pod %s failed to become Ready within startup timeout", role.Name, p.Name),
					delta)
				msg := fmt.Sprintf("downstream role %s pod %s exceeded startup timeout (%s)", role.Name, p.Name, timeout)
				return recordStartupFailure(task, msg), 0
			}
		}
		if rolePods < int(max(role.Replicas, 1)) && dependenciesSatisfied(task, role, h, pods) {
			missingReadyRole = true
		}
	}

	var eventDelay time.Duration
	if missingReadyRole {
		var reason string
		reason, eventDelay = r.detectJobCreationFailure(ctx, task, h, expectedReadyJobs(task, h, pods), now, delta)
		if reason != "" {
			return reason, 0
		}
		if reason := r.detectDownstreamJobTimeout(ctx, task, h, pods, now); reason != "" {
			return reason, 0
		}
	}
	return "", eventDelay
}

func (r *TrainTaskReconciler) downstreamRequeueDuration(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	pods []*corev1.Pod,
	now time.Time,
	eventDelay time.Duration,
) time.Duration {
	var best time.Duration
	var missingReadyRole bool
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if len(role.DependsOn) == 0 || roleReadyOrSucceeded(task, pods, role) {
			continue
		}
		roleWait, rolePods := r.downstreamRolePodWait(task, role, pods, now)
		best = shorterWait(best, roleWait)
		if rolePods < int(max(role.Replicas, 1)) && dependenciesSatisfied(task, role, h, pods) {
			missingReadyRole = true
		}
	}
	if !missingReadyRole {
		return best
	}
	checkWait := eventDelay
	if checkWait == 0 && r.APIReader != nil {
		checkWait = jobCreationCheckInterval
	}
	best = shorterWait(best, checkWait)
	return shorterWait(best, r.downstreamJobsRequeueWait(ctx, task, h, pods, now))
}

func shorterWait(cur, candidate time.Duration) time.Duration {
	if candidate > 0 && (cur == 0 || candidate < cur) {
		return candidate
	}
	return cur
}

func podMainContainerStartedRunning(p *corev1.Pod) bool {
	if p.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == render.NodeContainerName && cs.State.Running != nil &&
			(cs.Started == nil || *cs.Started) {
			return true
		}
	}
	return false
}

func (r *TrainTaskReconciler) downstreamRolePodWait(
	task *trainingv1alpha1.TrainTask,
	role *trainingv1alpha1.RoleSpec,
	pods []*corev1.Pod,
	now time.Time,
) (best time.Duration, count int) {
	timeout := r.roleStartupTimeout(task, role)
	for _, p := range pods {
		if !podMatchesRole(task, p, role.Name) {
			continue
		}
		count++
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) ||
			(p.Status.Phase == corev1.PodRunning && podReady(p)) {
			continue
		}
		if !p.CreationTimestamp.IsZero() {
			best = shorterWait(best, max(p.CreationTimestamp.Add(timeout).Sub(now), time.Second))
		}
	}
	return best, count
}

func (r *TrainTaskReconciler) downstreamJobsRequeueWait(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	pods []*corev1.Pod,
	now time.Time,
) time.Duration {
	jobs, err := r.listJobSetJobs(ctx, task.Namespace, h.name)
	if err != nil {
		return 0
	}
	var best time.Duration
	for i := range task.Spec.Roles {
		role := &task.Spec.Roles[i]
		if len(role.DependsOn) == 0 || roleReadyOrSucceeded(task, pods, role) || !dependenciesSatisfied(task, role, h, pods) {
			continue
		}
		timeout := r.roleStartupTimeout(task, role)
		for j := range jobs {
			if jobs[j].Labels[jobsetv1alpha2.ReplicatedJobNameKey] != role.Name || jobs[j].CreationTimestamp.IsZero() {
				continue
			}
			best = shorterWait(best, max(jobs[j].CreationTimestamp.Add(timeout).Sub(now), time.Second))
		}
	}
	return best
}

func (r *TrainTaskReconciler) allowEventCheck(key string, now time.Time) (allowed bool, nextWait time.Duration) {
	r.eventChecksMu.Lock()
	defer r.eventChecksMu.Unlock()

	if r.eventChecks == nil {
		r.eventChecks = make(map[string]eventCheckEntry, 64)
	}
	if entry, ok := r.eventChecks[key]; ok {
		if now.Before(entry.nextCheck) {
			return false, max(entry.nextCheck.Sub(now), time.Second)
		}
		nextInterval := min(entry.interval*2, maxEventCheckBackoff)
		r.eventChecks[key] = eventCheckEntry{
			nextCheck: now.Add(nextInterval),
			interval:  nextInterval,
		}
		return true, nextInterval
	}

	if len(r.eventChecks) >= maxEventThrottleEntries {
		for k, v := range r.eventChecks {
			if now.After(v.nextCheck.Add(maxEventCheckBackoff)) {
				delete(r.eventChecks, k)
			}
		}
		if len(r.eventChecks) >= maxEventThrottleEntries {
			clear(r.eventChecks)
		}
	}
	r.eventChecks[key] = eventCheckEntry{
		nextCheck: now.Add(jobCreationCheckInterval),
		interval:  jobCreationCheckInterval,
	}
	return true, jobCreationCheckInterval
}

func cachedJobFailureMessage(jobs []batchv1.Job) string {
	for i := range jobs {
		for _, c := range jobs[i].Status.Conditions {
			if (c.Type == batchv1.JobFailed || c.Type == batchv1.JobFailureTarget) &&
				c.Status == corev1.ConditionTrue && strings.TrimSpace(c.Message) != "" {
				return strings.TrimSpace(c.Message)
			}
		}
	}
	return ""
}

func (r *TrainTaskReconciler) detectJobCreationFailure(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundJobSet,
	expectedJobs int,
	now time.Time,
	delta *roundMetricDelta,
) (string, time.Duration) {
	if h.name == "" {
		return "", 0
	}
	jobs, err := r.listJobSetJobs(ctx, task.Namespace, h.name)
	if err != nil {
		log.FromContext(ctx).V(1).Info("Failed to list JobSet child Jobs during startup diagnosis",
			"trainTask", task.Name, "jobSet", h.name, "error", err)
		return "", 0
	}

	// Fast path: check cached Job failure conditions with zero API calls.
	bestMsg := cachedJobFailureMessage(jobs)
	var nextDelay time.Duration

	if bestMsg == "" {
		if r.APIReader == nil {
			return "", 0
		}
		// Skip direct API event listing during the initial startup window when pods are still landing.
		if task.Status.StartingSince != nil {
			if elapsed := now.Sub(task.Status.StartingSince.Time); elapsed < jobCreationCheckInterval {
				return "", max(jobCreationCheckInterval-elapsed, time.Second)
			}
		}
		throttleKey := task.Namespace + "/" + h.name + "/" + string(h.uid)
		allowed, wait := r.allowEventCheck(throttleKey, now)
		nextDelay = wait
		if !allowed {
			return "", nextDelay
		}

		var bestTime time.Time
		if len(jobs) < expectedJobs {
			bestMsg, bestTime = r.latestWarningEvent(
				ctx, task.Namespace, "JobSet", h.name, h.uid,
				reasonJobCreationFailed, reasonFailedCreate,
			)
		}
		if bestMsg == "" {
			for i := range jobs {
				if jobs[i].Status.Active > 0 || jobs[i].Status.Succeeded > 0 {
					continue
				}
				msg, ts := r.latestWarningEvent(
					ctx, task.Namespace, "Job", jobs[i].Name, jobs[i].UID,
					reasonFailedCreate,
				)
				if msg != "" && (bestMsg == "" || ts.After(bestTime)) {
					bestMsg, bestTime = msg, ts
				}
			}
		}
	}
	if bestMsg == "" {
		return "", nextDelay
	}

	redacted := naming.RedactAndTruncateTail(bestMsg, maxFailureSummaryLen)
	if isDeterministicCreationRejection(bestMsg) {
		task.Status.LastFailureSummary = redacted
		task.Status.Message = "Startup failed: " + redacted
		delta.deferEvent(corev1.EventTypeWarning, reasonJobCreationFailed, redacted)
		return trainingv1alpha1.ReasonStartupCheckFailed, 0
	}

	prev := task.Status.LastFailureSummary
	task.Status.LastFailureSummary = redacted
	task.Status.Message = "Starting: waiting for job creation: " + redacted
	if prev != redacted {
		delta.deferEvent(corev1.EventTypeWarning, reasonJobCreationFailed, redacted)
	}
	return "", nextDelay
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
