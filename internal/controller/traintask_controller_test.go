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
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

// A round whose TrainJob was started by the operator and then removed by the
// platform is a preemption, not a fresh start.
func TestVanishedTrainJobCountsAsPreemption(t *testing.T) {
	tk := task("preempt-me", 1, 0)
	tk.Status.StartedRound = 2
	r, c := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.PreemptionCount != 1 {
		t.Fatalf("preemptionCount = %d, want 1", got.Status.PreemptionCount)
	}
	if got.Status.RestartCount != 0 {
		t.Fatalf("restartCount = %d, want 0: preemption must not spend the restart budget", got.Status.RestartCount)
	}
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering {
		t.Fatalf("phase = %q, want Recovering", got.Status.Phase)
	}
	if got.Status.Round != 3 {
		t.Fatalf("round = %d, want 3", got.Status.Round)
	}
}

// Preemption budget exhaustion interrupts the task instead of failing it.
func TestPreemptionsExhaustedInterrupts(t *testing.T) {
	tk := task("preempt-cap", 1, 0)
	tk.Status.StartedRound = 2
	tk.Status.PreemptionCount = 40
	r, c := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseInterrupted {
		t.Fatalf("phase = %q, want Interrupted", got.Status.Phase)
	}
	if got.Status.Reason != trainingv1alpha1.ReasonPreemptionsExhausted {
		t.Fatalf("reason = %q", got.Status.Reason)
	}
}

// Restart budget exhaustion fails the task.
func TestRestartsExhaustedFails(t *testing.T) {
	tk := task("crash-loop", 1, 0)
	tk.Spec.FaultTolerance.MaxRestarts = 1
	tk.Status.StartedRound = 2
	tk.Status.RestartCount = 1
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
		Status: trainerv1alpha1.TrainJobStatus{
			Conditions: []metav1.Condition{{Type: trainerv1alpha1.TrainJobFailed, Status: metav1.ConditionTrue}},
		},
	}
	r, c := newReconciler(t, tk, tj)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed", got.Status.Phase)
	}
	if got.Status.Reason != trainingv1alpha1.ReasonRestartsExhausted {
		t.Fatalf("reason = %q", got.Status.Reason)
	}
	if got.Status.RestartCount != 2 {
		t.Fatalf("restartCount = %d, want 2 (the failed round is charged)", got.Status.RestartCount)
	}
}

// A completed TrainJob succeeds the task without spending any budget.
func TestCompletedTrainJobSucceeds(t *testing.T) {
	tk := task("done", 1, 0)
	tk.Status.StartedRound = 2
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
		Status: trainerv1alpha1.TrainJobStatus{
			Conditions: []metav1.Condition{{Type: trainerv1alpha1.TrainJobComplete, Status: metav1.ConditionTrue}},
		},
	}
	r, c := newReconciler(t, tk, tj)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseSucceeded {
		t.Fatalf("phase = %q, want Succeeded", got.Status.Phase)
	}
	if got.Status.RestartCount != 0 || got.Status.PreemptionCount != 0 {
		t.Fatal("a successful round must not spend restart or preemption budget")
	}
}

// A round that starts and finishes between two polls is still Starting when the
// TrainJob completes. It must reach Succeeded rather than requeue forever, and
// the metered segment must be backdated to the workers' start.
func TestCompletedTrainJobSucceedsFromStarting(t *testing.T) {
	tk := task("fast", 2, 0)
	tk.Status.StartedRound = 2
	tk.Status.Phase = trainingv1alpha1.PhaseStarting
	tk.Status.Workers = nil
	started := metav1.NewTime(fixedNow.Add(-90 * time.Second))
	tk.Status.StartingSince = &started
	round := render.Round{RunID: 1, Round: 2}

	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, round), Namespace: tk.Namespace,
		Status: trainerv1alpha1.TrainJobStatus{
			Conditions: []metav1.Condition{{Type: trainerv1alpha1.TrainJobComplete, Status: metav1.ConditionTrue}},
		},
	}
	pod := workerPod(tk.Name, 2, "gn-a")
	pod.Status.Phase = corev1.PodSucceeded
	pod.Status.StartTime = &started
	r, c := newReconciler(t, tk, tj, pod)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseSucceeded {
		t.Fatalf("phase = %q, want Succeeded", got.Status.Phase)
	}
	if got.Status.MeteredSeconds != 90 {
		t.Fatalf("meteredSeconds = %d, want 90 (backdated to pod start)", got.Status.MeteredSeconds)
	}
	if got.Status.RestartCount != 0 {
		t.Fatal("a successful round must not spend restart budget")
	}
}

// Metering is measured on segments; exceeding max runtime ends the run.
func TestMaxRuntimeIsEnforcedOnMeteredTime(t *testing.T) {
	tk := task("long-run", 2, 0)
	tk.Spec.FaultTolerance.MaxRuntimeSeconds = 1800
	tk.Status.StartedRound = 2
	tk.Status.SegmentStartedAt = timePtr(fixedNow.Add(-time.Hour))
	tk.Status.Segments = []trainingv1alpha1.RunSegment{{
		RunID: 1, Round: 2, StartedAt: timePtr(fixedNow.Add(-time.Hour)),
		Workers: 2}}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, tj)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed", got.Status.Phase)
	}
	if got.Status.Reason != trainingv1alpha1.ReasonMaxRuntimeExceeded {
		t.Fatalf("reason = %q", got.Status.Reason)
	}
	// One hour of metered time on two workers.
	if got.Status.MeteredSeconds < 3600 {
		t.Fatalf("meteredSeconds = %d, want >= 3600", got.Status.MeteredSeconds)
	}
	if got.Status.Segments[0].EndedAt == nil {
		t.Fatal("the open segment must be closed")
	}
}

// Queue timeout interrupts a task that never got resources, and must not leave
// a metered segment open.
func TestQueueTimeoutInterrupts(t *testing.T) {
	tk := task("no-capacity", 1, 8)
	tk.Spec.FaultTolerance.QueueTimeoutSeconds = 3600
	tk.Status.Phase = trainingv1alpha1.PhaseQueued
	tk.Status.StartedRound = 0
	tk.Status.QueuedSince = timePtr(fixedNow.Add(-2 * time.Hour))
	tk.Status.SegmentStartedAt = timePtr(fixedNow.Add(-2 * time.Hour))
	tk.Status.Segments = []trainingv1alpha1.RunSegment{{
		RunID: 1, Round: 1, StartedAt: timePtr(fixedNow.Add(-2 * time.Hour)),
		Workers: 1}}
	r, c := newReconciler(t, tk, gpuNode("gn-a", 8))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseInterrupted {
		t.Fatalf("phase = %q, want Interrupted", got.Status.Phase)
	}
	if got.Status.Reason != trainingv1alpha1.ReasonQueueTimeout {
		t.Fatalf("reason = %q", got.Status.Reason)
	}
	if got.Status.SegmentStartedAt != nil {
		t.Fatal("queue timeout must close the open metering segment")
	}
	if got.Status.Segments[0].EndedAt == nil {
		t.Fatal("the segment must be closed")
	}
}

// A TrainJob Kueue has not admitted keeps the task Queued: the queue wait stays
// open and the startup clock has not started.
func TestSuspendedTrainJobKeepsTaskQueued(t *testing.T) {
	tk := task("waiting", 2, 8)
	tk.Status = trainingv1alpha1.TrainTaskStatus{
		RunID: 1, Round: 1, StartedRound: 1,
		Phase:       trainingv1alpha1.PhaseQueued,
		QueuedSince: timePtr(fixedNow.Add(-10 * time.Minute)),
	}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
		Spec: trainerv1alpha1.TrainJobSpec{Suspend: new(true)},
	}
	r, c := newReconciler(t, tk, tj)

	res := reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseQueued {
		t.Fatalf("phase = %q, want Queued while Kueue holds the TrainJob", got.Status.Phase)
	}
	if got.Status.QueuedSince == nil {
		t.Fatal("the queue wait must stay open while the TrainJob is suspended")
	}
	if got.Status.StartingSince != nil {
		t.Fatal("the startup clock must not start before admission")
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("queued task without QueueTimeoutSeconds should wait purely on Watch events, got RequeueAfter=%v", res.RequeueAfter)
	}

	// With QueueTimeoutSeconds configured, RequeueAfter targets the exact deadline.
	got.Spec.FaultTolerance.QueueTimeoutSeconds = 1800
	if err := c.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	resWithTimeout := reconcileOnce(t, r, tk.Name)
	if resWithTimeout.RequeueAfter != 20*time.Minute {
		t.Fatalf("queued task with 30m timeout after 10m wait: RequeueAfter = %v, want 20m", resWithTimeout.RequeueAfter)
	}
}

// A suspended round that waited past the queue timeout is interrupted, not
// started.
func TestSuspendedTrainJobTimesOut(t *testing.T) {
	tk := task("no-quota", 2, 8)
	tk.Spec.FaultTolerance.QueueTimeoutSeconds = 3600
	tk.Status = trainingv1alpha1.TrainTaskStatus{
		RunID: 1, Round: 1, StartedRound: 1,
		Phase:       trainingv1alpha1.PhaseQueued,
		QueuedSince: timePtr(fixedNow.Add(-2 * time.Hour)),
	}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
		Spec: trainerv1alpha1.TrainJobSpec{Suspend: new(true)},
	}
	r, c := newReconciler(t, tk, tj)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseInterrupted {
		t.Fatalf("phase = %q, want Interrupted", got.Status.Phase)
	}
	if got.Status.Reason != trainingv1alpha1.ReasonQueueTimeout {
		t.Fatalf("reason = %q", got.Status.Reason)
	}
}

// Kueue re-suspends an admitted TrainJob to evict it: that is a preemption and
// must not spend the user's restart budget.
func TestKueueEvictionIsPreemption(t *testing.T) {
	tk := task("evicted", 2, 8)
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
		Spec: trainerv1alpha1.TrainJobSpec{Suspend: new(true)},
	}
	r, c := newReconciler(t, tk, tj)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering {
		t.Fatalf("phase = %q, want Recovering", got.Status.Phase)
	}
	if got.Status.PreemptionCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("preemptions = %d, restarts = %d: eviction must only spend the preemption budget",
			got.Status.PreemptionCount, got.Status.RestartCount)
	}
}

// Once Kueue unsuspends the TrainJob the round starts and the queue wait ends.
func TestAdmittedTrainJobStartsTask(t *testing.T) {
	tk := task("admitted", 2, 8)
	tk.Status = trainingv1alpha1.TrainTaskStatus{
		RunID: 1, Round: 1, StartedRound: 1,
		Phase:       trainingv1alpha1.PhaseQueued,
		QueuedSince: timePtr(fixedNow.Add(-10 * time.Minute)),
	}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, tj)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseStarting {
		t.Fatalf("phase = %q, want Starting after admission", got.Status.Phase)
	}
	if got.Status.QueuedSince != nil {
		t.Fatal("admission must close the queue wait")
	}
	if got.Status.StartingSince == nil {
		t.Fatal("admission must start the startup clock")
	}
}

// Without a queue the TrainJob is created unsuspended and the round starts
// right away.
func TestNoQueueStartsWithoutKueue(t *testing.T) {
	tk := task("direct", 1, 0)
	tk.Status = trainingv1alpha1.TrainTaskStatus{RunID: 1, Round: 1, Phase: trainingv1alpha1.PhaseQueued}
	r, c := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	var tj trainerv1alpha1.TrainJob
	name := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: name}, &tj); err != nil {
		t.Fatalf("get trainjob: %v", err)
	}
	if tj.Spec.Suspend != nil && *tj.Spec.Suspend {
		t.Fatal("without a queue the TrainJob must start unsuspended")
	}
	if _, ok := tj.Labels[render.QueueNameLabel]; ok {
		t.Fatal("without a queue the TrainJob must not carry a Kueue queue label")
	}
	if got := getTask(t, c, tk.Name); got.Status.Phase != trainingv1alpha1.PhaseStarting {
		t.Fatalf("phase = %q, want Starting", got.Status.Phase)
	}
}

// With a queue configured the TrainJob waits suspended for Kueue.
func TestQueuedTrainJobWaitsForKueue(t *testing.T) {
	tk := task("queued", 1, 0)
	tk.Labels = map[string]string{render.QueueNameLabel: "research"}
	tk.Status = trainingv1alpha1.TrainTaskStatus{RunID: 1, Round: 1, Phase: trainingv1alpha1.PhaseQueued}
	r, c := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	var tj trainerv1alpha1.TrainJob
	name := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: name}, &tj); err != nil {
		t.Fatalf("get trainjob: %v", err)
	}
	if tj.Labels[render.QueueNameLabel] != "research" {
		t.Fatalf("queue label = %q, want research", tj.Labels[render.QueueNameLabel])
	}
	if tj.Spec.Suspend == nil || !*tj.Spec.Suspend {
		t.Fatal("a queued TrainJob must be created suspended")
	}
	if got := getTask(t, c, tk.Name); got.Status.Phase != trainingv1alpha1.PhaseQueued {
		t.Fatalf("phase = %q, want Queued", got.Status.Phase)
	}
}

// A running round whose node disappeared excludes that node for the run.
func TestNodeFailureExcludesNode(t *testing.T) {
	tk := task("node-gone", 1, 0)
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-gone")
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, pod, tj, gpuNode("gn-a", 8))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-gone" {
		t.Fatalf("excludedNodes = %v, want [gn-gone]", got.Status.ExcludedNodes)
	}
	if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("nodeFailureCount=%d restartCount=%d, want 1/0", got.Status.NodeFailureCount, got.Status.RestartCount)
	}
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering {
		t.Fatalf("phase = %q, want Recovering", got.Status.Phase)
	}
}

// Auto-discovered node exclusions are capped with FIFO eviction while
// protecting user-pinned spec.excludedNodes from eviction (B09).
func TestExcludedNodesAreCapped(t *testing.T) {
	tk := task("many-nodes", 1, 0)
	tk.Spec.ExcludedNodes = []string{testUserPinnedNode}
	tk.Status.ExcludedNodes = []string{testUserPinnedNode}
	r, _ := newReconciler(t, tk)
	delta := &roundMetricDelta{}
	for i := 1; i <= maxAutoExcludedNodes+1; i++ {
		r.excludeNode(tk, "auto-n"+strconv.Itoa(i), delta)
	}
	if len(tk.Status.ExcludedNodes) != maxAutoExcludedNodes+1 {
		t.Fatalf("len = %d, want %d (1 user + %d auto)", len(tk.Status.ExcludedNodes), maxAutoExcludedNodes+1, maxAutoExcludedNodes)
	}
	if tk.Status.ExcludedNodes[0] != testUserPinnedNode {
		t.Fatalf("user-pinned node was evicted: %v", tk.Status.ExcludedNodes)
	}
	if tk.Status.ExcludedNodes[1] != "auto-n2" || tk.Status.ExcludedNodes[len(tk.Status.ExcludedNodes)-1] != "auto-n17" {
		t.Fatalf("auto FIFO eviction wrong: %v", tk.Status.ExcludedNodes)
	}
	r.excludeNode(tk, "auto-n17", delta)
	if len(tk.Status.ExcludedNodes) != maxAutoExcludedNodes+1 {
		t.Fatal("a repeated node must not be appended twice")
	}
}

// Stopping releases the round and closes an open segment.
func TestStopReleasesWorkers(t *testing.T) {
	tk := task("stop-me", 1, 0)
	tk.Spec.Suspend = true
	tk.Status.StartedRound = 2
	tk.Status.SegmentStartedAt = timePtr(fixedNow.Add(-30 * time.Minute))
	tk.Status.Segments = []trainingv1alpha1.RunSegment{{
		RunID: 1, Round: 2, StartedAt: timePtr(fixedNow.Add(-30 * time.Minute)),
		Workers: 1}}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, tj)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseStopped {
		t.Fatalf("phase = %q, want Stopped", got.Status.Phase)
	}
	if got.Status.SegmentStartedAt != nil {
		t.Fatal("stop must close the metering segment")
	}
	if got.Status.MeteredSeconds != 1800 {
		t.Fatalf("meteredSeconds = %d, want 1800", got.Status.MeteredSeconds)
	}
}

// Incrementing spec.runID triggers a fresh run and wipes per-run state.
func TestRerunResetsRunState(t *testing.T) {
	tk := task("rerun-me", 1, 0)
	tk.Spec.RunID = 2
	tk.Status.RunID = 1
	tk.Status.RestartCount = 2
	tk.Status.ExcludedNodes = []string{"gn-a"}
	tk.Status.MeteredSeconds = 100
	tk.Status.Phase = trainingv1alpha1.PhaseFailed
	r, _ := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, r.Client, tk.Name)
	if got.Status.RunID != 2 || got.Status.RestartCount != 0 || len(got.Status.ExcludedNodes) != 0 ||
		got.Status.MeteredSeconds != 0 {
		t.Fatalf("run state not reset: %+v", got.Status)
	}
}

// Declarative spec.resumeToken keeps runID, resets budgets and un-terminates the task.
func TestContinueKeepsRunAndResetsBudgets(t *testing.T) {
	tk := task("continue-me", 1, 0)
	tk.Spec.ResumeToken = "resume-1"
	tk.Status.RestartCount = 3
	tk.Status.PreemptionCount = 7
	tk.Status.Phase = trainingv1alpha1.PhaseFailed
	tk.Status.CompletionTime = timePtr(fixedNow.Add(-time.Minute))
	r, _ := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, r.Client, tk.Name)
	if got.Spec.RunID != 1 {
		t.Fatalf("runID = %d: continue must keep the run", got.Spec.RunID)
	}
	if got.Status.ObservedResumeToken != "resume-1" {
		t.Fatalf("observedResumeToken = %q, want resume-1", got.Status.ObservedResumeToken)
	}
	if got.Status.RestartCount != 0 || got.Status.PreemptionCount != 0 {
		t.Fatalf("budgets not reset: %d / %d", got.Status.RestartCount, got.Status.PreemptionCount)
	}
	if got.Status.Phase == trainingv1alpha1.PhaseFailed {
		t.Fatal("continue must un-terminate the task")
	}
}

func workerPod(taskName string, round int32, node string) *corev1.Pod {
	return &corev1.Pod{
		Name:      taskName + "-node-0-0",
		Namespace: testNamespace,
		Labels: map[string]string{
			"training.scclabs.dev/task": taskName,
			roundLabel:                  strconv.Itoa(int(round)),
			render.TrainerNodeLabel:     render.TrainerNodeValue,
		},
		Annotations: map[string]string{"batch.kubernetes.io/job-completion-index": "0"},
		Spec:        corev1.PodSpec{NodeName: node},
		Status:      corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

func TestSuspendStopsTask(t *testing.T) {
	tk := task("suspend-stop", 1, 0)
	tk.Spec.Suspend = true
	r, c := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if !got.Spec.Suspend {
		t.Fatalf("suspend = %v, want true", got.Spec.Suspend)
	}
	if got.Status.Phase != trainingv1alpha1.PhaseStopped {
		t.Fatalf("phase = %q, want Stopped", got.Status.Phase)
	}
}

func TestResumeFromStoppedWithoutAction(t *testing.T) {
	tk := task("resume-stopped", 1, 0)
	tk.Spec.Suspend = false
	tk.Status.Phase = trainingv1alpha1.PhaseStopped
	tk.Status.Reason = trainingv1alpha1.ReasonUserStopped
	tk.Status.CompletionTime = timePtr(fixedNow.Add(-time.Minute))
	r, c := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase == trainingv1alpha1.PhaseStopped {
		t.Fatal("task must resume when suspend returns to false")
	}
	if got.Status.Round != 3 {
		t.Fatalf("round = %d, want 3", got.Status.Round)
	}
	if got.Status.CompletionTime != nil {
		t.Fatal("resuming from Stopped must clear completionTime")
	}
}

func TestContinueFromSucceededBumpsRound(t *testing.T) {
	tk := task("cont-ok", 1, 0)
	tk.Spec.ResumeToken = "c1"
	tk.Status.Phase = trainingv1alpha1.PhaseSucceeded
	tk.Status.Round = 2
	tk.Status.CompletionTime = timePtr(fixedNow.Add(-time.Minute))
	r, c := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Round != 3 {
		t.Fatalf("round = %d, want 3 so next round does not collide with completed TrainJob", got.Status.Round)
	}
	if got.Status.Phase == trainingv1alpha1.PhaseSucceeded {
		t.Fatal("continue must un-terminate Succeeded task")
	}
}

func TestRecoveringRespectsNextRoundAfterBackoff(t *testing.T) {
	tk := task("backoff", 1, 0)
	tk.Status.Phase = trainingv1alpha1.PhaseRecovering
	tk.Status.Round = 2
	tk.Status.StartedRound = 0
	tk.Status.NextRoundAfter = timePtr(fixedNow.Add(30 * time.Second))

	now := fixedNow
	r, c := newReconciler(t, tk)
	r.Now = func() time.Time { return now }

	res := reconcileOnce(t, r, tk.Name)
	if res.RequeueAfter <= 0 {
		t.Fatalf("expected positive RequeueAfter while in backoff, got %v", res.RequeueAfter)
	}
	var tj trainerv1alpha1.TrainJob
	name := render.Names(tk.Name, render.Round{RunID: 1, Round: 2})
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: name}, &tj); !apierrors.IsNotFound(err) {
		t.Fatalf("TrainJob must not be created before NextRoundAfter, err=%v", err)
	}

	// Advance past backoff window.
	now = fixedNow.Add(31 * time.Second)
	reconcileOnce(t, r, tk.Name)
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: name}, &tj); err != nil {
		t.Fatalf("TrainJob must be created once backoff elapsed: %v", err)
	}
}

func TestPodFailedWithDeletionTimestampIsNotPreempted(t *testing.T) {
	tk := task("race", 2, 0)
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-a")
	nowMeta := metav1.NewTime(fixedNow)
	pod.DeletionTimestamp = &nowMeta
	pod.Finalizers = []string{testHoldFinalizer}
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  render.NodeContainerName,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2}},
		}},
	}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, pod, tj, gpuNode("gn-a", 8))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.RestartCount != 1 || got.Status.PreemptionCount != 0 {
		t.Fatalf("restartCount=%d preemptionCount=%d, want 1/0 (PodFailed exit code must win over DeletionTimestamp)",
			got.Status.RestartCount, got.Status.PreemptionCount)
	}
	if got.Status.Reason != trainingv1alpha1.ReasonExitCode {
		t.Fatalf("reason = %q, want ExitCode", got.Status.Reason)
	}
}

func TestNodeUnknownRespectsGracePeriod(t *testing.T) {
	tk := task("node-blip", 1, 0)
	tk.Status.Round = 3
	tk.Status.StartedRound = 3
	pod := workerPod(tk.Name, 3, "gn-blip")
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	node := &corev1.Node{
		Name: "gn-blip",
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:               corev1.NodeReady,
				Status:             corev1.ConditionUnknown,
				LastTransitionTime: metav1.NewTime(fixedNow.Add(-20 * time.Second)),
			}},
		},
	}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 3}), Namespace: tk.Namespace,
	}
	now := fixedNow
	r, c := newReconciler(t, tk, pod, node, tj)
	r.Now = func() time.Time { return now }

	// Within 1m grace: task stays Running and node is not excluded.
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRunning || len(got.Status.ExcludedNodes) != 0 {
		t.Fatalf("transient NodeReady=Unknown triggered failure prematurely: phase=%q excluded=%v",
			got.Status.Phase, got.Status.ExcludedNodes)
	}

	// After 1m grace: node failure triggers exclusion.
	now = fixedNow.Add(90 * time.Second)
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || len(got.Status.ExcludedNodes) != 1 {
		t.Fatalf("prolonged NodeReady=Unknown must exclude node: phase=%q excluded=%v",
			got.Status.Phase, got.Status.ExcludedNodes)
	}
}

func TestRound2OpenSegmentFromPodsAndGPUSeconds(t *testing.T) {
	tk := task("fast-r2", 2, 8)
	tk.Status.StartedRound = 2
	tk.Status.Round = 2
	tk.Status.Phase = trainingv1alpha1.PhaseStarting
	tk.Status.Segments = []trainingv1alpha1.RunSegment{{
		RunID: 1, Round: 1, EndReason: trainingv1alpha1.ReasonExitCode,
		StartedAt: timePtr(fixedNow.Add(-10 * time.Minute)),
		EndedAt:   timePtr(fixedNow.Add(-9 * time.Minute)),
		Workers:   2, GPUsPerWorker: 8, MeteredSeconds: 60,
	}}
	started := metav1.NewTime(fixedNow.Add(-30 * time.Second))
	tk.Status.StartingSince = &started

	round := render.Round{RunID: 1, Round: 2}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, round), Namespace: tk.Namespace,
		Status: trainerv1alpha1.TrainJobStatus{
			Conditions: []metav1.Condition{{Type: trainerv1alpha1.TrainJobComplete, Status: metav1.ConditionTrue}},
		},
	}
	pod := workerPod(tk.Name, 2, "gn-a")
	pod.Status.Phase = corev1.PodSucceeded
	pod.Status.StartTime = &started
	r, c := newReconciler(t, tk, tj, pod)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if len(got.Status.Segments) != 2 {
		t.Fatalf("segments = %d, want 2", len(got.Status.Segments))
	}
	if got.Status.MeteredSeconds != 90 {
		t.Fatalf("meteredSeconds = %d, want 90 (60 + 30)", got.Status.MeteredSeconds)
	}
	if got.Status.MeteredGPUSeconds != 90*16 {
		t.Fatalf("meteredGPUSeconds = %d, want %d", got.Status.MeteredGPUSeconds, 90*16)
	}
}

func TestTTLSecondsAfterFinishedDeletesRoundResources(t *testing.T) {
	tk := task("ttl-clean", 1, 0)
	ttl := int32(60)
	tk.Spec.TTLSecondsAfterFinished = &ttl
	tk.Status.Phase = trainingv1alpha1.PhaseSucceeded
	tk.Status.Round = 2
	tk.Status.StartedRound = 2
	tk.Status.CompletionTime = timePtr(fixedNow.Add(-2 * time.Minute))

	name := render.Names(tk.Name, render.Round{RunID: 1, Round: 2})
	tj := &trainerv1alpha1.TrainJob{Name: name, Namespace: tk.Namespace}
	rt := &trainerv1alpha1.TrainingRuntime{Name: name, Namespace: tk.Namespace}
	r, c := newReconciler(t, tk, tj, rt)

	reconcileOnce(t, r, tk.Name)

	if err := c.Get(context.Background(), types.NamespacedName{Namespace: tk.Namespace, Name: name}, &trainerv1alpha1.TrainJob{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected TrainJob to be deleted after TTL, err=%v", err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: tk.Namespace, Name: name}, &trainerv1alpha1.TrainingRuntime{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected TrainingRuntime to be deleted after TTL, err=%v", err)
	}
}

func TestMaxPreemptionsZeroIsHonored(t *testing.T) {
	tk := task("zero-preempt", 1, 0)
	zero := int32(0)
	tk.Spec.FaultTolerance.MaxPreemptions = &zero
	tk.Status.StartedRound = 2
	r, c := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseInterrupted || got.Status.Reason != trainingv1alpha1.ReasonPreemptionsExhausted {
		t.Fatalf("phase=%q reason=%q, want Interrupted/PreemptionsExhausted when MaxPreemptions=0",
			got.Status.Phase, got.Status.Reason)
	}
}

func TestStartOrQueueRespectsWebhookInjectedSuspend(t *testing.T) {
	tk := task("kueue-mutated", 1, 0)
	tk.Status = trainingv1alpha1.TrainTaskStatus{}
	tk.Labels = map[string]string{render.QueueNameLabel: render.NoQueue}
	tk.Spec.FaultTolerance.AutoRestart = false
	tk.Spec.FaultTolerance.MaxRestarts = 0

	s := testScheme(t)
	c := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
		WithObjects(tk)).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				// Simulate a cluster admission webhook (e.g. Kueue LocalQueue defaulting)
				// forcing Spec.Suspend=true even when TrainTask opted out with queueName="none".
				if tj, ok := obj.(*trainerv1alpha1.TrainJob); ok {
					if tj.Labels == nil {
						tj.Labels = map[string]string{}
					}
					tj.Labels[render.QueueNameLabel] = "default"
					tj.Spec.Suspend = new(true)
				}
				return cl.Create(ctx, obj, opts...)
			},
		}).
		Build()

	r := &TrainTaskReconciler{
		Client:            c,
		Scheme:            s,
		GPULabel:          "nvidia.com/gpu.product",
		GPUTolerationKeys: []string{"nvidia.com/gpu"},
		SharedMemoryRatio: 0.5,
		Now:               func() time.Time { return fixedNow },
	}

	// Reconcile 1: TrainJob created suspended by webhook -> must enter Queued (not Starting).
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseQueued || got.Status.PreemptionCount != 0 {
		t.Fatalf("after webhook suspend create: phase=%q preemptions=%d, want Queued/0",
			got.Status.Phase, got.Status.PreemptionCount)
	}

	// Reconcile 2 while still suspended: must remain Queued without charging preemption.
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseQueued || got.Status.PreemptionCount != 0 {
		t.Fatalf("while still suspended: phase=%q preemptions=%d, want Queued/0",
			got.Status.Phase, got.Status.PreemptionCount)
	}

	// Simulate Kueue admitting the TrainJob by clearing Spec.Suspend.
	var tj trainerv1alpha1.TrainJob
	key := types.NamespacedName{Namespace: tk.Namespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1})}
	if err := c.Get(context.Background(), key, &tj); err != nil {
		t.Fatal(err)
	}
	tj.Spec.Suspend = new(false)
	if err := c.Update(context.Background(), &tj); err != nil {
		t.Fatal(err)
	}

	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseStarting {
		t.Fatalf("after Kueue admission: phase=%q, want Starting", got.Status.Phase)
	}
}

// A TrainJob that hits its own activeDeadlineSeconds ends the run the same way
// the operator's maxRuntimeSeconds does: no retry, no restart budget spent. The
// next round would be rendered without the deadline, so retrying would
// silently drop the user's limit.
func TestTrainJobDeadlineExceededEndsRun(t *testing.T) {
	tk := task("deadline", 1, 0)
	tk.Status.StartedRound = 2
	tk.Status.Round = 2
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
		Status: trainerv1alpha1.TrainJobStatus{
			Conditions: []metav1.Condition{{
				Type:   trainerv1alpha1.TrainJobFailed,
				Status: metav1.ConditionTrue,
				Reason: trainerv1alpha1.TrainJobDeadlineExceededReason,
			}},
		},
	}
	r, c := newReconciler(t, tk, tj)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed", got.Status.Phase)
	}
	if got.Status.Reason != trainingv1alpha1.ReasonMaxRuntimeExceeded {
		t.Fatalf("reason = %q, want MaxRuntimeExceeded", got.Status.Reason)
	}
	if got.Status.RestartCount != 0 {
		t.Fatalf("restartCount = %d, want 0: the deadline must not be retried", got.Status.RestartCount)
	}
	if got.Status.Round != 2 {
		t.Fatalf("round = %d, want 2: no next round may start", got.Status.Round)
	}
}

// The same deadline ends the run when the TrainJob turns terminal before the
// task ever reached Running.
func TestTrainJobDeadlineExceededEndsRunFromStarting(t *testing.T) {
	tk := task("deadline-fast", 2, 0)
	tk.Status.StartedRound = 2
	tk.Status.Round = 2
	tk.Status.Phase = trainingv1alpha1.PhaseStarting
	tk.Status.Workers = nil
	started := metav1.NewTime(fixedNow.Add(-90 * time.Second))
	tk.Status.StartingSince = &started
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
		Status: trainerv1alpha1.TrainJobStatus{
			Conditions: []metav1.Condition{{
				Type:   trainerv1alpha1.TrainJobFailed,
				Status: metav1.ConditionTrue,
				Reason: trainerv1alpha1.TrainJobDeadlineExceededReason,
			}},
		},
	}
	pod := workerPod(tk.Name, 2, "gn-a")
	pod.Status.Phase = corev1.PodFailed
	pod.Status.StartTime = &started
	r, c := newReconciler(t, tk, tj, pod)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseFailed || got.Status.Reason != trainingv1alpha1.ReasonMaxRuntimeExceeded {
		t.Fatalf("phase/reason = %q/%q, want Failed/MaxRuntimeExceeded", got.Status.Phase, got.Status.Reason)
	}
	if got.Status.RestartCount != 0 || got.Status.Round != 2 {
		t.Fatalf("restartCount/round = %d/%d, want 0/2", got.Status.RestartCount, got.Status.Round)
	}
}
