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
	"errors"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/metrics"
	"github.com/scclabs/trainjob/internal/render"
)

// drainEvents returns every event recorded so far without blocking.
func drainEvents(rec *events.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

// countEvents counts recorded events whose reason token equals reason.
func countEvents(evts []string, reason string) int {
	n := 0
	for _, e := range evts {
		if strings.Contains(e, " "+reason+" ") {
			n++
		}
	}
	return n
}

// The counters are process-wide, so the tests below assert on deltas measured
// around the reconciles they drive.
func roundTerminations(reason string) float64 {
	return testutil.ToFloat64(metrics.RoundTerminationsTotal.WithLabelValues(reason))
}

func taskTerminal(phase trainjobv1alpha1.TrainTaskPhase, reason string) float64 {
	return testutil.ToFloat64(metrics.TaskTerminalTotal.WithLabelValues(string(phase), reason))
}

// conflictClient builds a fake client whose first TrainTask status write fails
// with a Conflict, as another writer bumping the resourceVersion would cause.
func conflictClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	ownRoundJobs(objs)
	s := testScheme(t)
	var conflicted bool
	return withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainjobv1alpha1.TrainTask{}).
		WithObjects(objs...)).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string,
				obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if _, ok := obj.(*trainjobv1alpha1.TrainTask); ok && !conflicted {
					conflicted = true
					return apierrors.NewConflict(
						schema.GroupResource{Group: trainjobv1alpha1.GroupVersion.Group, Resource: trainTaskResource},
						obj.GetName(), errors.New("injected conflict"))
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string,
				obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if _, ok := obj.(*trainjobv1alpha1.TrainTask); ok && !conflicted {
					conflicted = true
					return apierrors.NewConflict(
						schema.GroupResource{Group: trainjobv1alpha1.GroupVersion.Group, Resource: trainTaskResource},
						obj.GetName(), errors.New("injected conflict"))
				}
				return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
}

// reconcilerFor wires a reconciler onto an existing client.
func reconcilerFor(t *testing.T, c client.Client) *TrainTaskReconciler {
	t.Helper()
	r, _ := newReconciler(t)
	r.Client = c
	r.Scheme = testScheme(t)
	r.Recorder = events.NewFakeRecorder(32)
	return r
}

// crashedWorkerTask builds a task whose current round's worker exited with code 1,
// plus the TrainJob of that round: one reconcile ends the round.
func crashedWorkerTask(name string, restartCount int32) (*trainjobv1alpha1.TrainTask, *trainerv1alpha1.TrainJob, *corev1.Pod) {
	tk := task(name, 1, 0)
	tk.Status.Phase = trainjobv1alpha1.PhaseRunning
	tk.Status.Round = 2
	tk.Status.StartedRound = 2
	tk.Status.RestartCount = restartCount
	pod := workerPod(tk.Name, 2, "gn-a")
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  render.NodeContainerName,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
		}},
	}
	tj := &trainerv1alpha1.TrainJob{
		Name:      render.Names(tk.Name, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
	}
	return tk, tj, pod
}

// A freshly created, suspended round seen while the task is still Recovering
// (the status write of the previous reconcile was lost) must queue, not be
// classified as preempted.
func TestSuspendedRoundWhileRecoveringQueuesWithoutPreemption(t *testing.T) {
	tk := task("recover-suspended", 1, 0)
	tk.Spec.RunID = 1
	tk.Status.RunID = 1
	tk.Status.Phase = trainjobv1alpha1.PhaseRecovering
	tk.Status.Round = 2
	tk.Status.RestartCount = 1
	tk.Status.StartedRound = 1
	tj := &trainerv1alpha1.TrainJob{
		Name:      render.Names(tk.Name, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
		Spec:      trainerv1alpha1.TrainJobSpec{Suspend: new(true)},
	}
	r, c := newReconciler(t, tk, tj)
	rec := events.NewFakeRecorder(16)
	r.Recorder = rec

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainjobv1alpha1.PhaseQueued {
		t.Fatalf("phase = %q, want Queued", got.Status.Phase)
	}
	if got.Status.PreemptionCount != 0 || got.Status.RestartCount != 1 {
		t.Fatalf("preemptionCount=%d restartCount=%d, want 0/1",
			got.Status.PreemptionCount, got.Status.RestartCount)
	}
	if n := countEvents(drainEvents(rec), "Preempted"); n != 0 {
		t.Fatalf("Preempted events = %d, want 0", n)
	}
}

// A failed round whose status write conflicts must not delete its TrainJob or
// emit events. The next reconcile persists and settles the round exactly once.
func TestFailedRoundStatusConflictDoesNotSettleTwice(t *testing.T) {
	tk := task("conflict-round", 1, 0)
	tk.Spec.RunID = 1
	tk.Status.RunID = 1
	tk.Status.Phase = trainjobv1alpha1.PhaseRunning
	tk.Status.Round = 2
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-a")
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  render.NodeContainerName,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
		}},
	}
	tj := &trainerv1alpha1.TrainJob{
		Name:      render.Names(tk.Name, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
	}

	s := testScheme(t)
	ownRoundJobs([]client.Object{tk, pod, tj})
	conflicted := false
	c := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainjobv1alpha1.TrainTask{}).
		WithObjects(tk, pod, tj, gpuNode("gn-a", 8))).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if _, ok := obj.(*trainjobv1alpha1.TrainTask); ok && !conflicted {
					conflicted = true
					return apierrors.NewConflict(
						schema.GroupResource{Group: trainjobv1alpha1.GroupVersion.Group, Resource: trainTaskResource},
						obj.GetName(), errors.New("injected conflict"))
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if _, ok := obj.(*trainjobv1alpha1.TrainTask); ok && !conflicted {
					conflicted = true
					return apierrors.NewConflict(
						schema.GroupResource{Group: trainjobv1alpha1.GroupVersion.Group, Resource: trainTaskResource},
						obj.GetName(), errors.New("injected conflict"))
				}
				return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
	r, _ := newReconciler(t)
	r.Client = c
	r.Scheme = s
	rec := events.NewFakeRecorder(16)
	r.Recorder = rec
	tjKey := types.NamespacedName{Namespace: tk.Namespace, Name: tj.Name}

	roundBefore := roundTerminations(trainjobv1alpha1.ReasonExitCode)
	terminalBefore := taskTerminal(trainjobv1alpha1.PhaseFailed, trainjobv1alpha1.ReasonRestartsExhausted)

	// Reconcile 1: the status write conflicts, so the round must stay intact.
	reconcileOnce(t, r, tk.Name)
	if !conflicted {
		t.Fatal("expected the injected conflict to be hit")
	}
	// A counter records a decision that became durable state. The decision was
	// not persisted, so nothing may be counted yet: the requeued reconcile
	// decides again.
	if got := roundTerminations(trainjobv1alpha1.ReasonExitCode) - roundBefore; got != 0 {
		t.Fatalf("round terminations after a lost status write = %v, want 0", got)
	}
	if got := taskTerminal(trainjobv1alpha1.PhaseFailed, trainjobv1alpha1.ReasonRestartsExhausted) - terminalBefore; got != 0 {
		t.Fatalf("terminal transitions after a lost status write = %v, want 0", got)
	}
	var still trainerv1alpha1.TrainJob
	if err := c.Get(context.Background(), tjKey, &still); err != nil {
		t.Fatalf("TrainJob must still exist after a lost status write: %v", err)
	}
	if n := countEvents(drainEvents(rec), "RoundFailed"); n != 0 {
		t.Fatalf("RoundFailed events after lost status write = %d, want 0", n)
	}

	// Reconcile 2: the outcome is persisted and the round is settled once.
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.RestartCount != 1 || got.Status.PreemptionCount != 0 {
		t.Fatalf("restartCount=%d preemptionCount=%d, want 1/0",
			got.Status.RestartCount, got.Status.PreemptionCount)
	}
	if got.Status.Phase != trainjobv1alpha1.PhaseRecovering || got.Status.Reason != trainjobv1alpha1.ReasonExitCode {
		t.Fatalf("phase=%q reason=%q, want Recovering/ExitCode", got.Status.Phase, got.Status.Reason)
	}
	// Exactly one round ended across the conflict retry, and the task did not
	// reach a terminal phase.
	if n := roundTerminations(trainjobv1alpha1.ReasonExitCode) - roundBefore; n != 1 {
		t.Fatalf("round terminations across the conflict retry = %v, want 1", n)
	}
	if n := taskTerminal(trainjobv1alpha1.PhaseFailed, trainjobv1alpha1.ReasonRestartsExhausted) - terminalBefore; n != 0 {
		t.Fatalf("terminal transitions for a restarted round = %v, want 0", n)
	}
	if err := c.Get(context.Background(), tjKey, &still); !apierrors.IsNotFound(err) {
		t.Fatalf("TrainJob should be deleted after the outcome is persisted, err=%v", err)
	}
	if n := countEvents(drainEvents(rec), "RoundFailed"); n != 1 {
		t.Fatalf("RoundFailed events = %d, want 1", n)
	}
}

// The terminal transition of an exhausted task must also be counted once: the
// terminal counters are incremented inside the same decision that persists the
// phase, so a conflict retry must not count the exhaustion twice.
func TestTerminalMetricsAreCountedOnceAcrossConflictRetry(t *testing.T) {
	// MaxRestarts defaults to 3, so one more failed round exhausts the budget.
	tk, tj, pod := crashedWorkerTask("terminal-metrics", 3)
	c := conflictClient(t, tk, pod, tj, gpuNode("gn-a", 8))
	r := reconcilerFor(t, c)

	roundBefore := roundTerminations(trainjobv1alpha1.ReasonExitCode)
	terminalBefore := taskTerminal(trainjobv1alpha1.PhaseFailed, trainjobv1alpha1.ReasonRestartsExhausted)

	// Reconcile 1: the write that records the terminal phase is rejected.
	reconcileOnce(t, r, tk.Name)
	if got := roundTerminations(trainjobv1alpha1.ReasonExitCode) - roundBefore; got != 0 {
		t.Fatalf("round terminations after a lost status write = %v, want 0", got)
	}
	if got := taskTerminal(trainjobv1alpha1.PhaseFailed, trainjobv1alpha1.ReasonRestartsExhausted) - terminalBefore; got != 0 {
		t.Fatalf("terminal transitions after a lost status write = %v, want 0", got)
	}

	// Reconcile 2: the exhaustion is persisted and counted exactly once.
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainjobv1alpha1.PhaseFailed || got.Status.Reason != trainjobv1alpha1.ReasonRestartsExhausted {
		t.Fatalf("phase=%q reason=%q, want Failed/RestartsExhausted", got.Status.Phase, got.Status.Reason)
	}
	if n := roundTerminations(trainjobv1alpha1.ReasonExitCode) - roundBefore; n != 1 {
		t.Fatalf("round terminations across the conflict retry = %v, want 1", n)
	}
	if n := taskTerminal(trainjobv1alpha1.PhaseFailed, trainjobv1alpha1.ReasonRestartsExhausted) - terminalBefore; n != 1 {
		t.Fatalf("terminal transitions across the conflict retry = %v, want 1", n)
	}
}

// The stop path writes its status in Reconcile itself rather than inside the
// round helper, so it takes the other conflict route and needs the same
// once-only guarantee.
func TestStopMetricsAreCountedOnceAcrossConflictRetry(t *testing.T) {
	tk := task("stop-metrics", 1, 0)
	tk.Spec.Suspend = true
	c := conflictClient(t, tk)
	r := reconcilerFor(t, c)

	roundBefore := roundTerminations(trainjobv1alpha1.ReasonUserStopped)
	terminalBefore := taskTerminal(trainjobv1alpha1.PhaseStopped, trainjobv1alpha1.ReasonUserStopped)

	// Reconcile 1: the status write conflicts.
	reconcileOnce(t, r, tk.Name)
	if got := roundTerminations(trainjobv1alpha1.ReasonUserStopped) - roundBefore; got != 0 {
		t.Fatalf("round terminations after a lost status write = %v, want 0", got)
	}
	if got := taskTerminal(trainjobv1alpha1.PhaseStopped, trainjobv1alpha1.ReasonUserStopped) - terminalBefore; got != 0 {
		t.Fatalf("terminal transitions after a lost status write = %v, want 0", got)
	}

	// Reconcile 2: the stop is persisted and counted exactly once.
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainjobv1alpha1.PhaseStopped {
		t.Fatalf("phase = %q, want Stopped", got.Status.Phase)
	}
	if n := roundTerminations(trainjobv1alpha1.ReasonUserStopped) - roundBefore; n != 1 {
		t.Fatalf("round terminations across the conflict retry = %v, want 1", n)
	}
	if n := taskTerminal(trainjobv1alpha1.PhaseStopped, trainjobv1alpha1.ReasonUserStopped) - terminalBefore; n != 1 {
		t.Fatalf("terminal transitions across the conflict retry = %v, want 1", n)
	}
}

// Without a conflict the counters must still move exactly once per round, and a
// round that already settled must not be counted again by a later reconcile.
func TestRoundMetricsCountASettledRoundOnce(t *testing.T) {
	tk, tj, pod := crashedWorkerTask("settled-metrics", 0)
	r, c := newReconciler(t, tk, pod, tj, gpuNode("gn-a", 8))

	roundBefore := roundTerminations(trainjobv1alpha1.ReasonExitCode)
	terminalBefore := taskTerminal(trainjobv1alpha1.PhaseFailed, trainjobv1alpha1.ReasonRestartsExhausted)

	reconcileOnce(t, r, tk.Name)
	if n := roundTerminations(trainjobv1alpha1.ReasonExitCode) - roundBefore; n != 1 {
		t.Fatalf("round terminations = %v, want 1", n)
	}
	if n := taskTerminal(trainjobv1alpha1.PhaseFailed, trainjobv1alpha1.ReasonRestartsExhausted) - terminalBefore; n != 0 {
		t.Fatalf("terminal transitions for a restarted round = %v, want 0", n)
	}

	// The task is Recovering and backing off: the round is already settled, so a
	// second reconcile must not count it again.
	reconcileOnce(t, r, tk.Name)
	if got := getTask(t, c, tk.Name); got.Status.Phase != trainjobv1alpha1.PhaseRecovering {
		t.Fatalf("phase = %q, want Recovering", got.Status.Phase)
	}
	if n := roundTerminations(trainjobv1alpha1.ReasonExitCode) - roundBefore; n != 1 {
		t.Fatalf("round terminations after a second reconcile = %v, want 1", n)
	}
}

// A round that succeeds ends the task: one round termination and one terminal
// transition, no more.
func TestSuccessMetricsCountOnce(t *testing.T) {
	tk, tj, pod := crashedWorkerTask("success-metrics", 0)
	tj.Status.Conditions = []metav1.Condition{{
		Type: trainerv1alpha1.TrainJobComplete, Status: metav1.ConditionTrue, Reason: "Succeeded",
	}}
	r, c := newReconciler(t, tk, pod, tj, gpuNode("gn-a", 8))

	roundBefore := roundTerminations(trainjobv1alpha1.ReasonSucceeded)
	terminalBefore := taskTerminal(trainjobv1alpha1.PhaseSucceeded, trainjobv1alpha1.ReasonSucceeded)

	reconcileOnce(t, r, tk.Name)
	reconcileOnce(t, r, tk.Name)
	if got := getTask(t, c, tk.Name); got.Status.Phase != trainjobv1alpha1.PhaseSucceeded {
		t.Fatalf("phase = %q, want Succeeded", got.Status.Phase)
	}
	if n := roundTerminations(trainjobv1alpha1.ReasonSucceeded) - roundBefore; n != 1 {
		t.Fatalf("round terminations = %v, want 1", n)
	}
	if n := taskTerminal(trainjobv1alpha1.PhaseSucceeded, trainjobv1alpha1.ReasonSucceeded) - terminalBefore; n != 1 {
		t.Fatalf("terminal transitions = %v, want 1", n)
	}
}

// injectOneStatusConflict returns a client whose first TrainTask status write
// fails with a conflict, and the TrainJob key whose existence the tests check.
func injectOneStatusConflict(t *testing.T, s *runtime.Scheme, objs ...client.Object) client.Client {
	t.Helper()
	conflicted := false
	return withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainjobv1alpha1.TrainTask{}).
		WithObjects(objs...)).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if _, ok := obj.(*trainjobv1alpha1.TrainTask); ok && !conflicted {
					conflicted = true
					return apierrors.NewConflict(
						schema.GroupResource{Group: trainjobv1alpha1.GroupVersion.Group, Resource: trainTaskResource},
						obj.GetName(), errors.New("injected conflict"))
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if _, ok := obj.(*trainjobv1alpha1.TrainTask); ok && !conflicted {
					conflicted = true
					return apierrors.NewConflict(
						schema.GroupResource{Group: trainjobv1alpha1.GroupVersion.Group, Resource: trainTaskResource},
						obj.GetName(), errors.New("injected conflict"))
				}
				return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
}

// A lost status write on the max-runtime path must not delete the round before
// the terminal status is durable; the requeued reconcile settles it once.
func TestMaxRuntimeConflictKeepsRoundUntilPersisted(t *testing.T) {
	tk := task("conflict-maxrt", 1, 0)
	tk.Spec.RunID = 1
	tk.Status.RunID = 1
	tk.Spec.FaultTolerance.MaxRuntimeSeconds = 60
	tk.Status.Phase = trainjobv1alpha1.PhaseRunning
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tk.Status.MeteredSeconds = 120
	tj := &trainerv1alpha1.TrainJob{
		Name:      render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
		Namespace: tk.Namespace,
	}
	s := testScheme(t)
	ownRoundJobs([]client.Object{tk, tj})
	c := injectOneStatusConflict(t, s, tk, tj)
	r, _ := newReconciler(t)
	r.Client = c
	r.Scheme = s
	tjKey := types.NamespacedName{Namespace: tk.Namespace, Name: tj.Name}

	reconcileOnce(t, r, tk.Name)
	var still trainerv1alpha1.TrainJob
	if err := c.Get(context.Background(), tjKey, &still); err != nil {
		t.Fatalf("TrainJob must survive a lost terminal status write: %v", err)
	}

	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainjobv1alpha1.PhaseFailed || got.Status.Reason != trainjobv1alpha1.ReasonMaxRuntimeExceeded {
		t.Fatalf("phase=%q reason=%q, want Failed/MaxRuntimeExceeded", got.Status.Phase, got.Status.Reason)
	}
	if got.Status.PreemptionCount != 0 {
		t.Fatalf("preemptionCount=%d, want 0: the round must not read as platform-removed", got.Status.PreemptionCount)
	}
	if err := c.Get(context.Background(), tjKey, &still); !apierrors.IsNotFound(err) {
		t.Fatalf("TrainJob should be deleted once the terminal status is durable, err=%v", err)
	}
}

// Same ordering for a user stop: the round stays until the Stopped status is durable.
func TestStopConflictKeepsRoundUntilPersisted(t *testing.T) {
	tk := task("conflict-stop", 1, 0)
	tk.Spec.RunID = 1
	tk.Spec.Suspend = true
	tk.Status.RunID = 1
	tk.Status.Phase = trainjobv1alpha1.PhaseRunning
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tj := &trainerv1alpha1.TrainJob{
		Name:      render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
		Namespace: tk.Namespace,
	}
	s := testScheme(t)
	ownRoundJobs([]client.Object{tk, tj})
	c := injectOneStatusConflict(t, s, tk, tj)
	r, _ := newReconciler(t)
	r.Client = c
	r.Scheme = s
	tjKey := types.NamespacedName{Namespace: tk.Namespace, Name: tj.Name}

	reconcileOnce(t, r, tk.Name)
	var still trainerv1alpha1.TrainJob
	if err := c.Get(context.Background(), tjKey, &still); err != nil {
		t.Fatalf("TrainJob must survive a lost Stopped status write: %v", err)
	}

	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainjobv1alpha1.PhaseStopped {
		t.Fatalf("phase=%q, want Stopped", got.Status.Phase)
	}
	if err := c.Get(context.Background(), tjKey, &still); !apierrors.IsNotFound(err) {
		t.Fatalf("TrainJob should be deleted once Stopped is durable, err=%v", err)
	}
}
