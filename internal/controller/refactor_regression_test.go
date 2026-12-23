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
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

// A1/C1: prepareAndStartRound sweeps stale owned JobSets left behind after a controller crash.
func TestPrepareAndStartRoundSweepsStaleJobSet(t *testing.T) {
	tk := task("stale-sweep", 1, 0)
	tk.Status.Phase = trainingv1alpha1.PhaseRecovering
	tk.Status.Round = 3
	tk.Status.StartedRound = 0

	staleJS := &jobsetv1alpha2.JobSet{
		Name:      render.JobSetName(tk, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
		Labels:    render.ObjectLabels(tk.Name, render.Round{RunID: 1, Round: 2}),
	}
	r, c := newReconciler(t, tk, staleJS)

	reconcileOnce(t, r, tk.Name)

	var checkStale jobsetv1alpha2.JobSet
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: tk.Namespace, Name: staleJS.Name}, &checkStale); !apierrors.IsNotFound(err) {
		t.Fatalf("expected stale round-2 JobSet to be deleted before starting round 3, got err=%v", err)
	}
	var checkNew jobsetv1alpha2.JobSet
	newName := render.JobSetName(tk, render.Round{RunID: 1, Round: 3})
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: tk.Namespace, Name: newName}, &checkNew); err != nil {
		t.Fatalf("expected round-3 JobSet to be created, got err=%v", err)
	}
}

// A1/C2: Invalid rerun (spec.runID incremented with policy-violating spec) preserves active run intact.
func TestInvalidRerunPreservesActiveRun(t *testing.T) {
	tk := task("atomic-rerun", 1, 0)
	tk.Status.StartedRound = 2
	tk.Spec.RunID = 2
	tk.Spec.PriorityClassName = "system-cluster-critical"

	oldJS := &jobsetv1alpha2.JobSet{
		Name:      render.JobSetName(tk, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
		Labels:    render.ObjectLabels(tk.Name, render.Round{RunID: 1, Round: 2}),
	}
	r, c := newReconciler(t, tk, oldJS)
	r.DeniedPriorityClasses = []string{"system-cluster-critical", "system-node-critical"}

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.RunID != 1 {
		t.Fatalf("invalid rerun mutated status.runID = %d, want 1 preserved", got.Status.RunID)
	}
	if !meta.IsStatusConditionFalse(got.Status.Conditions, trainingv1alpha1.ConditionSpecValid) {
		t.Fatalf("expected SpecValid=False condition, got %+v", got.Status.Conditions)
	}
	var checkOld jobsetv1alpha2.JobSet
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: tk.Namespace, Name: oldJS.Name}, &checkOld); err != nil {
		t.Fatalf("invalid rerun must NOT delete active run-1 JobSet, got err=%v", err)
	}
}

// A2: Grey hardware/collective fault classifies as ReasonNodeFailure and bypasses FastFailExitCodes.
func TestGreyFaultBypassesFastFailExitCodes(t *testing.T) {
	tk := task("grey-fastfail", 2, 0)
	tk.Status.StartedRound = 2
	tk.Spec.FaultTolerance.FastFailExitCodes = []int32{1, 134}

	pod0 := workerPod(tk.Name, 2, "gn-xid")
	pod0.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: render.NodeContainerName,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   134,
					Message:    "NVRM: Xid 79: GPU has fallen off the bus",
					FinishedAt: metav1.NewTime(fixedNow),
				},
			},
		}},
	}
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, pod0, js, gpuNode("gn-xid", 8))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
		t.Fatalf("phase=%s reason=%s, want Recovering/NodeFailure (must not FastFailExitCode on Xid)",
			got.Status.Phase, got.Status.Reason)
	}
	if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 || !slices.Contains(got.Status.ExcludedNodes, "gn-xid") {
		t.Fatalf("unexpected recovery state: nf=%d restarts=%d excluded=%v",
			got.Status.NodeFailureCount, got.Status.RestartCount, got.Status.ExcludedNodes)
	}
}

// A3/E1: NodeReady=Unknown triggers predicate, schedules RequeueAfter for grace period, and recovers after expiry.
func TestNodeUnknownTransitionPredicateAndGraceRequeue(t *testing.T) {
	tk := task("unknown-node", 1, 0)
	tk.Status.StartedRound = 2
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	pod := workerPod(tk.Name, 2, "gn-unk")
	nOld := gpuNode("gn-unk", 8)
	nNew := gpuNode("gn-unk", 8)
	nNew.Status.Conditions = []corev1.NodeCondition{{
		Type:               corev1.NodeReady,
		Status:             corev1.ConditionUnknown,
		LastTransitionTime: metav1.NewTime(fixedNow.Add(-20 * time.Second)),
	}}

	r, c := newReconciler(t, tk, js, pod, nNew)
	pred := r.nodeHealthTransitionPredicate()
	if !pred.Update(event.UpdateEvent{ObjectOld: nOld, ObjectNew: nNew}) {
		t.Fatal("nodeHealthTransitionPredicate must fire on Ready=True -> Ready=Unknown transition")
	}

	// Within 1m grace (elapsed 20s): stays Running, but schedules RequeueAfter (~41s).
	res := reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRunning {
		t.Fatalf("phase=%s during Unknown grace, want Running", got.Status.Phase)
	}
	if res.RequeueAfter <= 0 || res.RequeueAfter > nodeUnknownGrace {
		t.Fatalf("expected RequeueAfter within grace window, got %v", res.RequeueAfter)
	}

	// Advance clock past grace window -> excludes node and transitions to Recovering(NodeFailure).
	r.Now = func() time.Time { return fixedNow.Add(50 * time.Second) }
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Reason != trainingv1alpha1.ReasonNodeFailure ||
		!slices.Contains(got.Status.ExcludedNodes, "gn-unk") {
		t.Fatalf("after Unknown grace expiry: phase=%s reason=%s excluded=%v",
			got.Status.Phase, got.Status.Reason, got.Status.ExcludedNodes)
	}
}

// A5: StartupTimeout excludes only minority straggler nodes, never poisoning healthy nodes on global outage.
func TestStartupTimeoutStragglerHeuristic(t *testing.T) {
	t.Run("minority straggler excluded when peers are Ready", func(t *testing.T) {
		tk := task("straggler-4", 4, 0)
		tk.Status.Phase = trainingv1alpha1.PhaseStarting
		tk.Status.Round = 1
		tk.Status.StartedRound = 1
		tk.Status.StartingSince = timePtr(fixedNow.Add(-20 * time.Minute))
		js := &jobsetv1alpha2.JobSet{
			Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
		}
		objs := make([]client.Object, 0, 10)
		objs = append(objs, tk, js)
		for i := range 3 {
			nodeName := "gn-ok-" + string(rune('0'+i))
			p := workerPod(tk.Name, 1, nodeName)
			p.Name = tk.Name + "-w-" + string(rune('0'+i))
			p.Annotations["batch.kubernetes.io/job-completion-index"] = string(rune('0' + i))
			objs = append(objs, p, gpuNode(nodeName, 8))
		}
		stuck := workerPod(tk.Name, 1, "gn-stuck")
		stuck.Name = tk.Name + "-w-3"
		stuck.Annotations["batch.kubernetes.io/job-completion-index"] = "3"
		stuck.Status = corev1.PodStatus{Phase: corev1.PodPending}
		objs = append(objs, stuck, gpuNode("gn-stuck", 8))

		r, c := newReconciler(t, objs...)
		reconcileOnce(t, r, tk.Name)

		got := getTask(t, c, tk.Name)
		if got.Status.Reason != trainingv1alpha1.ReasonStartupCheckFailed {
			t.Fatalf("reason=%q, want StartupCheckFailed", got.Status.Reason)
		}
		if !slices.Equal(got.Status.ExcludedNodes, []string{"gn-stuck"}) {
			t.Fatalf("excludedNodes=%v, want [gn-stuck]", got.Status.ExcludedNodes)
		}
	})

	t.Run("global outage with 0 ready pods does not poison nodes", func(t *testing.T) {
		tk := task("global-outage", 4, 0)
		tk.Status.Phase = trainingv1alpha1.PhaseStarting
		tk.Status.Round = 1
		tk.Status.StartedRound = 1
		tk.Status.StartingSince = timePtr(fixedNow.Add(-20 * time.Minute))
		js := &jobsetv1alpha2.JobSet{
			Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
		}
		objs := make([]client.Object, 0, 10)
		objs = append(objs, tk, js)
		for i := range 4 {
			nodeName := "gn-all-" + string(rune('0'+i))
			p := workerPod(tk.Name, 1, nodeName)
			p.Name = tk.Name + "-w-" + string(rune('0'+i))
			p.Status = corev1.PodStatus{Phase: corev1.PodPending}
			objs = append(objs, p, gpuNode(nodeName, 8))
		}
		r, c := newReconciler(t, objs...)
		reconcileOnce(t, r, tk.Name)

		got := getTask(t, c, tk.Name)
		if got.Status.Reason != trainingv1alpha1.ReasonStartupCheckFailed {
			t.Fatalf("reason=%q, want StartupCheckFailed", got.Status.Reason)
		}
		if len(got.Status.ExcludedNodes) != 0 {
			t.Fatalf("global startup outage must NOT exclude nodes, got %v", got.Status.ExcludedNodes)
		}
	})
}

// B1: Cached JobFailed condition fast-fails with 0 APIReader calls; event polling skips <5s and backs off.
func TestDetectJobCreationFailureZeroAPIFastPathAndBackoff(t *testing.T) {
	tk := task("job-cond-fastpath", 1, 0)
	tk.Spec.FaultTolerance = trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))}
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tk.Status.Phase = trainingv1alpha1.PhaseStarting
	tk.Status.StartingSince = timePtr(fixedNow.Add(-1 * time.Second))

	jsName := render.JobSetName(tk, render.Round{RunID: 1, Round: 1})
	js := &jobsetv1alpha2.JobSet{
		Name: jsName, Namespace: tk.Namespace, UID: "uid-js-fast",
		Labels: render.ObjectLabels(tk.Name, render.Round{RunID: 1, Round: 1}),
	}
	job := &batchv1.Job{
		Name: jsName + "-worker-0", Namespace: tk.Namespace,
		Labels: map[string]string{jobsetv1alpha2.JobSetNameKey: jsName},
		Status: batchv1.JobStatus{
			Conditions: []batchv1.JobCondition{{
				Type:    batchv1.JobFailed,
				Status:  corev1.ConditionTrue,
				Message: `pods is forbidden: violates PodSecurity "restricted"`,
			}},
		},
	}

	var apiReads atomic.Int32
	ownRoundJobs([]client.Object{tk, js})
	s := testScheme(t)
	c := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
		WithObjects(tk, js, job)).Build()
	countingAPI := fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			apiReads.Add(1)
			return cl.List(ctx, list, opts...)
		},
	}).Build()

	r := &TrainTaskReconciler{
		Client:    c,
		APIReader: countingAPI,
		Scheme:    s,
		Now:       func() time.Time { return fixedNow },
	}
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseFailed || apiReads.Load() != 0 {
		t.Fatalf("phase=%s apiReads=%d, want Failed with 0 APIReader calls", got.Status.Phase, apiReads.Load())
	}

	// Verify exponential backoff 5s -> 10s -> 20s -> 30s.
	allowed, d1 := r.allowEventCheck("ns/js/u1", fixedNow)
	if !allowed || d1 != 5*time.Second {
		t.Fatalf("first check = (%v, %v), want (true, 5s)", allowed, d1)
	}
	if allowed2, _ := r.allowEventCheck("ns/js/u1", fixedNow.Add(2*time.Second)); allowed2 {
		t.Fatal("check within backoff window must be throttled")
	}
	allowed, d2 := r.allowEventCheck("ns/js/u1", fixedNow.Add(5*time.Second))
	if !allowed || d2 != 10*time.Second {
		t.Fatalf("second check = (%v, %v), want (true, 10s)", allowed, d2)
	}
	allowed, d3 := r.allowEventCheck("ns/js/u1", fixedNow.Add(15*time.Second))
	if !allowed || d3 != 20*time.Second {
		t.Fatalf("third check = (%v, %v), want (true, 20s)", allowed, d3)
	}
	allowed, d4 := r.allowEventCheck("ns/js/u1", fixedNow.Add(35*time.Second))
	if !allowed || d4 != 30*time.Second {
		t.Fatalf("fourth check = (%v, %v), want (true, 30s)", allowed, d4)
	}
}

// C4/C6/E5/E6/E7: Regression checks for Kueue Admitted event, JobSet predicate, roleStartupTimeout,
// updateStartingStep ordering, and ensureTaskServices error propagation.
func TestEdgeCaseRegressions(t *testing.T) {
	// C4: No fake "Kueue admitted the JobSet" event when queueing is disabled.
	tk := task("no-queue-admit", 1, 0)
	tk.Status.Phase = trainingv1alpha1.PhaseQueued
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
	}
	rec := events.NewFakeRecorder(8)
	r, c := newReconciler(t, tk, js)
	r.Recorder = rec
	reconcileOnce(t, r, tk.Name)
	evts := drainEvents(rec)
	if countEvents(evts, "Admitted") != 0 {
		t.Fatalf("queueing disabled must NOT emit fake Kueue Admitted event, got %v", evts)
	}
	got := getTask(t, c, tk.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, trainingv1alpha1.ConditionAdmitted)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Message != "queueing disabled" {
		t.Fatalf("Admitted condition = %+v, want True('queueing disabled')", cond)
	}

	// C6: jobSetEventPredicate detects ReplicatedJobsStatus counter change at same slice length.
	jsOld := &jobsetv1alpha2.JobSet{
		Status: jobsetv1alpha2.JobSetStatus{
			ReplicatedJobsStatus: []jobsetv1alpha2.ReplicatedJobStatus{{Name: testRoleHead, Ready: 0, Active: 1}},
		},
	}
	jsNew := &jobsetv1alpha2.JobSet{
		Status: jobsetv1alpha2.JobSetStatus{
			ReplicatedJobsStatus: []jobsetv1alpha2.ReplicatedJobStatus{{Name: testRoleHead, Ready: 1, Active: 1}},
		},
	}
	if !jobSetEventPredicate().Update(event.UpdateEvent{ObjectOld: jsOld, ObjectNew: jsNew}) {
		t.Fatal("jobSetEventPredicate must fire when ReplicatedJobsStatus.Ready changes")
	}

	// E5: roleStartupTimeout ignores sidecars scoped to other roles.
	multi := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			FaultTolerance: trainingv1alpha1.FaultTolerance{StartupTimeoutSeconds: new(int64(300))},
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: testRoleHead, Replicas: 1},
				{Name: testRoleWorker, Replicas: 2},
			},
			Sidecars: []trainingv1alpha1.SidecarSpec{{
				Name:  "slow-sidecar",
				Roles: []string{testRoleHead},
				ReadyCheck: &trainingv1alpha1.ReadyCheckSpec{
					PeriodSeconds:    60,
					FailureThreshold: 30,
				},
			}},
		},
	}
	if d := roleStartupTimeout(multi, &multi.Spec.Roles[1]); d != 300*time.Second {
		t.Fatalf("worker roleStartupTimeout = %v, want 300s (head-only sidecar must not inflate worker timeout)", d)
	}
	if d := roleStartupTimeout(multi, &multi.Spec.Roles[0]); d <= 300*time.Second {
		t.Fatalf("head roleStartupTimeout = %v, want > 300s from head sidecar readyCheck", d)
	}

	// E6: updateStartingStep forces StepAllocatingResources when any pod is Unschedulable regardless of order.
	pUnsched := &corev1.Pod{
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
			}},
		},
	}
	pRunning := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	r.updateStartingStep(tk, []*corev1.Pod{pUnsched, pRunning})
	if tk.Status.StartingStep != trainingv1alpha1.StepAllocatingResources {
		t.Fatalf("StartingStep = %q, want AllocatingResources when pod[0] is Unschedulable and pod[1] is Running", tk.Status.StartingStep)
	}

	// E7: ensureTaskServices propagates obsolete Service deletion failure.
	obsoleteSvc := &corev1.Service{
		Name:      "old-svc",
		Namespace: tk.Namespace,
		Labels:    map[string]string{render.TaskLabel: tk.Name},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: trainingv1alpha1.GroupVersion.String(),
			Kind:       "TrainTask",
			Name:       tk.Name,
			UID:        tk.UID,
			Controller: new(true),
		}},
	}
	errClient := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(tk, obsoleteSvc).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.DeleteOption) error {
				return errors.New("simulated delete failure")
			},
		})).Build()
	rErr := &TrainTaskReconciler{Client: errClient, Scheme: testScheme(t)}
	if err := rErr.ensureTaskServices(context.Background(), tk, render.Round{RunID: 1, Round: 1}); err == nil ||
		!strings.Contains(err.Error(), "simulated delete failure") {
		t.Fatalf("ensureTaskServices should propagate delete error, got %v", err)
	}
}
