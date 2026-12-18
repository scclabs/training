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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

func TestFailureBackoffJitterBounds(t *testing.T) {
	r := &TrainTaskReconciler{}
	base := 20 * time.Second
	seen := make(map[time.Duration]bool)
	for range 40 {
		d := r.applyBackoffJitter(base)
		if d < 16*time.Second || d > 24*time.Second {
			t.Fatalf("jittered backoff %v outside +-20%% window [16s, 24s]", d)
		}
		seen[d] = true
	}
	if len(seen) < 3 {
		t.Fatalf("expected randomized jitter spread across samples, got %d unique values", len(seen))
	}
	if capped := r.applyBackoffJitter(60 * time.Second); capped > 60*time.Second {
		t.Fatalf("jittered max backoff exceeded 60s cap: %v", capped)
	}
}

func TestJobSetExecutionBackendLifecycle(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "native-js",
		Namespace: testNamespace,
		UID:       types.UID("uid-native-js"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  testFeatureBusybox,
			Script: testEchoOKCmd,
			Roles:  []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 1}},
			RunID:  1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				AutoRestart: new(true),
				MaxRestarts: new(int32(2)),
			},
		},
	}

	r, c := newReconciler(t, tk)
	r.DefaultQueueName = "default-q"

	// 1. Creates suspended JobSet directly.
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseQueued {
		t.Fatalf("phase = %s, want Queued", got.Status.Phase)
	}

	roundName := render.JobSetName(tk, render.Round{RunID: 1, Round: 1})
	var js jobsetv1alpha2.JobSet
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: testNamespace, Name: roundName}, &js); err != nil {
		t.Fatalf("expected native JobSet %s: %v", roundName, err)
	}
	if js.Spec.Suspend == nil || !*js.Spec.Suspend {
		t.Fatal("expected JobSet to be created suspended when queue is configured")
	}

	// 2. Simulate Kueue admission + worker Running + JobSet Completed.
	js.Spec.Suspend = new(false)
	js.UID = types.UID("js-uid-1")
	if err := c.Update(t.Context(), &js); err != nil {
		t.Fatal(err)
	}
	pod := workerPod(tk.Name, 1, "gn-a")
	pod.Labels[render.RoleLabel] = testRoleWorker
	pod.Labels[render.RunIDLabel] = "1"
	pod.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if err := c.Create(t.Context(), pod); err != nil {
		t.Fatal(err)
	}

	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRunning {
		t.Fatalf("phase = %s, want Running", got.Status.Phase)
	}

	js.Status.Conditions = []metav1.Condition{{
		Type:   string(jobsetv1alpha2.JobSetCompleted),
		Status: metav1.ConditionTrue,
	}}
	if err := c.Update(t.Context(), &js); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseSucceeded {
		t.Fatalf("phase = %s, want Succeeded", got.Status.Phase)
	}
}

func TestDeleteFinishedTasksAfterSeconds(t *testing.T) {
	completedAt := metav1.NewTime(fixedNow.Add(-5 * time.Minute))
	tk := &trainingv1alpha1.TrainTask{
		Name:      "gc-done",
		Namespace: testNamespace,
		UID:       types.UID("uid-gc-done"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  testFeatureBusybox,
			Script: "echo done",
			Roles:  []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 1}},
			RunID:  1,
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:          trainingv1alpha1.PhaseSucceeded,
			RunID:          1,
			Round:          1,
			CompletionTime: &completedAt,
		},
	}

	r, c := newReconciler(t, tk)
	gcSec := int32(600) // 10m -> still 5m remaining
	r.DeleteFinishedTasksAfterSeconds = &gcSec

	res := reconcileOnce(t, r, tk.Name)
	if res.RequeueAfter != 5*time.Minute {
		t.Fatalf("requeueAfter = %v, want 5m", res.RequeueAfter)
	}
	_ = getTask(t, c, tk.Name) // must still exist

	// Advance clock past retention window -> CR is deleted.
	r.Now = func() time.Time { return fixedNow.Add(6 * time.Minute) }
	reconcileOnce(t, r, tk.Name)

	var check trainingv1alpha1.TrainTask
	err := c.Get(t.Context(), types.NamespacedName{Namespace: testNamespace, Name: tk.Name}, &check)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected finished TrainTask to be garbage-collected, got err=%v", err)
	}
}

func TestEqualStatusSemanticAndConditionChurn(t *testing.T) {
	t1 := metav1.NewTime(fixedNow)
	t2 := metav1.NewTime(fixedNow.Add(10 * time.Second))
	a := &trainingv1alpha1.TrainTaskStatus{
		Phase:             trainingv1alpha1.PhaseRunning,
		ResolvedTotalGPUs: 8,
		Conditions: []metav1.Condition{{
			Type:               trainingv1alpha1.ConditionWorkersReady,
			Status:             metav1.ConditionTrue,
			Reason:             "AllRunning",
			Message:            "ok",
			LastTransitionTime: t1,
		}},
	}
	b := a.DeepCopy()
	b.Conditions[0].LastTransitionTime = t2
	if !equalStatus(a, b) {
		t.Fatal("equalStatus should ignore condition LastTransitionTime-only churn")
	}
	b.ResolvedTotalGPUs = 16
	if equalStatus(a, b) {
		t.Fatal("equalStatus must detect scalar status field changes")
	}
}

func TestStartedRoundCacheLagAvoidsPhantomPreemption(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "cache-lag",
		Namespace: testNamespace,
		UID:       types.UID("uid-cache-lag"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  testFeatureBusybox,
			Script: "echo hi",
			Roles:  []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 1}},
			RunID:  1,
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:        trainingv1alpha1.PhaseQueued,
			RunID:        1,
			Round:        1,
			StartedRound: 1,
		},
	}

	// Cached client has only the TrainTask (JobSet not yet synced into informer cache).
	r, c := newReconciler(t, tk)

	// Uncached APIReader sees the owned JobSet already persisted in apiserver.
	js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{DefaultQueueName: "q"})
	js.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: trainingv1alpha1.GroupVersion.String(),
		Kind:       testTrainTaskKind,
		Name:       tk.Name,
		UID:        tk.UID,
		Controller: new(true),
	}}
	_, apiClient := newReconciler(t, tk.DeepCopy(), js)
	r.APIReader = apiClient

	res := reconcileOnce(t, r, tk.Name)
	if res.RequeueAfter != 200*time.Millisecond {
		t.Fatalf("expected 200ms cache-sync requeue, got %v", res.RequeueAfter)
	}
	got := getTask(t, c, tk.Name)
	if got.Status.PreemptionCount != 0 || got.Status.Round != 1 || got.Status.Phase != trainingv1alpha1.PhaseQueued {
		t.Fatalf("cache lag caused phantom preemption: phase=%s round=%d preemptions=%d",
			got.Status.Phase, got.Status.Round, got.Status.PreemptionCount)
	}
}

func TestRoundPodsIgnoresStaleTerminatingPodsBeforeNewJobSet(t *testing.T) {
	tk := task("recreated-task", 1, 1)
	stalePod := workerPod(tk.Name, 1, "gn-1")
	stalePod.Labels[jobsetv1alpha2.JobSetUIDKey] = "old-deleted-jobset-uid"
	now := metav1.Now()
	stalePod.DeletionTimestamp = &now
	stalePod.Finalizers = []string{"test/hold"}

	r, _ := newReconciler(t, tk, stalePod)
	// Before the recreated TrainTask's new JobSet exists, currentJobSet is "".
	pods, err := r.roundPods(t.Context(), tk, "", render.Round{RunID: 1, Round: 1})
	if err != nil {
		t.Fatalf("roundPods: %v", err)
	}
	if len(pods) != 0 {
		t.Fatalf("stale pod carrying old jobset-uid must be ignored when currentJobSet is empty, got %d pods", len(pods))
	}
}

func TestSuspendedTaskNeverDeletedByFinishedTaskGC(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "paused-task",
		Namespace: testNamespace,
		UID:       types.UID("uid-paused-task"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureBusybox,
			Script:  testEchoOKCmd,
			Roles:   []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 1}},
			RunID:   1,
			Suspend: true,
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase: trainingv1alpha1.PhaseRunning,
			RunID: 1,
			Round: 1,
		},
	}

	r, c := newReconciler(t, tk)
	gcSec := int32(60)
	r.DeleteFinishedTasksAfterSeconds = &gcSec

	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseStopped {
		t.Fatalf("phase = %s, want Stopped", got.Status.Phase)
	}
	if got.Status.CompletionTime != nil {
		t.Fatalf("suspended task must not stamp CompletionTime, got %v", got.Status.CompletionTime)
	}

	// Even hours later with DeleteFinishedTasksAfterSeconds=60s, the suspended task must remain intact.
	r.Now = func() time.Time { return fixedNow.Add(24 * time.Hour) }
	reconcileOnce(t, r, tk.Name)
	_ = getTask(t, c, tk.Name)
}

func TestDebugReleaseTokenEdgeTriggeredAcrossRounds(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "dbg-tok",
		Namespace: testNamespace,
		UID:       types.UID("uid-dbg-tok"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  testFeatureBusybox,
			Script: "exit 1",
			Roles:  []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 1}},
			RunID:  1,
			Debug:  &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 600},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:          trainingv1alpha1.PhaseDebugHolding,
			RunID:          1,
			Round:          1,
			StartedRound:   1,
			DebugHoldUntil: timePtr(fixedNow.Add(10 * time.Minute)),
		},
	}
	js1 := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
	r, c := newReconciler(t, tk, js1, gpuNode("gn-1", 1))

	// Release round 1 via releaseToken="tok-1" -> moves to Recovering round 2 and records observedDebugReleaseToken.
	cur := getTask(t, c, tk.Name)
	cur.Spec.Debug.ReleaseToken = "tok-1"
	if err := c.Update(t.Context(), cur); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Round != 2 ||
		got.Status.ObservedDebugReleaseToken != "tok-1" {
		t.Fatalf("after tok-1 release: phase=%s round=%d observed=%q",
			got.Status.Phase, got.Status.Round, got.Status.ObservedDebugReleaseToken)
	}

	// Simulate round 2 running and entering DebugHolding again: stale tok-1 must NOT auto-release round 2!
	got.Status.Phase = trainingv1alpha1.PhaseRunning
	got.Status.StartedRound = 2
	got.Status.NextRoundAfter = nil
	if err := c.Status().Update(t.Context(), got); err != nil {
		t.Fatal(err)
	}
	js2 := render.JobSet(got, render.Round{RunID: 1, Round: 2}, render.Options{})
	js2.UID = types.UID("js-uid-r2")
	js2.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: trainingv1alpha1.GroupVersion.String(),
		Kind:       testTrainTaskKind,
		Name:       got.Name,
		UID:        got.UID,
		Controller: new(true),
	}}
	if err := c.Create(t.Context(), js2); err != nil {
		t.Fatal(err)
	}
	pod2 := workerPod(got.Name, 2, "gn-1")
	pod2.Labels[render.RunIDLabel] = "1"
	pod2.Labels[render.RoleLabel] = testRoleWorker
	pod2.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js2.UID)
	pod2.Annotations = map[string]string{render.DebugHoldAnnotation: testBoolTrue}
	pod2.Status.Phase = corev1.PodRunning
	pod2.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:    render.NodeContainerName,
		Ready:   false,
		Started: new(true),
		State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(fixedNow.Add(-10 * time.Second))}},
	}}
	if err := c.Create(t.Context(), pod2); err != nil {
		t.Fatal(err)
	}

	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseDebugHolding {
		t.Fatalf("round 2 must enter DebugHolding despite previous tok-1, got phase=%s", got.Status.Phase)
	}
	// Reconciling again while releaseToken is still "tok-1" stays in DebugHolding.
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseDebugHolding {
		t.Fatalf("stale tok-1 must not release round 2, got phase=%s", got.Status.Phase)
	}

	// Setting a new token "tok-2" releases round 2 cleanly.
	got.Spec.Debug.ReleaseToken = "tok-2"
	if err := c.Update(t.Context(), got); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.ObservedDebugReleaseToken != "tok-2" {
		t.Fatalf("tok-2 failed to release round 2: phase=%s observed=%q", got.Status.Phase, got.Status.ObservedDebugReleaseToken)
	}
}

func TestAdmittedConditionPolarityAndMultiRoleStatusRoles(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "multi-status",
		Namespace: testNamespace,
		UID:       types.UID("uid-multi-status"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: testFeatureBusybox,
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:     testRoleHead,
					Replicas: 1,
					Script:   "echo head",
					Resources: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("2"),
						corev1.ResourceMemory: resource.MustParse("4Gi"),
					},
				},
				{
					Name:     testRoleWorker,
					Replicas: 2,
					Script:   "echo worker",
					Resources: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("16"),
						corev1.ResourceMemory: resource.MustParse("64Gi"),
						render.GPUKey:         resource.MustParse("4"),
					},
					NodeSelector: map[string]string{render.GPULabel: "NVIDIA-H100"},
				},
			},
			RunID: 1,
		},
	}

	r, c := newReconciler(t, tk)
	r.DefaultQueueName = "gpu-q"
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)

	// Queued -> Admitted=False (NotAdmitted), and no legacy "Queued" condition.
	if cond := meta.FindStatusCondition(got.Status.Conditions, trainingv1alpha1.ConditionAdmitted); cond == nil ||
		cond.Status != metav1.ConditionFalse || cond.Reason != trainingv1alpha1.ConditionReasonNotAdmitted {
		t.Fatalf("Admitted condition while queued = %+v, want False/NotAdmitted", cond)
	}
	if legacy := meta.FindStatusCondition(got.Status.Conditions, "Queued"); legacy != nil {
		t.Fatalf("unexpected legacy Queued condition: %+v", legacy)
	}
	// Multi-role heterogeneous task populates bounded status.roles[] and resolvedTotalGPUs.
	if len(got.Status.Roles) != 2 || got.Status.Roles[0].Name != testRoleHead ||
		got.Status.Roles[0].GPUs != 0 || got.Status.Roles[0].GPUType != "" ||
		got.Status.Roles[1].Name != testRoleWorker ||
		got.Status.Roles[1].GPUs != 4 || got.Status.Roles[1].GPUType != "NVIDIA-H100" ||
		got.Status.ResolvedTotalGPUs != 8 {
		t.Fatalf("unexpected status.roles=%+v resolvedTotalGPUs=%d", got.Status.Roles, got.Status.ResolvedTotalGPUs)
	}
}
