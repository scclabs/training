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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

// B01: CompletionPolicy: Leader follower deletion while leader completes must NOT be classified as Preempted.
func TestB01LeaderCompletionFollowerDeletionNotPreempted(t *testing.T) {
	tk := task("leader-done", 1, 0)
	tk.Spec.CompletionPolicy = trainingv1alpha1.CompletionPolicyLeader
	tk.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{Name: testRoleHead, Replicas: 1, Command: []string{"ray start --head"}},
		{Name: testRoleWorker, Replicas: 1, Command: []string{"ray start"}},
	}
	tk.Status.Phase = trainingv1alpha1.PhaseRunning
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	round := render.Round{RunID: 1, Round: 1}
	js := &jobsetv1alpha2.JobSet{Name: render.Names(tk.Name, round), Namespace: tk.Namespace}

	headPod := workerPod(tk.Name, 1, "gn-1")
	headPod.Name = tk.Name + "-head-0-0"
	headPod.Labels[render.RoleLabel] = "head"
	headPod.Status.Phase = corev1.PodSucceeded

	delNow := metav1.NewTime(fixedNow)
	followerPod := workerPod(tk.Name, 1, "gn-2")
	followerPod.Name = tk.Name + "-worker-0-0"
	followerPod.Labels[render.RoleLabel] = "worker"
	followerPod.DeletionTimestamp = &delNow
	followerPod.Finalizers = []string{testHoldFinalizer}
	followerPod.Status.Phase = corev1.PodRunning

	r, c := newReconciler(t, tk, js, headPod, followerPod, gpuNode("gn-1", 8), gpuNode("gn-2", 8))
	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.PreemptionCount != 0 {
		t.Fatalf("B01: follower deletion under CompletionPolicy=Leader wrongly charged preemptionCount=%d", got.Status.PreemptionCount)
	}
	if got.Status.Phase == trainingv1alpha1.PhaseRecovering {
		t.Fatalf("B01: task wrongly entered Recovering instead of waiting for JobSetCompleted")
	}
}

// B02: Task Service must be cleaned up when task enters Stopped/Terminal.
func TestB02ServiceCleanupOnStop(t *testing.T) {
	tk := freshTask("net-cleanup", 1, 0)
	tk.Spec.Ports = []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}}
	r, c := newReconciler(t, tk)

	// Initial reconcile creates Service.
	reconcileOnce(t, r, tk.Name)
	var svcs corev1.ServiceList
	if err := c.List(context.Background(), &svcs, client.InNamespace(testNamespace)); err != nil {
		t.Fatal(err)
	}
	if len(svcs.Items) != 1 {
		t.Fatalf("expected 1 Service, got %d", len(svcs.Items))
	}

	// Stopping the task cleans up Service.
	cur := getTask(t, c, tk.Name)
	cur.Spec.Suspend = true
	if err := c.Update(context.Background(), cur); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)
	if err := c.List(context.Background(), &svcs, client.InNamespace(testNamespace)); err != nil {
		t.Fatal(err)
	}
	if len(svcs.Items) != 0 {
		t.Fatalf("B02: expected Service cleaned up on Stopped, got %d", len(svcs.Items))
	}
}

// B03: InitContainer and Sidecar ImagePullBackOff/failure must fast-fail without blacklisting healthy node.
func TestB03InitContainerAndSidecarFastFailWithoutExcludingNode(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*corev1.Pod)
	}{
		{
			name: "initContainer ImagePullBackOff",
			mutate: func(p *corev1.Pod) {
				p.Status.Phase = corev1.PodPending
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{{
					Name:  "download-weights",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "pull failed"}},
				}}
			},
		},
		{
			name: "sidecar ErrImagePull",
			mutate: func(p *corev1.Pod) {
				p.Status.Phase = corev1.PodPending
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "tensorboard",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull", Message: "not found"}},
				}}
			},
		},
		{
			name: "initContainer non-zero exit",
			mutate: func(p *corev1.Pod) {
				p.Status.Phase = corev1.PodPending
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{{
					Name:  "setup",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2, Message: "bad config"}},
				}}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk := task("b03-case", 1, 0)
			tk.Status.Phase = trainingv1alpha1.PhaseStarting
			tk.Status.Round = 2
			tk.Status.StartedRound = 2
			js := &jobsetv1alpha2.JobSet{
				Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
			}
			pod := workerPod(tk.Name, 2, "gn-ok")
			tc.mutate(pod)
			r, c := newReconciler(t, tk, js, pod, gpuNode("gn-ok", 8))

			reconcileOnce(t, r, tk.Name)
			got := getTask(t, c, tk.Name)
			if got.Status.NodeFailureCount != 0 || len(got.Status.ExcludedNodes) != 0 {
				t.Fatalf("B03: user init/sidecar error must not blacklist node: nodeFail=%d excluded=%v",
					got.Status.NodeFailureCount, got.Status.ExcludedNodes)
			}
			if got.Status.RestartCount != 1 {
				t.Fatalf("B03: expected RestartCount=1, got %d (phase=%s reason=%s)",
					got.Status.RestartCount, got.Status.Phase, got.Status.Reason)
			}
		})
	}
}

// B08: Contextual grey-fault matching rejects false positives like "maxid" or "nccl_utils.py",
// and extractFirstFailure preserves hosting node even when termination-log is empty.
func TestB08GreyFaultPrecisionAndEmptyTerminationLog(t *testing.T) {
	falsePositives := []string{
		"ValueError: maxid exceeds vocabulary size",
		"File \"/app/nccl_utils.py\", line 42, in init_group: KeyError 'world_size'",
		"INFO: checking rdma availability",
		"RuntimeError: CUDA error: out of memory",
	}
	for _, msg := range falsePositives {
		if isSuspectedHardwareOrCommFault(msg) {
			t.Fatalf("B08 false positive on ordinary error: %q", msg)
		}
	}

	truePositives := []string{
		"NVRM: Xid 79: GPU has fallen off the bus",
		"NVRM: Xid (PCI:0000:1b:00): 79, GPU has fallen off the bus",
		"NCCL watchdog timeout waiting for collective",
		"CUDA error: uncorrectable ECC error encountered",
		"ibv_poll_cq failed with status transport retry exceeded",
		"HCCL error: communication timeout",
	}
	for _, msg := range truePositives {
		if !isSuspectedHardwareOrCommFault(msg) {
			t.Fatalf("B08 missed real hardware/comm fault: %q", msg)
		}
	}

	pods := []corev1.Pod{{
		Spec: corev1.PodSpec{NodeName: "gn-empty-log"},
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled", Message: ""},
				},
			}},
		},
	}}
	summary, node := extractFirstFailure(pods)
	if node != "gn-empty-log" || !strings.Contains(summary, "OOMKilled") {
		t.Fatalf("B08 extractFirstFailure = (%q, %q), want node gn-empty-log and OOMKilled summary", summary, node)
	}
}

// B10: resolveModelMounts must reject exact duplicate paths with volumes (PVC, ConfigMap, EmptyDir),
// while allowing valid nested sub-mounts such as /datasets/ds1 + /datasets/ds1/sub.
func TestB10ModelMountConflictAgainstVolumes(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*trainingv1alpha1.TrainTask)
	}{
		{
			name: "duplicates PVC volume mountPath",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
					Name: "ds1", MountPath: "/datasets/ds1",
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "ds-pvc"},
				}}
				tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testCacheName, MountPath: "/datasets/ds1"}}
			},
		},
		{
			name: "duplicates configMap volume mountPath",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
					Name: "cfg", MountPath: "/etc/train",
					ConfigMap: &corev1.ConfigMapVolumeSource{Name: "cm"},
				}}
				tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testCacheName, MountPath: "/etc/train"}}
			},
		},
		{
			name: "duplicates emptyDir volume mountPath",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
					Name: "scratch", MountPath: "/tmp/scratch",
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				}}
				tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testCacheName, MountPath: "/tmp/scratch"}}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk := freshTask("b10-overlap", 1, 1)
			tc.mutate(tk)
			r, c := newReconciler(t, tk, modelCache(testCacheName, "Ready", testClaimName, ""))
			reconcileOnce(t, r, tk.Name)
			cond := meta.FindStatusCondition(getTask(t, c, tk.Name).Status.Conditions, ConditionModelMountsReady)
			if cond == nil || cond.Reason != reasonMountPathConflict {
				t.Fatalf("B10 %s: condition = %+v, want MountPathConflict", tc.name, cond)
			}
		})
	}

	// Nested sub-mount under a PVC (/workspace + /workspace/models/qwen) is allowed.
	nested := freshTask("b10-nested-ok", 1, 1)
	nested.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name: "ws", MountPath: "/workspace",
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "ws-pvc"},
	}}
	nested.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testCacheName, MountPath: "/workspace/models/qwen"}}
	r, c := newReconciler(t, nested, modelCache(testCacheName, "Ready", testClaimName, ""))
	reconcileOnce(t, r, nested.Name)
	cond := meta.FindStatusCondition(getTask(t, c, nested.Name).Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("nested modelMount under PVC should succeed, got condition=%+v", cond)
	}
}

// B11: openSegmentFromPods uses container StartedAt (excluding image pull wait) instead of Pod StartTime.
func TestB11OpenSegmentUsesContainerStartedAt(t *testing.T) {
	podScheduled := fixedNow.Add(-10 * time.Minute)
	containerStarted := fixedNow.Add(-2 * time.Minute)
	pods := []corev1.Pod{{
		Status: corev1.PodStatus{
			StartTime: &metav1.Time{Time: podScheduled},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{
					Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(containerStarted)},
				},
			}},
		},
	}}
	tk := task("b11-meter", 2, 4)
	tk.Status.SegmentStartedAt = nil
	r, _ := newReconciler(t, tk)
	r.openSegmentFromPods(tk, pods, fixedNow)
	if tk.Status.SegmentStartedAt == nil || !tk.Status.SegmentStartedAt.Time.Equal(containerStarted) {
		t.Fatalf("B11: SegmentStartedAt = %v, want container StartedAt %v (not pod StartTime %v)",
			tk.Status.SegmentStartedAt, containerStarted, podScheduled)
	}
}

// B12: Exponential backoff applies across failure counts with cap.
func TestB12ExponentialBackoffForNodeFailureAndPreempted(t *testing.T) {
	if d := failureBackoff(1); d != 5*time.Second {
		t.Fatalf("B12 failureBackoff(1) = %v, want 5s", d)
	}
	if d := failureBackoff(3); d != 20*time.Second {
		t.Fatalf("B12 failureBackoff(3) = %v, want 20s", d)
	}
	if d := failureBackoff(4); d != 40*time.Second {
		t.Fatalf("B12 failureBackoff(4) = %v, want 40s", d)
	}
	if d := failureBackoff(20); d != 60*time.Second {
		t.Fatalf("B12 failureBackoff(20) cap = %v, want 60s", d)
	}
}

// B13: Creating a brand-new TrainTask with suspend=true must NOT emit a ghost UserStopped round termination.
func TestB13BeginRunWithSuspendTrueNoGhostTermination(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name: "b13-initial-suspended", Namespace: testNamespace, UID: "uid-b13",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureBusybox,
			Command: []string{testFeatureEchoCmd},
			Workers: new(int32(1)),
			RunID:   1,
			Suspend: true,
		},
	}
	r, c := newReconciler(t, tk)
	before := roundTerminations(trainingv1alpha1.ReasonUserStopped)

	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseStopped {
		t.Fatalf("phase = %q, want Stopped", got.Status.Phase)
	}
	if delta := roundTerminations(trainingv1alpha1.ReasonUserStopped) - before; delta != 0 {
		t.Fatalf("B13: initial suspend=true emitted %v ghost UserStopped round terminations, want 0", delta)
	}
}

// B14: trainTaskEventPredicate triggers reconcile on allowlisted Kueue annotation updates.
func TestB14PredicateTriggersOnAllowlistedKueueAnnotations(t *testing.T) {
	pred := trainTaskEventPredicate()
	oldT := task("b14", 1, 0)
	oldT.Generation = 1
	newT := oldT.DeepCopy()
	newT.Annotations = map[string]string{"kueue.x-k8s.io/max-exec-time-seconds": "3600"}
	if !pred.Update(event.UpdateEvent{ObjectOld: oldT, ObjectNew: newT}) {
		t.Fatal("B14: predicate must trigger on allowlisted Kueue annotation change")
	}
	unrelated := oldT.DeepCopy()
	unrelated.Annotations = map[string]string{"unrelated/note": "ignore"}
	if pred.Update(event.UpdateEvent{ObjectOld: oldT, ObjectNew: unrelated}) {
		t.Fatal("predicate should ignore unrelated annotation changes")
	}
}

// Native sidecar SIGTERM (exit 143) when main container finishes must NEVER be misclassified as StartupCheckFailed.
func TestNativeSidecarSIGTERMNotMisclassifiedAsStartupFailure(t *testing.T) {
	tk := task("sidecar-teardown", 2, 0)
	tk.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "metrics-sidecar", Image: testFeatureBusybox, Command: []string{testFeatureEchoCmd}, LeaderOnly: true,
	}}
	tk.Status.Phase = trainingv1alpha1.PhaseStarting
	tk.Status.Round = 2
	tk.Status.StartedRound = 2
	js := &jobsetv1alpha2.JobSet{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	headPod := workerPod(tk.Name, 2, "gn-ok")
	headPod.Status.Phase = corev1.PodRunning
	headPod.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		Name:  "metrics-sidecar",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 143, Reason: "Error"}},
	}}
	headPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  render.NodeContainerName,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"}},
	}}
	pendingFollower := workerPod(tk.Name, 2, "")
	pendingFollower.Name = tk.Name + "-node-0-1"
	pendingFollower.Status.Phase = corev1.PodPending

	r, c := newReconciler(t, tk, js, headPod, pendingFollower, gpuNode("gn-ok", 8))
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase == trainingv1alpha1.PhaseFailed || got.Status.Phase == trainingv1alpha1.PhaseRecovering {
		t.Fatalf("native sidecar SIGTERM teardown must not trigger StartupCheckFailed, got phase=%s reason=%s",
			got.Status.Phase, got.Status.Reason)
	}
}

// TestStartingRoundPrioritizesDoneOverAllRunning ensures a fast JobSet that completes
// before the Starting->Running transition is reconciled concludes immediately rather than
// getting stuck in Running until MaxRuntimeSeconds.
func TestStartingRoundPrioritizesDoneOverAllRunning(t *testing.T) {
	tk := task("fast-done", 1, 0)
	tk.Status.Phase = trainingv1alpha1.PhaseStarting
	tk.Status.StartedRound = 2
	tk.Status.StartingSince = timePtr(fixedNow.Add(-5 * time.Second))

	js := &jobsetv1alpha2.JobSet{
		Name:      render.Names(tk.Name, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
		Status: jobsetv1alpha2.JobSetStatus{
			Conditions: []metav1.Condition{{
				Type:   string(jobsetv1alpha2.JobSetCompleted),
				Status: metav1.ConditionTrue,
				Reason: "AllJobsCompleted",
			}},
		},
	}
	p := workerPod(tk.Name, 2, "gn-fast")
	p.Status.Phase = corev1.PodRunning
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  render.NodeContainerName,
		Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{
			StartedAt: metav1.NewTime(fixedNow.Add(-3 * time.Second)),
		}},
	}}

	r, c := newReconciler(t, tk, js, p, gpuNode("gn-fast", 8))
	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseSucceeded {
		t.Fatalf("phase = %s, want Succeeded when JobSet is already Completed while pod shows Running", got.Status.Phase)
	}
	if got.Status.MeteredSeconds != 3 {
		t.Fatalf("meteredSeconds = %d, want 3 anchored to container StartedAt", got.Status.MeteredSeconds)
	}
}

// TestBudgetExhaustedTerminalSchedulesAutoGC ensures Failed/Interrupted terminal tasks
// schedule RequeueAfter when DeleteFinishedTasksAfterSeconds is configured.
func TestBudgetExhaustedTerminalSchedulesAutoGC(t *testing.T) {
	tk := task("fail-gc", 1, 0)
	tk.Spec.FaultTolerance.AutoRestart = new(false)
	tk.Spec.FaultTolerance.MaxRestarts = new(int32(0))
	tk.Status.StartedRound = 2

	js := &jobsetv1alpha2.JobSet{
		Name:      render.Names(tk.Name, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
		Status: jobsetv1alpha2.JobSetStatus{
			Conditions: []metav1.Condition{{
				Type:   string(jobsetv1alpha2.JobSetFailed),
				Status: metav1.ConditionTrue,
				Reason: "Failed",
			}},
		},
	}
	r, c := newReconciler(t, tk, js)
	gcSec := int32(30)
	r.DeleteFinishedTasksAfterSeconds = &gcSec

	res := reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseFailed || got.Status.Reason != trainingv1alpha1.ReasonRestartsExhausted {
		t.Fatalf("unexpected terminal state: phase=%s reason=%s", got.Status.Phase, got.Status.Reason)
	}
	if res.RequeueAfter != 30*time.Second {
		t.Fatalf("RequeueAfter = %v, want 30s for DeleteFinishedTasksAfterSeconds GC", res.RequeueAfter)
	}
}

// FuzzIsSuspectedGreyFault ensures arbitrary log snippets never panic or blow up regex matching.
func FuzzIsSuspectedGreyFault(f *testing.F) {
	f.Add("NVRM: Xid 79: GPU has fallen off the bus")
	f.Add("NCCL watchdog timeout")
	f.Add("maxid=100 nccl_utils.py")
	f.Add(strings.Repeat("nccl ", 2000))
	f.Fuzz(func(_ *testing.T, s string) {
		_ = isSuspectedHardwareOrCommFault(s)
	})
}

var _ = apierrors.IsNotFound
