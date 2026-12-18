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

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

// foreignJobSet returns the round's JobSet controlled by some other
// TrainTask with the same name, e.g. one left behind by a deleted predecessor.
func foreignJobSet(tk *trainingv1alpha1.TrainTask) *jobsetv1alpha2.JobSet {
	return &jobsetv1alpha2.JobSet{
		Name:      render.JobSetName(tk, render.Round{RunID: tk.Status.RunID, Round: tk.Status.Round}),
		Namespace: tk.Namespace,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: trainingv1alpha1.GroupVersion.String(),
			Kind:       testTrainTaskKind,
			Name:       tk.Name,
			UID:        types.UID("uid-old-" + tk.Name),
			Controller: new(true),
		}},
	}
}

// A same-named JobSet owned by a deleted predecessor is not this round's
// object: it must not be observed, and its later removal is not a preemption.
func TestForeignJobSetIsNotPreemption(t *testing.T) {
	tk := task("reuse", 1, 0)
	tk.Status.StartedRound = 2
	stale := foreignJobSet(tk)
	r, c := newReconciler(t, tk, stale)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.PreemptionCount != 0 {
		t.Fatalf("preemptionCount = %d, want 0: a leftover object is not a preemption", got.Status.PreemptionCount)
	}
	if got.Status.Phase == trainingv1alpha1.PhaseRecovering {
		t.Fatalf("phase = %q, want the task not to recover from a foreign object", got.Status.Phase)
	}
	// The stale object is dropped so the next reconcile can create our own.
	var js jobsetv1alpha2.JobSet
	err := c.Get(t.Context(), client.ObjectKeyFromObject(stale), &js)
	if err == nil {
		t.Fatalf("foreign JobSet %s still exists, want it deleted", stale.Name)
	}
}

// A foreign object that is still terminating is left alone; the reconcile
// waits instead of deleting or adopting it.
func TestTerminatingForeignJobSetIsWaitedFor(t *testing.T) {
	tk := task("waiting", 1, 0)
	tk.Status.StartedRound = 2
	stale := foreignJobSet(tk)
	stale.Finalizers = []string{"test/block"}
	now := metav1.NewTime(time.Now())
	stale.DeletionTimestamp = &now
	r, c := newReconciler(t, tk, stale)

	res := reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.PreemptionCount != 0 {
		t.Fatalf("preemptionCount = %d, want 0", got.Status.PreemptionCount)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("RequeueAfter = %v, want a positive wait for the object to go", res.RequeueAfter)
	}
	var js jobsetv1alpha2.JobSet
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(stale), &js); err != nil {
		t.Fatalf("terminating JobSet was removed early: %v", err)
	}
}

// A leftover Job of the round (its JobSet already gone) blocks the start: the
// new JobSet would collide with the fixed Job name.
func TestOrphanJobBlocksStart(t *testing.T) {
	tk := task("orphan-job", 1, 0)
	tk.Status.Round = 1
	tk.Status.StartedRound = 0
	roundName := render.JobSetName(tk, render.Round{RunID: 1, Round: 1})
	stale := &batchv1.Job{}
	stale.Name = roundName + "-worker-0"
	stale.Namespace = tk.Namespace
	stale.Labels = map[string]string{"jobset.sigs.k8s.io/jobset-name": roundName}
	r, c := newReconciler(t, tk, stale)

	res := reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.StartedRound != 0 || got.Status.PreemptionCount != 0 {
		t.Fatalf("startedRound=%d preemptionCount=%d, want 0/0", got.Status.StartedRound, got.Status.PreemptionCount)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("RequeueAfter = %v, want a positive wait for the leftover", res.RequeueAfter)
	}
}

// A terminating pod left behind by the deleted predecessor carries the same
// task/round labels but another JobSet UID: it must not be read as this round's
// worker being evicted.
func TestLeftoverPodDoesNotPreempt(t *testing.T) {
	tk := task("stale-pod", 1, 0)
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	own := foreignJobSet(tk)
	own.OwnerReferences[0].UID = tk.UID
	own.UID = types.UID("js-current")

	pod := workerPod(tk.Name, 1, "gn-a")
	pod.Labels["jobset.sigs.k8s.io/jobset-uid"] = "js-current"
	pod.Labels["training.scclabs.dev/run-id"] = "1"

	stale := workerPod(tk.Name, 1, "gn-a")
	stale.Name = "stale-pod-r1-1-worker-0-0"
	stale.Labels["jobset.sigs.k8s.io/jobset-uid"] = "js-old"
	stale.Labels["training.scclabs.dev/run-id"] = "1"
	deletedAt := metav1.NewTime(fixedNow)
	stale.DeletionTimestamp = &deletedAt
	stale.Finalizers = []string{testHoldFinalizer}
	stale.Status.Phase = corev1.PodSucceeded

	r, c := newReconciler(t, tk, own, gpuNode("gn-a", 0), pod, stale)
	round := render.Round{RunID: 1, Round: 1}
	pods, err := r.roundPods(t.Context(), tk, own.UID, round)
	if err != nil {
		t.Fatal(err)
	}
	if len(pods) != 1 {
		t.Fatalf("roundPods = %d, want 1", len(pods))
	}

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.PreemptionCount != 0 {
		t.Fatalf("preemptionCount = %d, want 0: the stale pod is not this round's eviction", got.Status.PreemptionCount)
	}
	if got.Status.Round != 1 {
		t.Fatalf("round = %d, want 1 (phase=%s reason=%s restart=%d)", got.Status.Round,
			got.Status.Phase, got.Status.Reason, got.Status.RestartCount)
	}
}

// The round's own JobSet (matching UID) is observed as before.
func TestOwnedJobSetIsObserved(t *testing.T) {
	tk := task("owned", 1, 0)
	tk.Status.StartedRound = 2
	own := foreignJobSet(tk)
	own.OwnerReferences[0].UID = tk.UID
	r, c := newReconciler(t, tk, own)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.PreemptionCount != 0 {
		t.Fatalf("preemptionCount = %d, want 0", got.Status.PreemptionCount)
	}
	if got.Status.Round != 2 {
		t.Fatalf("round = %d, want 2: an owned round must not be restarted", got.Status.Round)
	}
	var js jobsetv1alpha2.JobSet
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(own), &js); err != nil {
		t.Fatalf("owned JobSet was removed: %v", err)
	}
}
