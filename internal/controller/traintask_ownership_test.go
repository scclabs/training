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

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

// foreignTrainJob returns the round's TrainJob controlled by some other
// TrainTask with the same name, e.g. one left behind by a deleted predecessor.
func foreignTrainJob(tk *trainjobv1alpha1.TrainTask) *trainerv1alpha1.TrainJob {
	// Keyed on purpose: govet's composites check wants field names for foreign
	// types, while embedlit would drop the keys of the embedded TypeMeta/ObjectMeta.
	return &trainerv1alpha1.TrainJob{ //nolint:modernize // see above
		TypeMeta: metav1.TypeMeta{},
		ObjectMeta: metav1.ObjectMeta{
			Name:      render.Names(tk.Name, render.Round{RunID: tk.Status.RunID, Round: tk.Status.Round}),
			Namespace: tk.Namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: trainjobv1alpha1.GroupVersion.String(),
				Kind:       testTrainTaskKind,
				Name:       tk.Name,
				UID:        types.UID("uid-old-" + tk.Name),
				Controller: new(true),
			}},
		},
		Spec:   trainerv1alpha1.TrainJobSpec{},
		Status: trainerv1alpha1.TrainJobStatus{},
	}
}

// A same-named TrainJob owned by a deleted predecessor is not this round's
// object: it must not be observed, and its later removal is not a preemption.
func TestForeignTrainJobIsNotPreemption(t *testing.T) {
	tk := task("reuse", 1, 0)
	tk.Status.StartedRound = 2
	stale := foreignTrainJob(tk)
	r, c := newReconciler(t, tk, stale)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.PreemptionCount != 0 {
		t.Fatalf("preemptionCount = %d, want 0: a leftover object is not a preemption", got.Status.PreemptionCount)
	}
	if got.Status.Phase == trainjobv1alpha1.PhaseRecovering {
		t.Fatalf("phase = %q, want the task not to recover from a foreign object", got.Status.Phase)
	}
	// The stale object is dropped so the next reconcile can create our own.
	var tj trainerv1alpha1.TrainJob
	err := c.Get(t.Context(), client.ObjectKeyFromObject(stale), &tj)
	if err == nil {
		t.Fatalf("foreign TrainJob %s still exists, want it deleted", stale.Name)
	}
}

// A foreign object that is still terminating is left alone; the reconcile
// waits instead of deleting or adopting it.
func TestTerminatingForeignTrainJobIsWaitedFor(t *testing.T) {
	tk := task("waiting", 1, 0)
	tk.Status.StartedRound = 2
	stale := foreignTrainJob(tk)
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
	var tj trainerv1alpha1.TrainJob
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(stale), &tj); err != nil {
		t.Fatalf("terminating TrainJob was removed early: %v", err)
	}
}

// foreignJobSet returns the round's JobSet whose controller owner is a TrainJob
// with the given name and UID.
func foreignJobSet(tk *trainjobv1alpha1.TrainTask, ownerName string, ownerUID types.UID) *jobsetv1alpha2.JobSet {
	// Keyed for the same reason as foreignTrainJob.
	return &jobsetv1alpha2.JobSet{ //nolint:modernize // embedded fields keep their keys
		TypeMeta: metav1.TypeMeta{},
		ObjectMeta: metav1.ObjectMeta{
			Name:      render.Names(tk.Name, render.Round{RunID: tk.Status.RunID, Round: tk.Status.Round}),
			Namespace: tk.Namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: trainerv1alpha1.GroupVersion.String(),
				Kind:       "TrainJob",
				Name:       ownerName,
				UID:        ownerUID,
				Controller: new(true),
			}},
		},
		Spec:   jobsetv1alpha2.JobSetSpec{},
		Status: jobsetv1alpha2.JobSetStatus{},
	}
}

// A leftover JobSet under the round's name, whose TrainJob is gone, blocks the
// start: Trainer would not be able to create its own and would later drop the
// round.
func TestOrphanJobSetBlocksStart(t *testing.T) {
	tk := task("orphan-js", 1, 0)
	tk.Status.Round = 1
	tk.Status.StartedRound = 0
	roundName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	stale := foreignJobSet(tk, roundName, types.UID("uid-dead"))
	r, c := newReconciler(t, tk, stale)

	res := reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.StartedRound != 0 || got.Status.PreemptionCount != 0 {
		t.Fatalf("startedRound=%d preemptionCount=%d, want 0/0", got.Status.StartedRound, got.Status.PreemptionCount)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("RequeueAfter = %v, want a positive wait for the leftover", res.RequeueAfter)
	}
	var tjs trainerv1alpha1.TrainJobList
	if err := c.List(t.Context(), &tjs); err != nil {
		t.Fatalf("list trainjobs: %v", err)
	}
	for _, tj := range tjs.Items {
		if tj.Name == roundName && metav1.IsControlledBy(&tj, got) {
			t.Fatalf("TrainJob %s was created while its JobSet was a leftover", tj.Name)
		}
	}
}

// A leftover TrainingRuntime under the round's name blocks the start as well;
// startRound would otherwise return an error on every retry.
func TestOrphanRuntimeBlocksStart(t *testing.T) {
	tk := task("orphan-rt", 1, 0)
	tk.Status.Round = 1
	tk.Status.StartedRound = 0
	stale := &trainerv1alpha1.TrainingRuntime{}
	stale.Name = render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	stale.Namespace = tk.Namespace
	stale.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: trainjobv1alpha1.GroupVersion.String(), Kind: testTrainTaskKind,
		Name: tk.Name, UID: types.UID("uid-dead"), Controller: new(true),
	}}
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

// A leftover Job of the round (its JobSet already gone) blocks the start: the
// new JobSet would collide with the fixed Job name.
func TestOrphanJobBlocksStart(t *testing.T) {
	tk := task("orphan-job", 1, 0)
	tk.Status.Round = 1
	tk.Status.StartedRound = 0
	roundName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	stale := &batchv1.Job{}
	stale.Name = roundName + "-node-0"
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
	own := foreignTrainJob(tk)
	own.OwnerReferences[0].UID = tk.UID
	own.UID = types.UID("uid-job-current")

	js := foreignJobSet(tk, own.Name, own.UID)
	js.UID = types.UID("js-current")

	pod := workerPod(tk.Name, 1, "gn-a")
	pod.Labels["jobset.sigs.k8s.io/jobset-uid"] = "js-current"
	pod.Labels["trainjob.scclabs.dev/run-id"] = "1"

	stale := workerPod(tk.Name, 1, "gn-a")
	stale.Name = "stale-pod-r1-1-node-0-0"
	stale.Labels["jobset.sigs.k8s.io/jobset-uid"] = "js-old"
	stale.Labels["trainjob.scclabs.dev/run-id"] = "1"
	deletedAt := metav1.NewTime(fixedNow)
	stale.DeletionTimestamp = &deletedAt
	stale.Finalizers = []string{testHoldFinalizer}
	stale.Status.Phase = corev1.PodSucceeded

	r, c := newReconciler(t, tk, own, js, gpuNode("gn-a", 0), pod, stale)
	gotTJ := &trainerv1alpha1.TrainJob{}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(own), gotTJ); err != nil {
		t.Fatal(err)
	}
	round := render.Round{RunID: 1, Round: 1}
	jsUID, err := r.roundBackend().ResolveJobSetUID(t.Context(), tk, roundHandle{uid: gotTJ.UID}, round)
	if err != nil {
		t.Fatal(err)
	}
	pods, err := r.roundPods(t.Context(), tk, jsUID, round)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("uid=%q jobsetOwner=%q pods=%d", gotTJ.UID, js.OwnerReferences[0].UID, len(pods))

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

// The round's own TrainJob (matching UID) is observed as before.
func TestOwnedTrainJobIsObserved(t *testing.T) {
	tk := task("owned", 1, 0)
	tk.Status.StartedRound = 2
	own := foreignTrainJob(tk)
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
	var tj trainerv1alpha1.TrainJob
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(own), &tj); err != nil {
		t.Fatalf("owned TrainJob was removed: %v", err)
	}
}
