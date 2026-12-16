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
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrl "sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/batch"
)

func reconcileGroup(t *testing.T, r *TrainTaskGroupReconciler, name string) {
	t.Helper()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		Namespace: testNamespace, Name: name,
	}); err != nil {
		t.Fatalf("reconcile group %s: %v", name, err)
	}
}

func getGroup(t *testing.T, c client.Client, name string) *trainingv1alpha1.TrainTaskGroup {
	t.Helper()
	var g trainingv1alpha1.TrainTaskGroup
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: name}, &g); err != nil {
		t.Fatalf("get group: %v", err)
	}
	return &g
}

func listGroupTasks(t *testing.T, c client.Client) []trainingv1alpha1.TrainTask {
	t.Helper()
	var list trainingv1alpha1.TrainTaskList
	if err := c.List(context.Background(), &list, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("list tasks: %v", err)
	}
	return list.Items
}

func TestTrainTaskGroupExplicitMembers(t *testing.T) {
	largeImg := "pytorch/pytorch:2.5.0"
	grp := &trainingv1alpha1.TrainTaskGroup{
		ObjectMeta: metaObj("members-grp"),
		Spec: trainingv1alpha1.TrainTaskGroupSpec{
			Template: trainingv1alpha1.TrainTaskSpec{
				Image:           sweepImage,
				Command:         []string{testTrainCommand},
				InstanceTypeRef: testInstanceType,
			},
			Members: []trainingv1alpha1.TrainTaskGroupMember{
				{Name: "baseline", Spec: trainingv1alpha1.TrainTaskSpecOverride{Command: []string{"python train.py --arch base"}}},
				{Name: "large", Spec: trainingv1alpha1.TrainTaskSpecOverride{Image: &largeImg, Command: []string{"python train.py --arch large"}}},
			},
		},
	}
	r, c := newGroupReconciler(t, grp)
	reconcileGroup(t, r, "members-grp")

	tasks := listGroupTasks(t, c)
	if len(tasks) != 2 {
		t.Fatalf("created %d TrainTasks, want 2", len(tasks))
	}
	byName := map[string]trainingv1alpha1.TrainTask{}
	for _, tk := range tasks {
		byName[tk.Name] = tk
	}
	baseline, ok := byName[batch.MemberName("members-grp", "baseline")]
	if !ok {
		t.Fatalf("missing child for member baseline, have %v", byName)
	}
	if baseline.Spec.Image != sweepImage || baseline.Spec.InstanceTypeRef != testInstanceType {
		t.Fatalf("baseline did not inherit template: %+v", baseline.Spec)
	}
	if baseline.Spec.Command[0] != "python train.py --arch base" {
		t.Fatalf("baseline command = %v, want member override", baseline.Spec.Command)
	}
	large, ok := byName[batch.MemberName("members-grp", "large")]
	if !ok {
		t.Fatalf("missing child for member large")
	}
	if large.Spec.Image != largeImg {
		t.Fatalf("large image = %q, want member override", large.Spec.Image)
	}
	if baseline.Labels[GroupLabel] != "members-grp" {
		t.Fatalf("child missing group label: %+v", baseline.Labels)
	}
	if !metav1IsControlledBy(&baseline, grp) {
		t.Fatalf("child %s has no controller reference to group", baseline.Name)
	}

	g := getGroup(t, c, "members-grp")
	if g.Status.TotalTasks != 2 || g.Status.QueuedTasks != 2 || g.Status.Phase != trainingv1alpha1.GroupPhasePending {
		t.Fatalf("status = %+v, want total=2 queued=2 phase=Pending", g.Status)
	}
}

func TestTrainTaskGroupInvalidSpecFailsWithoutChildren(t *testing.T) {
	validTemplate := trainingv1alpha1.TrainTaskSpec{Image: sweepImage, Command: []string{testTrainCommand}}
	tests := []struct {
		name string
		spec trainingv1alpha1.TrainTaskGroupSpec
	}{
		{
			name: "no members",
			spec: trainingv1alpha1.TrainTaskGroupSpec{Template: validTemplate},
		},
		{
			name: "duplicate member names",
			spec: trainingv1alpha1.TrainTaskGroupSpec{
				Template: validTemplate,
				Members: []trainingv1alpha1.TrainTaskGroupMember{
					{Name: "dup"},
					{Name: "dup"},
				},
			},
		},
		{
			name: "template without command",
			spec: trainingv1alpha1.TrainTaskGroupSpec{
				Template: trainingv1alpha1.TrainTaskSpec{Image: sweepImage},
				Members:  []trainingv1alpha1.TrainTaskGroupMember{{Name: "a"}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			grp := &trainingv1alpha1.TrainTaskGroup{ObjectMeta: metaObj("bad-grp"), Spec: tt.spec}
			r, c := newGroupReconciler(t, grp)
			reconcileGroup(t, r, "bad-grp")

			if n := len(listGroupTasks(t, c)); n != 0 {
				t.Fatalf("created %d children for invalid spec, want 0", n)
			}
			g := getGroup(t, c, "bad-grp")
			if g.Status.Phase != trainingv1alpha1.GroupPhaseFailed {
				t.Fatalf("phase = %q, want Failed", g.Status.Phase)
			}
			cond := meta.FindStatusCondition(g.Status.Conditions, condGroupReady)
			if cond == nil || cond.Reason != "InvalidSpec" || cond.Status != "False" {
				t.Fatalf("Ready condition = %+v, want False/InvalidSpec", cond)
			}
		})
	}
}

func TestTrainTaskGroupChildFailureSummary(t *testing.T) {
	grp := &trainingv1alpha1.TrainTaskGroup{
		ObjectMeta: metaObj("fail-grp"),
		Spec: trainingv1alpha1.TrainTaskGroupSpec{
			Template: trainingv1alpha1.TrainTaskSpec{Image: sweepImage, Command: []string{testTrainCommand}},
			Members: []trainingv1alpha1.TrainTaskGroupMember{
				{Name: "m0"},
				{Name: "m1"},
				{Name: "m2"},
			},
		},
	}
	r, c := newGroupReconciler(t, grp)
	reconcileGroup(t, r, "fail-grp")

	setChildPhase := func(member string, phase trainingv1alpha1.TrainTaskPhase) {
		t.Helper()
		name := batch.MemberName("fail-grp", member)
		tk := getTask(t, c, name)
		tk.Status.Phase = phase
		if err := c.Status().Update(context.Background(), tk); err != nil {
			t.Fatalf("set phase on %s: %v", name, err)
		}
	}

	setChildPhase("m0", trainingv1alpha1.PhaseInterrupted)
	setChildPhase("m1", trainingv1alpha1.PhaseSucceeded)
	setChildPhase("m2", trainingv1alpha1.PhaseRunning)
	reconcileGroup(t, r, "fail-grp")
	g := getGroup(t, c, "fail-grp")
	if g.Status.Phase != trainingv1alpha1.GroupPhaseRunning {
		t.Fatalf("phase = %q, want Running while a sibling runs", g.Status.Phase)
	}
	if g.Status.FailedTasks != 1 || g.Status.SucceededTasks != 1 || g.Status.RunningTasks != 1 || g.Status.QueuedTasks != 0 {
		t.Fatalf("counts = %+v, want failed=1 succeeded=1 running=1 queued=0", g.Status)
	}

	setChildPhase("m2", trainingv1alpha1.PhaseFailed)
	reconcileGroup(t, r, "fail-grp")
	g = getGroup(t, c, "fail-grp")
	if g.Status.Phase != trainingv1alpha1.GroupPhaseFailed {
		t.Fatalf("phase = %q, want Failed once all members are terminal with a failure", g.Status.Phase)
	}
	if g.Status.FailedTasks != 2 || g.Status.SucceededTasks != 1 || g.Status.TotalTasks != 3 {
		t.Fatalf("counts = %+v, want failed=2 succeeded=1 total=3", g.Status)
	}
	cond := meta.FindStatusCondition(g.Status.Conditions, condGroupReady)
	if cond == nil || cond.Reason != string(trainingv1alpha1.GroupPhaseFailed) {
		t.Fatalf("Ready condition = %+v, want reason Failed", cond)
	}
}

func TestTrainTaskGroupPruneRemovedMembers(t *testing.T) {
	keepSpec := trainingv1alpha1.TrainTaskSpecOverride{Command: []string{"python train.py --arch keep"}}
	dropSpec := trainingv1alpha1.TrainTaskSpecOverride{Command: []string{"python train.py --arch drop"}}
	grp := &trainingv1alpha1.TrainTaskGroup{
		ObjectMeta: metaObj("prune-members"),
		Spec: trainingv1alpha1.TrainTaskGroupSpec{
			Template: trainingv1alpha1.TrainTaskSpec{
				Image:           sweepImage,
				Command:         []string{testTrainCommand},
				InstanceTypeRef: testInstanceType,
			},
			Members: []trainingv1alpha1.TrainTaskGroupMember{
				{Name: "keep", Spec: keepSpec},
				{Name: "drop", Spec: dropSpec},
			},
		},
	}
	r, c := newGroupReconciler(t, grp)
	reconcileGroup(t, r, "prune-members")
	if n := len(listGroupTasks(t, c)); n != 2 {
		t.Fatalf("created %d TrainTasks, want 2", n)
	}

	g := getGroup(t, c, "prune-members")
	g.Spec.Members = []trainingv1alpha1.TrainTaskGroupMember{{Name: "keep", Spec: keepSpec}}
	if err := c.Update(context.Background(), g); err != nil {
		t.Fatalf("update group members: %v", err)
	}
	reconcileGroup(t, r, "prune-members")

	names := map[string]bool{}
	for _, tk := range listGroupTasks(t, c) {
		names[tk.Name] = true
	}
	keepName := batch.MemberName("prune-members", "keep")
	dropName := batch.MemberName("prune-members", "drop")
	if !names[keepName] {
		t.Fatalf("kept member child %s was pruned", keepName)
	}
	if names[dropName] {
		t.Fatalf("removed member child %s still exists", dropName)
	}
	if n := len(names); n != 1 {
		t.Fatalf("have %d children after prune, want 1", n)
	}
}

func metaObj(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: testNamespace}
}

func metav1IsControlledBy(child metav1.Object, owner metav1.Object) bool {
	return metav1.IsControlledBy(child, owner)
}
