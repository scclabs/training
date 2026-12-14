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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

func TestNextTrialDesiredState(t *testing.T) {
	grpWith := func(suspend bool) *trainjobv1alpha1.TrainTaskGroup {
		return &trainjobv1alpha1.TrainTaskGroup{Spec: trainjobv1alpha1.TrainTaskGroupSpec{Suspend: suspend}}
	}
	running := &trainjobv1alpha1.TrainTask{
		Status: trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseRunning}}
	succeeded := &trainjobv1alpha1.TrainTask{
		Status: trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseSucceeded}}
	stopped := &trainjobv1alpha1.TrainTask{Spec: trainjobv1alpha1.TrainTaskSpec{Suspend: true},
		Status: trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseStopped}}
	queuedPaused := &trainjobv1alpha1.TrainTask{Spec: trainjobv1alpha1.TrainTaskSpec{Suspend: true},
		Status: trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseQueued}}

	tests := []struct {
		name      string
		grp       *trainjobv1alpha1.TrainTaskGroup
		cur       *trainjobv1alpha1.TrainTask
		maxPar    int32
		slots     int32
		want      bool
		wantSlots int32
	}{
		{"suspended group never runs", grpWith(true), nil, 2, 0, false, 0},
		{"suspended group ignores finished child", grpWith(true), succeeded, 0, 0, false, 0},
		{"no parallelism cap always runs", grpWith(false), nil, 0, 99, true, 99},
		{"new trial takes free slot", grpWith(false), nil, 2, 1, true, 2},
		{"new trial blocked when slots full", grpWith(false), nil, 2, 2, false, 2},
		{"already counted running child keeps slot when full", grpWith(false), running, 2, 2, true, 2},
		{"finished child stays desired running when full", grpWith(false), succeeded, 2, 2, true, 2},
		{"user-stopped child is not promoted when full", grpWith(false), stopped, 2, 2, false, 2},
		{"user-stopped child takes free slot", grpWith(false), stopped, 2, 0, true, 1},
		{"paused queued child takes free slot", grpWith(false), queuedPaused, 2, 0, true, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			slots := tt.slots
			got := nextMemberDesiredState(tt.grp, tt.cur, tt.maxPar, &slots)
			if got != tt.want {
				t.Fatalf("desired = %v, want %v", got, tt.want)
			}
			if slots != tt.wantSlots {
				t.Fatalf("activeSlots = %d, want %d", slots, tt.wantSlots)
			}
		})
	}
}

func TestClassifyPhase(t *testing.T) {
	mk := func(p trainjobv1alpha1.TrainTaskPhase) *trainjobv1alpha1.TrainTask {
		return &trainjobv1alpha1.TrainTask{Status: trainjobv1alpha1.TrainTaskStatus{Phase: p}}
	}
	tests := []struct {
		name string
		tk   *trainjobv1alpha1.TrainTask
		want trainjobv1alpha1.TrainTaskPhase
	}{
		{"nil task is queued", nil, trainjobv1alpha1.PhaseQueued},
		{"empty phase is queued", mk(""), trainjobv1alpha1.PhaseQueued},
		{"queued stays queued", mk(trainjobv1alpha1.PhaseQueued), trainjobv1alpha1.PhaseQueued},
		{"stopped counts as queued", mk(trainjobv1alpha1.PhaseStopped), trainjobv1alpha1.PhaseQueued},
		{"succeeded", mk(trainjobv1alpha1.PhaseSucceeded), trainjobv1alpha1.PhaseSucceeded},
		{"failed", mk(trainjobv1alpha1.PhaseFailed), trainjobv1alpha1.PhaseFailed},
		{"interrupted is failed", mk(trainjobv1alpha1.PhaseInterrupted), trainjobv1alpha1.PhaseFailed},
		{"running", mk(trainjobv1alpha1.PhaseRunning), trainjobv1alpha1.PhaseRunning},
		{"starting is running", mk(trainjobv1alpha1.PhaseStarting), trainjobv1alpha1.PhaseRunning},
		{"recovering is running", mk(trainjobv1alpha1.PhaseRecovering), trainjobv1alpha1.PhaseRunning},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyPhase(tt.tk); got != tt.want {
				t.Fatalf("classifyPhase = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSummarizeGroupPhase(t *testing.T) {
	tests := []struct {
		name                                 string
		suspend                              bool
		total, queued, running, succ, failed int32
		want                                 trainjobv1alpha1.TrainTaskGroupPhase
	}{
		{"suspend overrides completed state", true, 3, 0, 0, 3, 0, trainjobv1alpha1.GroupPhaseSuspended},
		{"suspend overrides running state", true, 3, 1, 1, 0, 0, trainjobv1alpha1.GroupPhaseSuspended},
		{"all succeeded", false, 3, 0, 0, 3, 0, trainjobv1alpha1.GroupPhaseSucceeded},
		{"all failed", false, 2, 0, 0, 0, 2, trainjobv1alpha1.GroupPhaseFailed},
		{"terminal mix with failure", false, 3, 0, 0, 2, 1, trainjobv1alpha1.GroupPhaseFailed},
		{"failure while sibling still running", false, 3, 0, 1, 1, 1, trainjobv1alpha1.GroupPhaseRunning},
		{"failure with queued remainder is pending", false, 3, 1, 0, 0, 2, trainjobv1alpha1.GroupPhasePending},
		{"partial success with queued is pending", false, 3, 1, 0, 2, 0, trainjobv1alpha1.GroupPhasePending},
		{"running child", false, 3, 1, 1, 1, 0, trainjobv1alpha1.GroupPhaseRunning},
		{"no children is pending", false, 0, 0, 0, 0, 0, trainjobv1alpha1.GroupPhasePending},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := summarizeGroupPhase(tt.suspend, tt.total, tt.queued, tt.running, tt.succ, tt.failed)
			if got != tt.want {
				t.Fatalf("summarizeGroupPhase = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestEqualGroupStatus(t *testing.T) {
	base := func() *trainjobv1alpha1.TrainTaskGroupStatus {
		return &trainjobv1alpha1.TrainTaskGroupStatus{
			Phase: trainjobv1alpha1.GroupPhaseRunning, TotalTasks: 3, QueuedTasks: 1,
			RunningTasks: 1, SucceededTasks: 1, FailedTasks: 0, ObservedGeneration: 2,
		}
	}
	mutate := func(f func(s *trainjobv1alpha1.TrainTaskGroupStatus)) *trainjobv1alpha1.TrainTaskGroupStatus {
		s := base()
		f(s)
		return s
	}
	withCond := func(f func(c *metav1.Condition)) *trainjobv1alpha1.TrainTaskGroupStatus {
		return mutate(func(s *trainjobv1alpha1.TrainTaskGroupStatus) {
			c := metav1.Condition{
				Type: condGroupReady, Status: metav1.ConditionTrue, Reason: testRunningPhase,
				Message: "Group tasks synchronized", ObservedGeneration: 2,
			}
			f(&c)
			s.Conditions = []metav1.Condition{c}
		})
	}
	withTime := func(t metav1.Time) *trainjobv1alpha1.TrainTaskGroupStatus {
		return mutate(func(s *trainjobv1alpha1.TrainTaskGroupStatus) {
			s.Conditions = []metav1.Condition{{Type: condGroupReady, Status: metav1.ConditionTrue, LastTransitionTime: t}}
		})
	}
	tests := []struct {
		name string
		a, b *trainjobv1alpha1.TrainTaskGroupStatus
		want bool
	}{
		{"both nil", nil, nil, true},
		{"one nil", base(), nil, false},
		{"identical", base(), base(), true},
		{"phase differs", base(), mutate(func(s *trainjobv1alpha1.TrainTaskGroupStatus) { s.Phase = trainjobv1alpha1.GroupPhaseFailed }), false},
		{"total differs", base(), mutate(func(s *trainjobv1alpha1.TrainTaskGroupStatus) { s.TotalTasks = 4 }), false},
		{"queued differs", base(), mutate(func(s *trainjobv1alpha1.TrainTaskGroupStatus) { s.QueuedTasks = 0 }), false},
		{"running differs", base(), mutate(func(s *trainjobv1alpha1.TrainTaskGroupStatus) { s.RunningTasks = 0 }), false},
		{"succeeded differs", base(), mutate(func(s *trainjobv1alpha1.TrainTaskGroupStatus) { s.SucceededTasks = 2 }), false},
		{"failed differs", base(), mutate(func(s *trainjobv1alpha1.TrainTaskGroupStatus) { s.FailedTasks = 1 }), false},
		{"observed generation differs", base(), mutate(func(s *trainjobv1alpha1.TrainTaskGroupStatus) { s.ObservedGeneration = 3 }), false},
		{"condition count differs", base(), mutate(func(s *trainjobv1alpha1.TrainTaskGroupStatus) {
			s.Conditions = []metav1.Condition{{Type: condGroupReady}}
		}), false},
		{"condition reason differs", withCond(func(c *metav1.Condition) { c.Reason = "Running" }), withCond(func(c *metav1.Condition) { c.Reason = "Pending" }), false},
		{"condition message differs", withCond(func(c *metav1.Condition) { c.Message = "a" }), withCond(func(c *metav1.Condition) { c.Message = "b" }), false},
		{"condition status differs", withCond(func(c *metav1.Condition) { c.Status = metav1.ConditionTrue }), withCond(func(c *metav1.Condition) { c.Status = metav1.ConditionFalse }), false},
		{"condition type differs", withCond(func(c *metav1.Condition) { c.Type = "Ready" }), withCond(func(c *metav1.Condition) { c.Type = "Other" }), false},
		{"only last transition time differs", withTime(metav1.NewTime(time.Unix(100, 0))), withTime(metav1.NewTime(time.Unix(200, 0))), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := equalGroupStatus(tt.a, tt.b); got != tt.want {
				t.Fatalf("equalGroupStatus = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestApplyRunControl(t *testing.T) {
	spec := &trainjobv1alpha1.TrainTaskSpec{Suspend: true}
	applyRunControl(spec, true)
	if spec.Suspend {
		t.Fatalf("run=true produced %+v", spec)
	}
	applyRunControl(spec, false)
	if !spec.Suspend {
		t.Fatalf("run=false produced %+v", spec)
	}
}

func TestPropagateChildMetadata(t *testing.T) {
	tests := []struct {
		name string
		in   map[string]string
		want map[string]string
	}{
		{"no annotations returns nil", nil, nil},
		{"no kueue annotations returns nil", map[string]string{testNoteKey: "x"}, nil},
		{"only kueue annotations propagate", map[string]string{
			testPriorityKey: testPriorityHigh, testNoteKey: "x",
		}, map[string]string{testPriorityKey: testPriorityHigh}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			grp := &trainjobv1alpha1.TrainTaskGroup{}
			grp.Annotations = tt.in
			_, got := render.PropagateChildMetadata(&grp.ObjectMeta, map[string]string{GroupLabel: "g"})
			if len(got) != len(tt.want) {
				t.Fatalf("PropagateChildMetadata annotations = %v, want %v", got, tt.want)
			}
			for k, v := range tt.want {
				if got[k] != v {
					t.Fatalf("PropagateChildMetadata[%q] = %q, want %q", k, got[k], v)
				}
			}
		})
	}
}
