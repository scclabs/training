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
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/batch"
)

func TestGroupMergePreservesTemplateAutoRestartFalse(t *testing.T) {
	grp := &trainingv1alpha1.TrainTaskGroup{
		Name: "ff-preserve", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskGroupSpec{
			Template: trainingv1alpha1.TrainTaskSpec{
				Image:          testFeatureBusybox,
				Workers:        1,
				FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: false},
			},
			Members: []trainingv1alpha1.TrainTaskGroupMember{
				{
					Name: "m1",
					Spec: trainingv1alpha1.TrainTaskSpecOverride{
						Command: []string{"exit 1"},
					},
				},
			},
		},
	}
	members, err := batch.ExpandGroup(grp)
	if err != nil {
		t.Fatalf("ExpandGroup failed: %v", err)
	}
	if members[0].Spec.FaultTolerance.AutoRestart {
		t.Fatalf("expected template autoRestart=false to be preserved when override omits faultTolerance")
	}
}

func TestDecoupledIntegrationSwitchesAndSharding(t *testing.T) {
	r := &TrainTaskReconciler{
		ShardCount: 4,
		ShardID:    1,
	}
	task := &trainingv1alpha1.TrainTask{
		Name: "decoupled", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			InstanceTypeRef: "h100-8x",
			ModelMounts:     []trainingv1alpha1.ModelMountSpec{{ModelCache: "qwen"}},
		},
	}
	if _, _, _, err := r.resolveFlavor(context.Background(), task); err == nil {
		t.Fatalf("expected error when flavor resolver is nil")
	}
	if ok := r.resolveModelMounts(context.Background(), task, task.DeepCopy()); ok {
		t.Fatalf("expected modelMounts pending when model mount resolver is nil")
	}

	// Verify sharding partitions tasks deterministically across shards.
	counts := make([]int, 4)
	for i := range 400 {
		for s := range 4 {
			if OwnsShard("ml", fmt.Sprintf("task-%03d", i), 4, s) {
				counts[s]++
			}
		}
	}
	total := 0
	for _, c := range counts {
		if c == 0 {
			t.Fatalf("expected non-empty shard distribution, got %v", counts)
		}
		total += c
	}
	if total != 400 {
		t.Fatalf("expected every task owned by exactly one shard, got total %d (%v)", total, counts)
	}
}

func TestStallTrackerNodeCircuitBreaker(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	r := &TrainTaskReconciler{
		LogTimestampReader: &fakeLogTimestampReader{err: errors.New("kubelet timeout")},
	}
	task := &trainingv1alpha1.TrainTask{
		Name: "cb-job", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			RunID: 1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				StallDetection: &trainingv1alpha1.StallDetectionSpec{Enabled: true, LogInactivitySeconds: 60},
			},
		},
		Status: trainingv1alpha1.TrainTaskStatus{Phase: trainingv1alpha1.PhaseRunning, Round: 1},
	}
	pods := []corev1.Pod{{
		Name: "p-cb",
		Spec: corev1.PodSpec{NodeName: "bad-kubelet-node"},
	}}
	out := r.evaluateStall(context.Background(), task, pods, now)
	if out.detected || out.requeueAfter <= 0 {
		t.Fatalf("expected transient kubelet error to back off, got detected=%v requeue=%v", out.detected, out.requeueAfter)
	}
	if !r.stall.isNodeOpen("bad-kubelet-node", now.Add(5*time.Second)) {
		t.Fatalf("expected node circuit breaker to be open after probe error")
	}
	if r.stall.isNodeOpen("bad-kubelet-node", now.Add(nodeCircuitOpenWindow+time.Second)) {
		t.Fatalf("expected node circuit breaker to close after cooldown window")
	}
}
