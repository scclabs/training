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

package main

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const testCLITaskName = "hello"

func TestCLIDeclarativeLifecycle(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = trainingv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	task := &trainingv1alpha1.TrainTask{
		Name:      testCLITaskName,
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "busybox",
			Command: []string{"echo"},
			Workers: 2,
			RunID:   1,
			Debug:   &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:             trainingv1alpha1.PhaseRunning,
			RunID:             1,
			Round:             1,
			CurrentWorkers:    2,
			ResolvedTotalGPUs: 12,
			MeteredSeconds:    30,
		},
	}

	makePod := func(name, role, idx, node string) *corev1.Pod {
		return &corev1.Pod{
			Name:      name,
			Namespace: "ml",
			Labels: map[string]string{
				render.TaskLabel:  testCLITaskName,
				render.RunIDLabel: "1",
				render.RoundLabel: "1",
				render.RoleLabel:  role,
			},
			Annotations: map[string]string{
				"batch.kubernetes.io/job-completion-index": idx,
			},
			Spec: corev1.PodSpec{NodeName: node},
		}
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		task,
		makePod("hello-head-0-0", "head", "0", "gn-01"),
		makePod("hello-worker-0-0", "worker", "0", "gn-02"),
		makePod("hello-worker-0-1", "worker", "1", "gn-03"),
	).Build()

	var out bytes.Buffer
	if err := cmdList(context.Background(), c, "ml", &out, time.Now()); err != nil {
		t.Fatalf("cmdList failed: %v", err)
	}
	if !strings.Contains(out.String(), testCLITaskName) ||
		!strings.Contains(out.String(), "Running") ||
		!strings.Contains(out.String(), "12") {
		t.Fatalf("unexpected list output (expected ResolvedTotalGPUs=12):\n%s", out.String())
	}

	// Declarative stop
	out.Reset()
	if err := cmdStop(context.Background(), c, "ml", testCLITaskName, &out); err != nil {
		t.Fatalf("cmdStop failed: %v", err)
	}
	var updated trainingv1alpha1.TrainTask
	key := types.NamespacedName{Namespace: "ml", Name: testCLITaskName}
	if err := c.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get updated task: %v", err)
	}
	if !updated.Spec.Suspend {
		t.Fatalf("expected spec.suspend=true after stop")
	}

	// Declarative report-worker with role disambiguation via Pod lookup -> spec.excludedNodes
	out.Reset()
	if err := cmdReportWorker(context.Background(), c, "ml", testCLITaskName, "worker", 0, &out); err != nil {
		t.Fatalf("cmdReportWorker failed: %v", err)
	}
	if err := c.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get task after report-worker: %v", err)
	}
	if !slices.Contains(updated.Spec.ExcludedNodes, "gn-02") {
		t.Fatalf("expected gn-02 (role=worker idx=0) in spec.excludedNodes, got %v", updated.Spec.ExcludedNodes)
	}

	// Declarative release-debug
	out.Reset()
	if err := cmdReleaseDebug(context.Background(), c, "ml", testCLITaskName, &out); err != nil {
		t.Fatalf("cmdReleaseDebug failed: %v", err)
	}
	if err := c.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get task after release-debug: %v", err)
	}
	if updated.Spec.Debug == nil || !updated.Spec.Debug.Release {
		t.Fatalf("expected spec.debug.release=true, got %+v", updated.Spec.Debug)
	}

	// Declarative rerun increments runID and resets suspend & debug.release
	out.Reset()
	if err := cmdRerun(context.Background(), c, "ml", testCLITaskName, &out); err != nil {
		t.Fatalf("cmdRerun failed: %v", err)
	}
	if err := c.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get task after rerun: %v", err)
	}
	if updated.Spec.RunID != 2 || updated.Spec.Suspend || updated.Spec.Debug.Release {
		t.Fatalf("unexpected task after rerun: runID=%d suspend=%v debug=%+v",
			updated.Spec.RunID, updated.Spec.Suspend, updated.Spec.Debug)
	}
}
