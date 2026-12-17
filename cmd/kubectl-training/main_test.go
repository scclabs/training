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
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const (
	testCLITaskName   = "hello"
	testMultiTaskName = "multi"
	testRoleHead      = "head"
)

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
			Workers: new(int32(2)),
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
		makePod("hello-head-0-0", testRoleHead, "0", "gn-01"),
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

	// Declarative release-debug uses edge-triggered releaseToken
	out.Reset()
	if err := cmdReleaseDebug(context.Background(), c, "ml", testCLITaskName, "rel-tok-1", &out); err != nil {
		t.Fatalf("cmdReleaseDebug failed: %v", err)
	}
	if err := c.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get task after release-debug: %v", err)
	}
	if updated.Spec.Debug == nil || updated.Spec.Debug.ReleaseToken != "rel-tok-1" || updated.Spec.Debug.Release {
		t.Fatalf("expected spec.debug.releaseToken=rel-tok-1, got %+v", updated.Spec.Debug)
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

func TestCLIMultiRoleDefaultLeaderAndExcludeRetry(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = trainingv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	task := &trainingv1alpha1.TrainTask{
		Name:      testMultiTaskName,
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: "busybox",
			RunID: 1,
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: testRoleHead, Replicas: 1, Command: []string{testRoleHead}},
				{Name: "worker", Replicas: 2, Command: []string{"worker"}},
			},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase: trainingv1alpha1.PhaseRunning,
			RunID: 1,
			Round: 1,
		},
	}
	headPod := &corev1.Pod{
		Name:      "multi-head-0-0",
		Namespace: "ml",
		Labels: map[string]string{
			render.TaskLabel:  testMultiTaskName,
			render.RunIDLabel: "1",
			render.RoundLabel: "1",
			render.RoleLabel:  testRoleHead,
		},
		Annotations: map[string]string{"batch.kubernetes.io/job-completion-index": "0"},
		Spec:        corev1.PodSpec{NodeName: "gn-head"},
	}

	var conflicts atomic.Int32
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(task, headPod).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(
				ctx context.Context, cl client.WithWatch, obj client.Object,
				patch client.Patch, opts ...client.PatchOption,
			) error {
				if conflicts.Add(1) == 1 {
					return apierrors.NewConflict(schema.GroupResource{Resource: "traintasks"}, obj.GetName(), nil)
				}
				return cl.Patch(ctx, obj, patch, opts...)
			},
		}).Build()

	// Without explicit --role, report-worker on a multi-role task must target the leader role ("head")
	// and retry cleanly on optimistic-lock Conflict.
	var out bytes.Buffer
	if err := cmdReportWorker(context.Background(), c, "ml", testMultiTaskName, "", 0, &out); err != nil {
		t.Fatalf("cmdReportWorker default leader + conflict retry failed: %v", err)
	}
	var updated trainingv1alpha1.TrainTask
	key := types.NamespacedName{Namespace: "ml", Name: testMultiTaskName}
	if err := c.Get(context.Background(), key, &updated); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(updated.Spec.ExcludedNodes, "gn-head") {
		t.Fatalf("expected gn-head in spec.excludedNodes, got %v", updated.Spec.ExcludedNodes)
	}
	if conflicts.Load() < 2 {
		t.Fatalf("expected conflict retry on Patch, got %d calls", conflicts.Load())
	}
}
