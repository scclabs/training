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
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrl "sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

const sweepImage = "pytorch/pytorch:2.4.0"

func newGroupReconciler(t *testing.T, objs ...client.Object) (*TrainTaskGroupReconciler, client.Client) {
	t.Helper()
	s := testScheme(t)
	c := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainingv1alpha1.TrainTaskGroup{}, &trainingv1alpha1.TrainTask{}).
		WithObjects(objs...)).
		Build()
	return &TrainTaskGroupReconciler{Client: c, Scheme: s}, c
}

func TestTrainTaskGroupMaxParallelismAndSuspend(t *testing.T) {
	maxParallel := int32(2)
	const (
		grpName      = "grid-exp"
		instanceType = "gpu.h100.8x"
	)
	grp := &trainingv1alpha1.TrainTaskGroup{
		Name:      grpName,
		Namespace: testNamespace,
		Labels:    map[string]string{"workspace.scclabs.dev/name": "ws-alpha"},
		Spec: trainingv1alpha1.TrainTaskGroupSpec{
			MaxParallelism: &maxParallel,
			Template: trainingv1alpha1.TrainTaskSpec{
				Image:           sweepImage,
				Command:         []string{testTrainCommand},
				InstanceTypeRef: instanceType,
			},
			Members: []trainingv1alpha1.TrainTaskGroupMember{
				{Name: "m1"},
				{Name: "m2"},
				{Name: "m3"},
			},
		},
	}

	r, c := newGroupReconciler(t, grp)
	r.PassthroughLabelPrefixes = []string{"workspace.scclabs.dev/"}
	ctx := context.Background()
	req := ctrl.Request{Namespace: testNamespace, Name: grpName}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}

	var tasks trainingv1alpha1.TrainTaskList
	if err := c.List(ctx, &tasks, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("list tasks: %v", err)
	}
	if len(tasks.Items) != 3 {
		t.Fatalf("created %d TrainTasks, want 3", len(tasks.Items))
	}
	var runningCount, stoppedCount int
	for i := range tasks.Items {
		tk := &tasks.Items[i]
		if tk.Labels["workspace.scclabs.dev/name"] != "ws-alpha" {
			t.Fatalf("child missing workspace label: %+v", tk.Labels)
		}
		if !tk.Spec.Suspend {
			runningCount++
		} else {
			stoppedCount++
		}
	}
	if runningCount != 2 || stoppedCount != 1 {
		t.Fatalf("running=%d stopped=%d, want 2/1 with maxParallelism=2", runningCount, stoppedCount)
	}

	// Mark the first trial Succeeded and verify the third trial is promoted to Running.
	tasks.Items[0].Status.Phase = trainingv1alpha1.PhaseSucceeded
	if err := c.Status().Update(ctx, &tasks.Items[0]); err != nil {
		t.Fatalf("update status: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	if err := c.List(ctx, &tasks, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("list tasks 2: %v", err)
	}
	for i := range tasks.Items {
		if tasks.Items[i].Spec.Suspend {
			t.Fatalf("expected task %s to be promoted to Running", tasks.Items[i].Name)
		}
	}

	// Suspend pauses active children and reports Suspended phase.
	var latest trainingv1alpha1.TrainTaskGroup
	if err := c.Get(ctx, req.NamespacedName, &latest); err != nil {
		t.Fatalf("get group: %v", err)
	}
	latest.Spec.Suspend = true
	if err := c.Update(ctx, &latest); err != nil {
		t.Fatalf("suspend update: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile suspend: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, &latest); err != nil {
		t.Fatalf("get group after suspend: %v", err)
	}
	if latest.Status.Phase != trainingv1alpha1.GroupPhaseSuspended {
		t.Fatalf("phase = %q, want Suspended", latest.Status.Phase)
	}
}

// TestTrainTaskGroupGetErrorAfterAlreadyExists covers the cache-lag race where
// Create reports AlreadyExists but the follow-up Get fails: the reconcile must
// surface the error instead of continuing with a zero-value TrainTask.
func TestTrainTaskGroupGetErrorAfterAlreadyExists(t *testing.T) {
	const grpName = "race-group"
	grp := &trainingv1alpha1.TrainTaskGroup{
		Name:      grpName,
		Namespace: testNamespace,
		Spec: trainingv1alpha1.TrainTaskGroupSpec{
			Template: trainingv1alpha1.TrainTaskSpec{
				Image:   sweepImage,
				Command: []string{"python train.py"},
			},
			Members: []trainingv1alpha1.TrainTaskGroupMember{{Name: "a"}},
		},
	}

	s := testScheme(t)
	getErr := errors.New("injected Get failure")
	createHits, getHits := 0, 0
	c := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainingv1alpha1.TrainTaskGroup{}, &trainingv1alpha1.TrainTask{}).
		WithObjects(grp)).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*trainingv1alpha1.TrainTask); ok {
					createHits++
					return apierrors.NewAlreadyExists(
						schema.GroupResource{Group: trainingv1alpha1.GroupVersion.Group, Resource: trainTaskResource},
						obj.GetName())
				}
				return cl.Create(ctx, obj, opts...)
			},
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*trainingv1alpha1.TrainTask); ok {
					getHits++
					return getErr
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}).
		Build()
	r := &TrainTaskGroupReconciler{Client: c, Scheme: s}

	_, err := r.Reconcile(context.Background(), ctrl.Request{Namespace: testNamespace, Name: grpName})
	if createHits != 1 || getHits != 1 {
		t.Fatalf("create hits=%d get hits=%d, want 1/1", createHits, getHits)
	}
	if err == nil {
		t.Fatal("reconcile returned nil after the refetch Get failed; the caller sees a zero-value TrainTask")
	}
	if !errors.Is(err, getErr) {
		t.Fatalf("reconcile error = %v, want it to wrap %v", err, getErr)
	}
}
