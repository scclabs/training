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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const (
	testIsoJobName     = "iso-job"
	testFeatureBusybox = "busybox:1.36"
	testFeatureEchoCmd = "echo hi"
)

func TestDebugHoldingAndDeclarativeRelease(t *testing.T) {
	tk := task("dbg-job", 1, 0)
	tk.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 600}
	tk.Status.Phase = trainingv1alpha1.PhaseRunning
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	js := &jobsetv1alpha2.JobSet{
		Name:      render.JobSetName(tk, render.Round{RunID: 1, Round: 1}),
		Namespace: tk.Namespace,
	}
	pod := workerPod(tk.Name, 1, "gn-1")
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:    render.NodeContainerName,
		Ready:   false,
		Started: new(true),
		State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(fixedNow.Add(-time.Minute))}},
	}}
	r, c := newReconciler(t, tk, js, pod, gpuNode("gn-1", 8))

	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseDebugHolding || got.Status.DebugHoldUntil == nil {
		t.Fatalf("expected DebugHolding with deadline, got phase=%q until=%v", got.Status.Phase, got.Status.DebugHoldUntil)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, trainingv1alpha1.ConditionDebugHolding)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("expected DebugHolding=True condition, got %+v", cond)
	}

	// Releasing debug hold early via releaseToken ends the round and transitions to Recovering.
	got.Spec.Debug.ReleaseToken = "rel-1"
	if err := c.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Round != 2 {
		t.Fatalf("after debug release expected Recovering/round=2, got phase=%q round=%d", got.Status.Phase, got.Status.Round)
	}
}

func TestEndpointServicesCreatedAndReported(t *testing.T) {
	scheme := testScheme(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	tk := &trainingv1alpha1.TrainTask{
		Name: testIsoJobName, Namespace: "ml", UID: "uid-iso",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  testFeatureBusybox,
			Script: testFeatureEchoCmd,
			RunID:  1,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     testRoleWorker,
				Replicas: 1,
				Ports:    []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
			}},
		},
	}
	c := withControllerIndexes(fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(tk).WithObjects(tk)).Build()
	r := &TrainTaskReconciler{
		Client: c,
		Scheme: scheme,
		Now:    func() time.Time { return now },
	}
	key := types.NamespacedName{Namespace: "ml", Name: testIsoJobName}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var svcList corev1.ServiceList
	if err := c.List(context.Background(), &svcList, client.InNamespace("ml")); err != nil {
		t.Fatalf("list services: %v", err)
	}
	if len(svcList.Items) != 1 || svcList.Items[0].Spec.Ports[0].Port != 6006 {
		t.Fatalf("expected 1 endpoint Service on port 6006, got %+v", svcList.Items)
	}
	var cur trainingv1alpha1.TrainTask
	if err := c.Get(context.Background(), key, &cur); err != nil {
		t.Fatalf("get task: %v", err)
	}
	if len(cur.Status.Endpoints) != 1 || cur.Status.Endpoints[0].Port != 6006 {
		t.Fatalf("expected status.endpoints populated, got %+v", cur.Status.Endpoints)
	}
}
