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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/adapters/modelhub"
	"github.com/scclabs/trainjob/internal/adapters/nodehealth"
	"github.com/scclabs/trainjob/internal/render"
)

func TestCrossNamespaceModelCacheBlockedUnlessAllowlisted(t *testing.T) {
	foreignCache := modelCache("secret-weights", "Ready", "tenant-b-secret-pvc", "weights")
	foreignCache.SetNamespace("tenant-b")

	tk := freshTask("cross-ns-attack", 1, 1)
	tk.Spec.ModelMounts = []trainjobv1alpha1.ModelMountSpec{{
		ModelCache: "secret-weights",
		Namespace:  "tenant-b",
	}}
	r, c := newReconciler(t, tk, foreignCache)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "CrossNamespaceModelMountForbidden" {
		t.Fatalf("condition = %+v, want CrossNamespaceModelMountForbidden", cond)
	}
	if len(got.Status.ModelMounts) != 0 {
		t.Fatalf("status.modelMounts leaked foreign claim: %+v", got.Status.ModelMounts)
	}
	var rt trainerv1alpha1.TrainingRuntime
	err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("TrainingRuntime created for forbidden cross-ns cache (%v)", err)
	}

	// Explicitly allowlisting "tenant-b" permits the mount.
	r.ModelMountResolver = &modelhub.Resolver{Client: c, AllowedNamespaces: []string{"tenant-b"}}
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	cond = meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("allowlisted cross-ns condition = %+v, want True", cond)
	}
}

func TestModelCacheUnsafeSubPathRejected(t *testing.T) {
	badCache := modelCache("bad-subpath", "Ready", "pvc", "../../etc/shadow")
	tk := freshTask("bad-subpath-task", 1, 1)
	tk.Spec.ModelMounts = []trainjobv1alpha1.ModelMountSpec{{ModelCache: "bad-subpath"}}
	r, c := newReconciler(t, tk, badCache)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Reason != "InvalidModelCacheMount" {
		t.Fatalf("condition = %+v, want InvalidModelCacheMount", cond)
	}
}

func TestDeclarativeExcludedNodesDoesNotReportUnrelatedClusterNode(t *testing.T) {
	tk := task("tenant-a-job", 1, 0)
	tk.Status.StartedRound = 2
	tk.Status.Workers = []trainjobv1alpha1.WorkerPod{
		{Name: tk.Name + "-node-0-0", WorkerIndex: 0, Node: "gn-tenant-a"},
	}
	// Spec excludes an unrelated node: it must NOT file a NodeReport or kill the running round.
	tk.Spec.ExcludedNodes = []string{"gn-tenant-b-healthy"}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	pod := workerPod(tk.Name, 2, "gn-tenant-a")
	r, c := newReconciler(t, tk, tj, pod, gpuNode("gn-tenant-a", 8), gpuNode("gn-tenant-b-healthy", 8))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.NodeFailureCount != 0 {
		t.Fatalf("nodeFailureCount = %d, want 0", got.Status.NodeFailureCount)
	}
	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(reports.Items) != 0 {
		t.Fatalf("NodeReport created for unrelated cluster node: %+v", reports.Items)
	}

	// Excluding the task's own active node files a user NodeReport and reschedules.
	got.Spec.ExcludedNodes = append(got.Spec.ExcludedNodes, "gn-tenant-a")
	if err := c.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.NodeFailureCount != 1 {
		t.Fatalf("expected NodeFailureCount=1 after excluding hosting node, got %d", got.Status.NodeFailureCount)
	}
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(reports.Items) != 1 {
		t.Fatalf("expected 1 NodeReport for hosting node, got %d", len(reports.Items))
	}
}

func TestNodeReportsDoNotCollideAcrossNamespaces(t *testing.T) {
	tkA := task("same-name", 1, 0)
	tkA.Namespace = "ns-a"
	tkB := task("same-name", 1, 0)
	tkB.Namespace = "ns-b"

	r, c := newReconciler(t)
	round := render.Round{RunID: 1, Round: 1}
	r.reportSuspectedNode(context.Background(), tkA, round, "gn-1", "trainjob", "NCCL", "err")
	r.reportSuspectedNode(context.Background(), tkB, round, "gn-1", "trainjob", "NCCL", "err")

	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(reports.Items) != 2 {
		t.Fatalf("nodereports count = %d, want 2 distinct reports across namespaces", len(reports.Items))
	}
}

func TestGroupRejectsReservedEnv(t *testing.T) {
	s := testScheme(t)
	grp := &trainjobv1alpha1.TrainTaskGroup{
		Name: "bad-group", Namespace: testNamespace, UID: "u1",
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:   testFeatureBusybox,
				Command: []string{testFeatureEchoCmd},
			},
			Members: []trainjobv1alpha1.TrainTaskGroupMember{{
				Name: "m1",
				Spec: trainjobv1alpha1.TrainTaskSpecOverride{
					Env: []corev1.EnvVar{{Name: "TASK_ID", Value: "override"}},
				},
			}},
		},
	}
	c := withControllerIndexes(fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&trainjobv1alpha1.TrainTaskGroup{}).
		WithObjects(grp)).Build()
	gr := &TrainTaskGroupReconciler{Client: c, Scheme: s}
	if _, err := gr.Reconcile(context.Background(), ctrl.Request{
		Namespace: testNamespace, Name: grp.Name,
	}); err != nil {
		t.Fatalf("reconcile group: %v", err)
	}
	var gotGrp trainjobv1alpha1.TrainTaskGroup
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: grp.Name}, &gotGrp); err != nil {
		t.Fatal(err)
	}
	if gotGrp.Status.Phase != trainjobv1alpha1.GroupPhaseFailed {
		t.Fatalf("group phase = %q, want Failed", gotGrp.Status.Phase)
	}
}
