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

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	"github.com/scclabs/training/internal/adapters/nodehealth"
	"github.com/scclabs/training/internal/render"
)

func TestDeclarativeExcludedNodesDoesNotReportUnrelatedClusterNode(t *testing.T) {
	tk := task("tenant-a-job", 1, 0)
	tk.Status.StartedRound = 2
	// Spec excludes an unrelated node: it must NOT file a NodeReport or kill the running round.
	tk.Spec.ExcludedNodes = []string{"gn-tenant-b-healthy"}
	js := &jobsetv1alpha2.JobSet{
		Name:      render.JobSetName(tk, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
	}
	pod := workerPod(tk.Name, 2, "gn-tenant-a")
	r, c := newReconciler(t, tk, js, pod, gpuNode("gn-tenant-a", 8), gpuNode("gn-tenant-b-healthy", 8))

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
	deltaA := &roundMetricDelta{}
	r.reportSuspectedNode(tkA, round, "gn-1", "training", "NCCL", "err", deltaA)
	deltaA.apply(context.Background(), r, tkA)

	deltaB := &roundMetricDelta{}
	r.reportSuspectedNode(tkB, round, "gn-1", "training", "NCCL", "err", deltaB)
	deltaB.apply(context.Background(), r, tkB)

	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(reports.Items) != 2 {
		t.Fatalf("nodereports count = %d, want 2 distinct reports across namespaces", len(reports.Items))
	}
}
