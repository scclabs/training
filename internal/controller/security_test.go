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

	"k8s.io/client-go/tools/events"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	"github.com/scclabs/training/internal/render"
)

func TestDeclarativeExcludedNodesDoesNotReportUnrelatedClusterNode(t *testing.T) {
	tk := task("tenant-a-job", 1, 0)
	tk.Status.StartedRound = 2
	// Spec excludes an unrelated node: it must NOT emit SuspectedNodeFault or kill the running round.
	tk.Spec.ExcludedNodes = []string{"gn-tenant-b-healthy"}
	js := &jobsetv1alpha2.JobSet{
		Name:      render.JobSetName(tk, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
	}
	pod := workerPod(tk.Name, 2, "gn-tenant-a")
	rec := events.NewFakeRecorder(16)
	r, c := newReconciler(t, tk, js, pod, gpuNode("gn-tenant-a", 8), gpuNode("gn-tenant-b-healthy", 8))
	r.Recorder = rec

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.NodeFailureCount != 0 {
		t.Fatalf("nodeFailureCount = %d, want 0", got.Status.NodeFailureCount)
	}
	if evts := drainEvents(rec); countEvents(evts, testSuspectedNodeFaultReason) != 0 {
		t.Fatalf("SuspectedNodeFault emitted for unrelated cluster node: %v", evts)
	}

	// Excluding the task's own active node emits SuspectedNodeFault(source=user) and reschedules.
	got.Spec.ExcludedNodes = append(got.Spec.ExcludedNodes, "gn-tenant-a")
	if err := c.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.NodeFailureCount != 1 {
		t.Fatalf("expected NodeFailureCount=1 after excluding hosting node, got %d", got.Status.NodeFailureCount)
	}
	if evts := drainEvents(rec); countEvents(evts, testSuspectedNodeFaultReason) != 1 {
		t.Fatalf("expected 1 SuspectedNodeFault event for hosting node, got %v", evts)
	}
}
