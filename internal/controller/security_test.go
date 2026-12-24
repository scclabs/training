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
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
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

func TestPassthroughFilteredWarningEvent(t *testing.T) {
	const (
		workspacePrefix = "workspace.scclabs.dev/"
		modelDockPrefix = "modeldock.scclabs.dev/"
		dataDockPrefix  = "datadock.scclabs.dev/"
		instTypeLbl     = "workspace.scclabs.dev/instance-type"
		modelMountsAnn  = "modeldock.scclabs.dev/mounts"
		dataMountsAnn   = "datadock.scclabs.dev/mounts"
		customLbl       = "team.example.com/tier"
	)

	makeTask := func(name string) *trainingv1alpha1.TrainTask {
		tk := task(name, 1, 0)
		tk.Status.RunID = 0
		tk.Status.Round = 0
		tk.Status.StartedRound = 0
		tk.Status.Phase = ""
		tk.Spec.PodLabels = map[string]string{customLbl: "gold"}
		tk.Spec.Roles[0].PodLabels = map[string]string{instTypeLbl: "gpu-h100-8x"}
		tk.Spec.PodAnnotations = map[string]string{
			modelMountsAnn: `[{"model":"qwen3","mountPath":"/models/qwen3"}]`,
		}
		tk.Spec.Roles[0].PodAnnotations = map[string]string{
			dataMountsAnn: `[{"dataset":"alpaca","mountPath":"/datasets/alpaca"}]`,
		}
		return tk
	}

	t.Run("emits Warning Event once on JobSet creation when keys are filtered", func(t *testing.T) {
		tk := makeTask("filtered-task")
		rec := events.NewFakeRecorder(16)
		r, c := newReconciler(t, tk)
		r.Recorder = rec
		r.PassthroughLabelPrefixes = []string{workspacePrefix}

		reconcileOnce(t, r, tk.Name)
		evts := drainEvents(rec)
		if countEvents(evts, reasonPassthroughFiltered) != 1 {
			t.Fatalf("expected 1 %s event, got %v", reasonPassthroughFiltered, evts)
		}
		joined := strings.Join(evts, "\n")
		for _, want := range []string{
			"Warning " + reasonPassthroughFiltered,
			customLbl,
			dataMountsAnn,
			modelMountsAnn,
			"--passthrough-label-prefixes",
		} {
			if !strings.Contains(joined, want) {
				t.Fatalf("PassthroughFiltered event missing %q; got %v", want, evts)
			}
		}
		if strings.Contains(joined, instTypeLbl) {
			t.Fatalf("allowlisted key %q should not be listed as dropped: %v", instTypeLbl, evts)
		}

		// Subsequent steady-state reconciles must not spam duplicate PassthroughFiltered events.
		reconcileOnce(t, r, tk.Name)
		reconcileOnce(t, r, tk.Name)
		if extra := drainEvents(rec); countEvents(extra, reasonPassthroughFiltered) != 0 {
			t.Fatalf("steady-state reconcile emitted duplicate %s events: %v", reasonPassthroughFiltered, extra)
		}

		var js jobsetv1alpha2.JobSet
		if err := c.Get(context.Background(), client.ObjectKey{
			Namespace: tk.Namespace,
			Name:      render.JobSetName(tk, render.Round{RunID: 1, Round: 1}),
		}, &js); err != nil {
			t.Fatalf("get rendered JobSet: %v", err)
		}
		podMeta := js.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
		if podMeta.Labels[instTypeLbl] != "gpu-h100-8x" {
			t.Fatalf("expected allowlisted label forwarded, got %v", podMeta.Labels)
		}
		if _, leaked := podMeta.Annotations[modelMountsAnn]; leaked {
			t.Fatalf("non-allowlisted annotation leaked onto pod: %v", podMeta.Annotations)
		}
	})

	t.Run("emits no PassthroughFiltered event when all prefixes are allowlisted", func(t *testing.T) {
		tk := makeTask("allowed-task")
		delete(tk.Spec.PodLabels, customLbl)
		rec := events.NewFakeRecorder(16)
		r, c := newReconciler(t, tk)
		r.Recorder = rec
		r.PassthroughLabelPrefixes = []string{workspacePrefix, modelDockPrefix, dataDockPrefix}

		reconcileOnce(t, r, tk.Name)
		if evts := drainEvents(rec); countEvents(evts, reasonPassthroughFiltered) != 0 {
			t.Fatalf("unexpected %s event when all prefixes allowlisted: %v", reasonPassthroughFiltered, evts)
		}

		var js jobsetv1alpha2.JobSet
		if err := c.Get(context.Background(), client.ObjectKey{
			Namespace: tk.Namespace,
			Name:      render.JobSetName(tk, render.Round{RunID: 1, Round: 1}),
		}, &js); err != nil {
			t.Fatalf("get rendered JobSet: %v", err)
		}
		podAnns := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Annotations
		if podAnns[modelMountsAnn] == "" || podAnns[dataMountsAnn] == "" {
			t.Fatalf("expected modeldock and datadock annotations forwarded, got %v", podAnns)
		}
	})

	t.Run("emits PassthroughFiltered alongside AdmissionRejected once on rejection", func(t *testing.T) {
		tk := makeTask("rejected-filtered-task")
		s := testScheme(t)
		c := withControllerIndexes(fake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
			WithObjects(tk).
			WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*jobsetv1alpha2.JobSet); ok {
						return apierrors.NewForbidden(
							schema.GroupResource{Group: "jobset.x-k8s.io", Resource: "jobsets"},
							obj.GetName(),
							apierrors.NewBadRequest("missing instance-type label"),
						)
					}
					return cl.Create(ctx, obj, opts...)
				},
			})).Build()

		rec := events.NewFakeRecorder(16)
		r := &TrainTaskReconciler{
			Client:   c,
			Scheme:   s,
			Recorder: rec,
			Now:      func() time.Time { return fixedNow },
		}

		reconcileOnce(t, r, tk.Name)
		evts := drainEvents(rec)
		if countEvents(evts, trainingv1alpha1.ConditionReasonAdmissionRejected) != 1 ||
			countEvents(evts, reasonPassthroughFiltered) != 1 {
			t.Fatalf("expected 1 AdmissionRejected and 1 PassthroughFiltered event, got %v", evts)
		}

		// Identical rejection retry must not spam duplicate events.
		reconcileOnce(t, r, tk.Name)
		if extra := drainEvents(rec); len(extra) != 0 {
			t.Fatalf("expected 0 events on repeated identical rejection, got %v", extra)
		}
	})
}
