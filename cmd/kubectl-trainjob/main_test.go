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

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

const testCLITaskName = "hello"

func TestCLIDeclarativeLifecycleAndFromWorkspace(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = trainjobv1alpha1.AddToScheme(scheme)

	task := &trainjobv1alpha1.TrainTask{
		Name:      testCLITaskName,
		Namespace: "ml",
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:   "busybox",
			Command: []string{"echo"},
			Workers: 2,
			RunID:   1,
			Debug:   &trainjobv1alpha1.DebugSpec{RetainOnFailureSeconds: 300},
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:          trainjobv1alpha1.PhaseRunning,
			Round:          1,
			CurrentWorkers: 2,
			MeteredSeconds: 30,
			Workers: []trainjobv1alpha1.WorkerPod{
				{Name: "hello-node-0-0", WorkerIndex: 0, Node: "gn-01"},
				{Name: "hello-node-0-1", WorkerIndex: 1, Node: "gn-02"},
			},
		},
	}
	ws := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "Workspace",
		"metadata":   map[string]any{"name": "dev-llm"},
		"spec": map[string]any{
			"compute": map[string]any{"defaultInstanceType": "gpu-5090-8x"},
		},
		"status": map[string]any{
			"namespace":  "ml",
			"localQueue": "ondemand",
		},
	}}
	db := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata":   map[string]any{"name": "gpu-jupyter", "namespace": "ml"},
		"spec": map[string]any{
			"volumes": []any{
				map[string]any{
					"mountPath":             "/workspace/shared",
					"persistentVolumeClaim": map[string]any{"claimName": "team-pvc"},
				},
			},
		},
		"status": map[string]any{
			"activeImage": "nvcr.io/nvidia/pytorch:25.08-py3",
		},
	}}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(task, ws, db).Build()

	var out bytes.Buffer
	if err := cmdList(context.Background(), c, "ml", &out, time.Now()); err != nil {
		t.Fatalf("cmdList failed: %v", err)
	}
	if !strings.Contains(out.String(), testCLITaskName) || !strings.Contains(out.String(), "Running") {
		t.Fatalf("unexpected list output:\n%s", out.String())
	}

	// Declarative stop
	out.Reset()
	if err := cmdStop(context.Background(), c, "ml", testCLITaskName, &out); err != nil {
		t.Fatalf("cmdStop failed: %v", err)
	}
	var updated trainjobv1alpha1.TrainTask
	key := types.NamespacedName{Namespace: "ml", Name: testCLITaskName}
	if err := c.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get updated task: %v", err)
	}
	if !updated.Spec.Suspend {
		t.Fatalf("expected spec.suspend=true after stop")
	}

	// Declarative report-worker -> spec.excludedNodes
	out.Reset()
	if err := cmdReportWorker(context.Background(), c, "ml", testCLITaskName, 1, &out); err != nil {
		t.Fatalf("cmdReportWorker failed: %v", err)
	}
	if err := c.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get task after report-worker: %v", err)
	}
	if !slices.Contains(updated.Spec.ExcludedNodes, "gn-02") {
		t.Fatalf("expected gn-02 in spec.excludedNodes, got %v", updated.Spec.ExcludedNodes)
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

	// from-workspace generates valid TrainTask YAML inheriting namespace, localQueue, and defaultInstanceType.
	out.Reset()
	if err := cmdFromWorkspace(context.Background(), c, "ml", "dev-llm", "", "torchrun train.py", 2, &out); err != nil {
		t.Fatalf("cmdFromWorkspace failed: %v", err)
	}
	yamlText := out.String()
	expectedTokens := []string{
		"kind: TrainTask",
		"name: dev-llm-train",
		"kueue.x-k8s.io/queue-name: ondemand",
		"instanceTypeRef: gpu-5090-8x",
		"torchrun train.py",
	}
	for _, want := range expectedTokens {
		if !strings.Contains(yamlText, want) {
			t.Fatalf("from-workspace YAML missing %q:\n%s", want, yamlText)
		}
	}

	// from-devbox inherits status.activeImage and persistentVolumeClaim volumes.
	out.Reset()
	if err := cmdFromDevBox(context.Background(), c, "ml", "gpu-jupyter", "", "torchrun train.py", 2, &out); err != nil {
		t.Fatalf("cmdFromDevBox failed: %v", err)
	}
	dbYAML := out.String()
	for _, want := range []string{
		"kind: TrainTask",
		"name: gpu-jupyter-train",
		"image: nvcr.io/nvidia/pytorch:25.08-py3",
		"claimName: team-pvc",
	} {
		if !strings.Contains(dbYAML, want) {
			t.Fatalf("from-devbox YAML missing %q:\n%s", want, dbYAML)
		}
	}
}
