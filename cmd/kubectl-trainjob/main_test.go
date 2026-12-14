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
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

const testCLITaskName = "hello"

func TestCLIDeclarativeLifecycleAndFromPod(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = trainjobv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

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
			Phase:             trainjobv1alpha1.PhaseRunning,
			Round:             1,
			CurrentWorkers:    2,
			ResolvedTotalGPUs: 12,
			MeteredSeconds:    30,
			Workers: []trainjobv1alpha1.WorkerPod{
				{Name: "hello-head-0-0", Role: "head", WorkerIndex: 0, Node: "gn-01"},
				{Name: "hello-worker-0-0", Role: "worker", WorkerIndex: 0, Node: "gn-02"},
				{Name: "hello-worker-0-1", Role: "worker", WorkerIndex: 1, Node: "gn-03"},
			},
		},
	}

	srcPod := &corev1.Pod{
		Name:      "gpu-jupyter-notebook",
		Namespace: "ml",
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:       "main",
				Image:      "nvcr.io/nvidia/pytorch:25.08-py3",
				WorkingDir: "/workspace",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:                    resource.MustParse("8"),
						corev1.ResourceMemory:                 resource.MustParse("32Gi"),
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("2"),
					},
				},
				VolumeMounts: []corev1.VolumeMount{{
					Name:      "team-vol",
					MountPath: "/workspace/shared",
					ReadOnly:  true,
				}},
			}},
			Volumes: []corev1.Volume{{
				Name:                  "team-vol",
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "team-pvc"},
			}},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(task, srcPod).Build()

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
	var updated trainjobv1alpha1.TrainTask
	key := types.NamespacedName{Namespace: "ml", Name: testCLITaskName}
	if err := c.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get updated task: %v", err)
	}
	if !updated.Spec.Suspend {
		t.Fatalf("expected spec.suspend=true after stop")
	}

	// Declarative report-worker with role disambiguation -> spec.excludedNodes (fixes B16)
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

	// from-pod inherits image, resources, workingDir, and PVC mounts cleanly without external CRDs.
	out.Reset()
	if err := cmdFromPod(
		context.Background(), c, "ml", "gpu-jupyter-notebook", "", "torchrun train.py", 2, &out,
	); err != nil {
		t.Fatalf("cmdFromPod failed: %v", err)
	}
	podYAML := out.String()
	for _, want := range []string{
		"kind: TrainTask",
		"name: gpu-jupyter-notebook-train",
		"image: nvcr.io/nvidia/pytorch:25.08-py3",
		"workingDir: /workspace",
		"claimName: team-pvc",
		"mountPath: /workspace/shared",
		"readOnly: true",
		"gpusPerWorker: 2",
		"torchrun train.py",
	} {
		if !strings.Contains(podYAML, want) {
			t.Fatalf("from-pod YAML missing %q:\n%s", want, podYAML)
		}
	}

	// Generated task names longer than 63 chars are truncated to valid DNS-1123 labels.
	out.Reset()
	longName := strings.Repeat("a", 62)
	srcPodLong := srcPod.DeepCopy()
	srcPodLong.Name = longName
	srcPodLong.ResourceVersion = ""
	if err := c.Create(context.Background(), srcPodLong); err != nil {
		t.Fatalf("create long pod: %v", err)
	}
	if err := cmdFromPod(
		context.Background(), c, "ml", longName, "", "echo ok", 1, &out,
	); err != nil {
		t.Fatalf("cmdFromPod long name failed: %v", err)
	}
	for line := range strings.SplitSeq(out.String(), "\n") {
		if trimmed, ok := strings.CutPrefix(strings.TrimSpace(line), "name: "); ok {
			if len(trimmed) > 63 {
				t.Fatalf("generated task name %q exceeds 63 chars (%d)", trimmed, len(trimmed))
			}
			break
		}
	}
}
