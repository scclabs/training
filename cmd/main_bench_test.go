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
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func makeHeavyNode(i int) *corev1.Node {
	imgs := make([]corev1.ContainerImage, 0, 80)
	for j := range 80 {
		imgs = append(imgs, corev1.ContainerImage{
			Names: []string{
				fmt.Sprintf("ghcr.io/scclabs/ml-image-%02d@sha256:%s", j, strings.Repeat("a", 64)),
				fmt.Sprintf("ghcr.io/scclabs/ml-image-%02d:v1.0.%d", j, j),
			},
			SizeBytes: 8 * 1024 * 1024 * 1024,
		})
	}
	n := &corev1.Node{}
	n.Name = fmt.Sprintf("gpu-node-%04d", i)
	n.Labels = map[string]string{
		"kubernetes.io/hostname":  fmt.Sprintf("gpu-node-%04d", i),
		"nvidia.com/gpu.product":  "NVIDIA-H100-80GB-HBM3",
		"node.kubernetes.io/role": "gpu-worker",
	}
	n.Annotations = map[string]string{
		"kubectl.kubernetes.io/last-applied-configuration":       strings.Repeat(`{"apiVersion":"v1"}`, 200),
		"volumes.kubernetes.io/controller-managed-attach-detach": testValTrue,
	}
	n.ManagedFields = []metav1.ManagedFieldsEntry{{
		Manager:    "kubelet",
		Operation:  metav1.ManagedFieldsOperationUpdate,
		APIVersion: "v1",
	}}
	n.Spec = corev1.NodeSpec{
		PodCIDR: "10.244.1.0/24",
		Taints: []corev1.Taint{{
			Key:    "nvidia.com/gpu",
			Effect: corev1.TaintEffectNoSchedule,
		}},
	}
	n.Status = corev1.NodeStatus{
		Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		Images:     imgs,
		Addresses:  []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.1"}},
	}
	return n
}

func makeHeavyPod(i int) *corev1.Pod {
	env := make([]corev1.EnvVar, 0, 50)
	for j := range 50 {
		env = append(env, corev1.EnvVar{Name: fmt.Sprintf("ENV_%02d", j), Value: strings.Repeat("x", 64)})
	}
	p := &corev1.Pod{}
	p.Name = fmt.Sprintf("task-%04d-r1-1-node-0-0", i)
	p.Namespace = "bench-ns"
	p.Labels = map[string]string{
		"training.scclabs.dev/task":             fmt.Sprintf("task-%04d", i),
		"training.scclabs.dev/round":            "1",
		"training.scclabs.dev/run-id":           "1",
		"jobset.sigs.k8s.io/replicatedjob-name": testNodeName,
	}
	p.Annotations = map[string]string{
		"batch.kubernetes.io/job-completion-index":         "0",
		"kubectl.kubernetes.io/last-applied-configuration": strings.Repeat(`{"apiVersion":"v1"}`, 200),
	}
	p.ManagedFields = []metav1.ManagedFieldsEntry{{
		Manager:    "kube-controller-manager",
		Operation:  metav1.ManagedFieldsOperationUpdate,
		APIVersion: "v1",
	}}
	p.Spec = corev1.PodSpec{
		NodeName: fmt.Sprintf("gpu-node-%04d", i%100),
		Containers: []corev1.Container{{
			Name:    testNodeName,
			Image:   "ghcr.io/scclabs/train:latest",
			Command: []string{"/bin/sh", "-c", strings.Repeat("echo training\n", 100)},
			Env:     env,
		}},
	}
	p.Status = corev1.PodStatus{
		Phase:      corev1.PodRunning,
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: testNodeName,
			State: corev1.ContainerState{
				Running: &corev1.ContainerStateRunning{},
			},
		}},
	}
	return p
}

func findCacheTransform(match func(any) bool) func(any) (any, error) {
	for k, v := range managerCacheOptions().ByObject {
		if match(k) {
			return v.Transform
		}
	}
	return nil
}

func BenchmarkCacheTransformNode(b *testing.B) {
	transform := findCacheTransform(func(o any) bool { _, ok := o.(*corev1.Node); return ok })
	node := makeHeavyNode(0)
	b.ReportAllocs()
	b.ResetTimer()
	var retainedBytes int64
	for b.Loop() {
		out, err := transform(node.DeepCopy())
		if err != nil {
			b.Fatal(err)
		}
		if retainedBytes == 0 {
			raw, _ := json.Marshal(out)
			retainedBytes = int64(len(raw))
		}
	}
	b.ReportMetric(float64(retainedBytes), "retained-bytes/obj")
}

func BenchmarkCacheTransformPod(b *testing.B) {
	transform := findCacheTransform(func(o any) bool { _, ok := o.(*corev1.Pod); return ok })
	pod := makeHeavyPod(0)
	b.ReportAllocs()
	b.ResetTimer()
	var retainedBytes int64
	for b.Loop() {
		out, err := transform(pod.DeepCopy())
		if err != nil {
			b.Fatal(err)
		}
		if retainedBytes == 0 {
			raw, _ := json.Marshal(out)
			retainedBytes = int64(len(raw))
		}
	}
	b.ReportMetric(float64(retainedBytes), "retained-bytes/obj")
}

func BenchmarkCacheTransformTrainTask(b *testing.B) {
	transform := managerCacheOptions().DefaultTransform
	tk := &trainingv1alpha1.TrainTask{
		Name:      "heavy-task",
		Namespace: "bench-ns",
		Annotations: map[string]string{
			lastAppliedConfigAnnotation: strings.Repeat(`{"apiVersion":"training.scclabs.dev/v1alpha1"}`, 200),
			"kueue.x-k8s.io/priority":   "high",
		},
		ManagedFields: []metav1.ManagedFieldsEntry{{
			Manager:    "kubectl",
			Operation:  metav1.ManagedFieldsOperationApply,
			APIVersion: "training.scclabs.dev/v1alpha1",
		}},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  "pytorch/pytorch:2.4",
			Script: "torchrun train.py",
			RunID:  1,
			Roles:  []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 8}},
		},
	}
	b.ReportAllocs()
	b.ResetTimer()
	var retainedBytes int64
	for b.Loop() {
		out, err := transform(tk.DeepCopy())
		if err != nil {
			b.Fatal(err)
		}
		if retainedBytes == 0 {
			raw, _ := json.Marshal(out)
			retainedBytes = int64(len(raw))
		}
	}
	b.ReportMetric(float64(retainedBytes), "retained-bytes/obj")
}
