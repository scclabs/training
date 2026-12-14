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

package render

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	testFlavorName   = "gpu-5090-8x"
	testFlavorMemory = "990Gi"
	testFlavorPool   = "bare-metal"
	testGPUModel     = "NVIDIA-GeForce-RTX-5090"
	testCPUKey       = "cpu"
	testMemKey       = "memory"
	testGPUKey       = "gpu"
	testRDMAKey      = "rdma"
	testModeKey      = "mode"
	testPoolKey      = "scclabs.dev/pool"
	testEphemeral2Ti = "2Ti"
	testMem61Gi      = "61Gi"
	testMem64Gi      = "64Gi"
)

func flavorObject(spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "InstanceType",
		"metadata":   map[string]any{"name": testFlavorName},
		"spec":       spec,
	}}
}

func TestParseInstanceType(t *testing.T) {
	shape, err := ParseInstanceType(flavorObject(map[string]any{
		testCPUKey:         "125",
		testMemKey:         testFlavorMemory,
		testGPUKey:         int64(8),
		"gpuModel":         testGPUModel,
		"ephemeralStorage": testEphemeral2Ti,
		testRDMAKey: map[string]any{
			testModeKey: RDMAModeHostNetwork,
			"resources": map[string]any{
				"rdma/hca": "1",
			},
		},
		"nodeSelector": map[string]any{testPoolKey: testFlavorPool},
		"tolerations": []any{
			map[string]any{
				"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule",
			},
			map[string]any{
				"key": "pool", "operator": "Equal", "value": testGPUKey, "effect": "NoSchedule",
			},
		},
	}))
	if err != nil {
		t.Fatalf("ParseInstanceType: %v", err)
	}
	if shape.CPU != "125" || shape.GPUs != 8 || shape.GPUModel != testGPUModel || shape.EphemeralStorage != testEphemeral2Ti {
		t.Fatalf("shape = %+v", shape)
	}
	if shape.Memory != testFlavorMemory || shape.NodeSelector[testPoolKey] != testFlavorPool {
		t.Fatalf("memory = %q selector = %v", shape.Memory, shape.NodeSelector)
	}
	if shape.RDMA == nil || shape.RDMA.Mode != RDMAModeHostNetwork {
		t.Fatalf("rdma = %+v", shape.RDMA)
	}
	if q := shape.RDMA.Resources[RDMAKey]; q.Value() != 1 {
		t.Fatalf("rdma resources = %+v", shape.RDMA.Resources)
	}
	if len(shape.Tolerations) != 2 || shape.Tolerations[0].Key != "nvidia.com/gpu" || shape.Tolerations[1].Value != testGPUKey {
		t.Fatalf("tolerations = %+v", shape.Tolerations)
	}
}

func TestParseInstanceTypeCPUOnly(t *testing.T) {
	shape, err := ParseInstanceType(flavorObject(map[string]any{
		testCPUKey: "16",
		testMemKey: testMem61Gi,
	}))
	if err != nil {
		t.Fatalf("ParseInstanceType CPU-only: %v", err)
	}
	if shape.CPU != "16" || shape.Memory != testMem61Gi || shape.GPUs != 0 || shape.GPUModel != "" || shape.RDMA != nil {
		t.Fatalf("shape = %+v", shape)
	}
}

func TestParseInstanceTypeRejectsInvalidFields(t *testing.T) {
	cases := []struct {
		name string
		obj  *unstructured.Unstructured
	}{
		{"nil", nil},
		{"missing cpu", flavorObject(map[string]any{testMemKey: testMem64Gi})},
		{"invalid cpu", flavorObject(map[string]any{testCPUKey: "many", testMemKey: testMem64Gi})},
		{"invalid memory", flavorObject(map[string]any{testCPUKey: "8", testMemKey: "lots"})},
		{"negative gpu", flavorObject(map[string]any{testCPUKey: "8", testMemKey: testMem64Gi, testGPUKey: int64(-1)})},
		{"legacy bool rdma", flavorObject(map[string]any{testCPUKey: "8", testMemKey: testMem64Gi, testRDMAKey: true})},
		{"invalid rdma mode", flavorObject(map[string]any{
			testCPUKey: "8", testMemKey: testMem64Gi,
			testRDMAKey: map[string]any{testModeKey: "Warp", "resources": map[string]any{"rdma/hca": "1"}},
		})},
		{"empty rdma resources", flavorObject(map[string]any{
			testCPUKey: "8", testMemKey: testMem64Gi,
			testRDMAKey: map[string]any{testModeKey: RDMAModeHostNetwork},
		})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseInstanceType(tc.obj); err == nil {
				t.Fatalf("case %q accepted invalid InstanceType", tc.name)
			}
		})
	}
}

func TestApplyInstanceTypeShapeDoesNotMutateInputAndOverridesCPUZeroGPU(t *testing.T) {
	tk := task(4, 1)
	tk.Spec.GPUType = "old-gpu"
	tk.Spec.NodeSelector = map[string]string{testPoolKey: "explicit", "zone": "z1"}
	tk.Spec.Tolerations = []corev1.Toleration{{Key: "maintenance", Operator: corev1.TolerationOpExists}}

	// Pure CPU flavor (gpu=0) must override the default 1 GPU and clear GPUType,
	// without mutating the input task.
	cpuOut := ApplyInstanceTypeShape(tk, InstanceTypeShape{
		CPU:          "16",
		Memory:       testMem61Gi,
		GPUs:         0,
		NodeSelector: map[string]string{testPoolKey: testFlavorPool, "tier": testCPUKey},
		Tolerations:  []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}},
	})
	if tk.Spec.Resources.GPUsPerWorker != 1 || tk.Spec.GPUType != "old-gpu" {
		t.Fatalf("input task was mutated: %+v", tk.Spec)
	}
	if cpuOut.Spec.Resources.CPU != "16" || cpuOut.Spec.Resources.Memory != testMem61Gi || cpuOut.Spec.Resources.GPUsPerWorker != 0 {
		t.Fatalf("cpuOut resources = %+v", cpuOut.Spec.Resources)
	}
	if cpuOut.Spec.GPUType != "" {
		t.Fatalf("cpuOut gpuType = %q, want empty", cpuOut.Spec.GPUType)
	}
	if cpuOut.Spec.NodeSelector[testPoolKey] != "explicit" || cpuOut.Spec.NodeSelector["tier"] != testCPUKey {
		t.Fatalf("nodeSelector = %v", cpuOut.Spec.NodeSelector)
	}
	if len(cpuOut.Spec.Tolerations) != 2 || cpuOut.Spec.Tolerations[0].Key != "dedicated" {
		t.Fatalf("tolerations = %+v", cpuOut.Spec.Tolerations)
	}
}

func TestInstanceTypeRDMAAndEphemeralStorageRendering(t *testing.T) {
	flavor := &InstanceTypeShape{
		CPU:              "125",
		Memory:           testFlavorMemory,
		GPUs:             8,
		GPUModel:         testGPUModel,
		EphemeralStorage: testEphemeral2Ti,
		RDMA: &InstanceTypeRDMA{
			Mode: RDMAModeMultus,
			Resources: corev1.ResourceList{
				"rdma/roce_hca": resource.MustParse("2"),
			},
			Annotations: map[string]string{
				"k8s.v1.cni.cncf.io/networks": "roce-net",
			},
		},
	}

	// With single-source RDMA precedence: InstanceType.RDMA enables Multus RDMA
	// automatically when spec.rdma is nil, and explicit spec.rdma=false disables it.
	tkNoRDMA := task(2, 1)
	tkNoRDMA.Spec.InstanceTypeRef = testFlavorName
	tkNoRDMA.Spec.RDMA = new(false)
	effNoRDMA := ApplyInstanceTypeShape(tkNoRDMA, *flavor)
	rtNoRDMA := TrainingRuntime(effNoRDMA, Round{RunID: 1, Round: 1, Flavor: flavor}, Options{})
	podNoRDMA := rtNoRDMA.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template
	if podNoRDMA.Spec.HostNetwork {
		t.Fatalf("unexpected HostNetwork with spec.rdma=false")
	}
	if _, ok := podNoRDMA.Spec.Containers[0].Resources.Limits["rdma/roce_hca"]; ok {
		t.Fatalf("unexpected RDMA resource with spec.rdma=false")
	}
	if q := podNoRDMA.Spec.Containers[0].Resources.Requests[corev1.ResourceEphemeralStorage]; q.String() != testEphemeral2Ti {
		t.Fatalf("ephemeral-storage = %q, want 2Ti", q.String())
	}

	// When spec.rdma is nil and flavor declares RDMA, Multus RDMA resources + annotations
	// are injected automatically without enabling hostNetwork or requiring hidden labels.
	tkRDMA := task(2, 1)
	tkRDMA.Spec.InstanceTypeRef = testFlavorName
	effRDMA := ApplyInstanceTypeShape(tkRDMA, *flavor)
	rtRDMA := TrainingRuntime(effRDMA, Round{RunID: 1, Round: 1, Flavor: flavor}, Options{})
	podRDMA := rtRDMA.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template
	if podRDMA.Spec.HostNetwork {
		t.Fatalf("Multus mode must not enable HostNetwork")
	}
	if q := podRDMA.Spec.Containers[0].Resources.Limits["rdma/roce_hca"]; q.Value() != 2 {
		t.Fatalf("rdma resource = %q, want 2", q.String())
	}
	if podRDMA.Annotations["k8s.v1.cni.cncf.io/networks"] != "roce-net" {
		t.Fatalf("pod annotations = %+v", podRDMA.Annotations)
	}
}

func TestInstanceTypeRefLabelsWorkers(t *testing.T) {
	tk := task(2, 4)
	tk.Spec.InstanceTypeRef = testFlavorName
	round := Round{RunID: 1, Round: 1}
	rt := TrainingRuntime(tk, round, Options{})
	podMeta := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	if rt.Labels[LabelInstanceType] != testFlavorName || podMeta.Labels[LabelInstanceType] != testFlavorName {
		t.Fatalf("labels = rt:%v pod:%v", rt.Labels, podMeta.Labels)
	}
}
