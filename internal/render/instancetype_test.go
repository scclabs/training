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
)

const (
	testFlavorName   = "gpu-5090-8x"
	testFlavorMemory = "990Gi"
	testFlavorPool   = "bare-metal"
	testGPUModel     = "NVIDIA-GeForce-RTX-5090"
	testCPUKey       = "cpu"
	testPoolKey      = "scclabs.dev/pool"
	testEphemeral2Ti = "2Ti"
	testMem61Gi      = "61Gi"
)

func TestApplyFlavorShapeDoesNotMutateInputAndOverridesCPUZeroGPU(t *testing.T) {
	tk := task(4, 1)
	tk.Spec.GPUType = "old-gpu"
	tk.Spec.NodeSelector = map[string]string{testPoolKey: "explicit", "zone": "z1"}
	tk.Spec.Tolerations = []corev1.Toleration{{Key: "maintenance", Operator: corev1.TolerationOpExists}}

	// Pure CPU flavor (gpu=0) must override the default 1 GPU and clear GPUType,
	// without mutating the input task.
	cpuOut := ApplyFlavorShape(tk, FlavorShape{
		CPU:          "16",
		Memory:       testMem61Gi,
		GPUs:         0,
		NodeSelector: map[string]string{testPoolKey: testFlavorPool, "tier": testCPUKey},
		Tolerations:  []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}},
	})
	if tk.Spec.Resources.EffectiveGPUsPerWorker() != 1 || tk.Spec.GPUType != "old-gpu" {
		t.Fatalf("input task was mutated: %+v", tk.Spec)
	}
	if cpuOut.Spec.Resources.CPU == nil || cpuOut.Spec.Resources.CPU.String() != "16" ||
		cpuOut.Spec.Resources.Memory == nil || cpuOut.Spec.Resources.Memory.String() != testMem61Gi ||
		cpuOut.Spec.Resources.EffectiveGPUsPerWorker() != 0 {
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

func TestFlavorRDMAAndEphemeralStorageRendering(t *testing.T) {
	flavor := &FlavorShape{
		CPU:              "125",
		Memory:           testFlavorMemory,
		GPUs:             8,
		GPUModel:         testGPUModel,
		EphemeralStorage: testEphemeral2Ti,
		RDMA: &RDMAProfile{
			Mode: RDMAModeMultus,
			Resources: corev1.ResourceList{
				"rdma/roce_hca": resource.MustParse("2"),
			},
			Annotations: map[string]string{
				"k8s.v1.cni.cncf.io/networks": "roce-net",
			},
		},
	}

	// With single-source RDMA precedence: flavor.RDMA enables Multus RDMA
	// automatically when spec.rdma is nil, and explicit spec.rdma=false disables it.
	tkNoRDMA := task(2, 1)
	tkNoRDMA.Spec.InstanceTypeRef = testFlavorName
	tkNoRDMA.Spec.RDMA = new(false)
	effNoRDMA := ApplyFlavorShape(tkNoRDMA, *flavor)
	jsNoRDMA := JobSet(effNoRDMA, Round{RunID: 1, Round: 1, Flavor: flavor}, Options{})
	podNoRDMA := jsNoRDMA.Spec.ReplicatedJobs[0].Template.Spec.Template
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
	effRDMA := ApplyFlavorShape(tkRDMA, *flavor)
	jsRDMA := JobSet(effRDMA, Round{RunID: 1, Round: 1, Flavor: flavor}, Options{})
	podRDMA := jsRDMA.Spec.ReplicatedJobs[0].Template.Spec.Template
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
	js := JobSet(tk, round, Options{})
	podMeta := js.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	if js.Labels[LabelInstanceType] != testFlavorName || podMeta.Labels[LabelInstanceType] != testFlavorName {
		t.Fatalf("labels = js:%v pod:%v", js.Labels, podMeta.Labels)
	}
}
