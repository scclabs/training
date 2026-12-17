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

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func TestMultiRolePodAntiAffinityB04(t *testing.T) {
	const (
		cpuWorkerRole = "cpu-worker"
		gpuWorkerRole = "gpu-worker"
	)
	tk := task(1, 0)
	tk.Spec.Workers = nil
	tk.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{Name: "head", Replicas: 1, Command: []string{"ray start --head"}},
		{Name: cpuWorkerRole, Replicas: 4, Command: []string{"ray start"},
			Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(0)), CPU: qtyPtr("2"), Memory: qtyPtr("4Gi")}},
		{Name: gpuWorkerRole, Replicas: 2, Command: []string{"ray start"},
			Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(8)), CPU: qtyPtr("16"), Memory: qtyPtr("64Gi")}},
	}
	js := JobSet(tk, Round{RunID: 1, Round: 1}, Options{})
	if len(js.Spec.ReplicatedJobs) != 3 {
		t.Fatalf("expected 3 replicatedJobs, got %d", len(js.Spec.ReplicatedJobs))
	}
	checked := 0
	for _, rj := range js.Spec.ReplicatedJobs {
		parallelism := int32(1)
		if rj.Template.Spec.Parallelism != nil {
			parallelism = *rj.Template.Spec.Parallelism
		}
		pod := rj.Template.Spec.Template.Spec
		if parallelism <= 1 {
			if pod.Affinity != nil && pod.Affinity.PodAntiAffinity != nil {
				t.Fatalf("single-replica role %s should not have PodAntiAffinity", rj.Name)
			}
			continue
		}
		if pod.Affinity == nil || pod.Affinity.PodAntiAffinity == nil {
			t.Fatalf("role %s missing PodAntiAffinity", rj.Name)
		}
		checked++
		switch rj.Name {
		case cpuWorkerRole:
			terms := pod.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution
			if len(terms) != 1 {
				t.Fatalf("cpu-worker expected Preferred PodAntiAffinity, got %+v", pod.Affinity.PodAntiAffinity)
			}
			sel := terms[0].PodAffinityTerm.LabelSelector.MatchLabels
			if sel[RoleLabel] != cpuWorkerRole || sel[InstanceLabel] != tk.Name {
				t.Fatalf("B04: cpu-worker anti-affinity selector = %v", sel)
			}
		case gpuWorkerRole:
			terms := pod.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution
			if len(terms) != 1 {
				t.Fatalf("gpu-worker expected Required PodAntiAffinity, got %+v", pod.Affinity.PodAntiAffinity)
			}
			sel := terms[0].LabelSelector.MatchLabels
			if sel[RoleLabel] != gpuWorkerRole || sel[InstanceLabel] != tk.Name {
				t.Fatalf("B04: gpu-worker anti-affinity selector = %v", sel)
			}
		}
	}
	if checked != 2 {
		t.Fatalf("expected to verify 2 multi-replica roles, checked %d", checked)
	}
}

func TestQueuedPodAntiAffinityCompatWithKueueTAS(t *testing.T) {
	// Queued sub-node GPU workload (non-hostNetwork) uses soft Preferred anti-affinity so
	// Kueue TAS hostname topology assignments never deadlock against hard anti-affinity.
	tkSub := task(2, 1)
	tkSub.Labels = map[string]string{QueueNameLabel: "ondemand"}
	podSub := WorkerPodSpec(tkSub, Round{RunID: 1, Round: 1}, Options{})
	if podSub.Affinity == nil || podSub.Affinity.PodAntiAffinity == nil {
		t.Fatal("expected PodAntiAffinity for queued multi-worker task")
	}
	if len(podSub.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution) != 1 ||
		len(podSub.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 0 {
		t.Fatalf("queued non-hostNetwork task must use soft Preferred anti-affinity, got %+v", podSub.Affinity.PodAntiAffinity)
	}

	// Queued HostNetwork RDMA workload must retain hard Required anti-affinity to avoid host port conflicts.
	tkHostNet := task(2, 8)
	tkHostNet.Labels = map[string]string{QueueNameLabel: "ondemand"}
	podHostNet := WorkerPodSpec(tkHostNet, Round{RunID: 1, Round: 1}, Options{DisallowHostNetwork: false})
	if !podHostNet.HostNetwork {
		t.Fatal("expected HostNetwork=true for 2x8 standalone RDMA task")
	}
	if len(podHostNet.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 1 {
		t.Fatalf("hostNetwork RDMA task must retain hard Required anti-affinity, got %+v", podHostNet.Affinity.PodAntiAffinity)
	}
}
