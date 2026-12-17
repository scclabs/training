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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func TestPreflightShellQuotingAndEnvFromIsolation(t *testing.T) {
	tk := task(1, 1)
	tk.Spec.EnvFrom = []corev1.EnvFromSource{{
		SecretRef: &corev1.SecretEnvSource{Name: "api-secrets"},
	}}
	tk.Spec.SharedStorage = []trainingv1alpha1.StorageMount{{
		ClaimName: "pvc",
		MountPath: "/data/foo'$(id)'bar",
	}}
	tk.Spec.PreflightCheck = &trainingv1alpha1.PreflightCheckSpec{Enabled: true}

	rt := TrainingRuntime(tk, Round{RunID: 1, Round: 1}, Options{})
	pod := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if len(pod.InitContainers) != 1 || pod.InitContainers[0].Name != PreflightContainerName {
		t.Fatalf("expected preflight init container, got %+v", pod.InitContainers)
	}
	pf := pod.InitContainers[0]
	// Built-in preflight (empty CustomCommand) must NOT inherit Secret EnvFrom!
	if len(pf.EnvFrom) != 0 {
		t.Fatalf("built-in preflight container must not receive EnvFrom secrets: %+v", pf.EnvFrom)
	}
	script := pf.Command[3]
	if !strings.Contains(script, `'/data/foo'\''$(id)'\''bar'`) {
		t.Fatalf("preflight script did not single-quote mountPath safely:\n%s", script)
	}

	// When CustomCommand is set, EnvFrom is mounted for the user's check command.
	tk.Spec.PreflightCheck.CustomCommand = "python check.py"
	rt2 := TrainingRuntime(tk, Round{RunID: 1, Round: 1}, Options{})
	pf2 := rt2.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.InitContainers[0]
	if len(pf2.EnvFrom) != 1 {
		t.Fatalf("custom preflight command should inherit EnvFrom, got %+v", pf2.EnvFrom)
	}
}

func TestMultiRolePodAntiAffinityB04(t *testing.T) {
	const (
		cpuWorkerRole = "cpu-worker"
		gpuWorkerRole = "gpu-worker"
	)
	tk := task(1, 0)
	tk.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{Name: "head", Replicas: 1, Command: []string{"ray start --head"}},
		{Name: cpuWorkerRole, Replicas: 4, Command: []string{"ray start"},
			Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: 0, CPU: "2", Memory: "4Gi"}},
		{Name: gpuWorkerRole, Replicas: 2, Command: []string{"ray start"},
			Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: 8, CPU: "16", Memory: "64Gi"}},
	}
	rt := TrainingRuntime(tk, Round{RunID: 1, Round: 1}, Options{})
	if len(rt.Spec.Template.Spec.ReplicatedJobs) != 3 {
		t.Fatalf("expected 3 replicatedJobs, got %d", len(rt.Spec.Template.Spec.ReplicatedJobs))
	}
	checked := 0
	for _, rj := range rt.Spec.Template.Spec.ReplicatedJobs {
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

func TestTaskNetworkPolicyHardenedMetadataAndExposedPorts(t *testing.T) {
	tk := task(2, 1)
	tk.Spec.Ports = []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}}
	np := TaskNetworkPolicy(tk, Options{
		ExposedPortIngressNamespaces: []string{"ingress-gw", "monitoring"},
	})
	// Ingress must have rule 0 (peer pods) and rule 1 (same-ns + allowlisted-ns for exposed port 6006).
	if len(np.Spec.Ingress) != 2 {
		t.Fatalf("expected 2 ingress rules, got %d", len(np.Spec.Ingress))
	}
	portRule := np.Spec.Ingress[1]
	if len(portRule.From) != 3 {
		t.Fatalf("exposed port ingress must restrict From to same-ns + 2 allowlisted namespaces (not open to 0.0.0.0/0), got %+v", portRule.From)
	}
	if portRule.From[0].PodSelector == nil ||
		portRule.From[1].NamespaceSelector == nil ||
		portRule.From[2].NamespaceSelector == nil {
		t.Fatalf("unexpected exposed port From peers: %+v", portRule.From)
	}

	// Egress must block AWS/GCP/Azure/Alibaba/IPv6 link-local metadata endpoints.
	var blocked []string
	for _, e := range np.Spec.Egress {
		for _, to := range e.To {
			if to.IPBlock != nil {
				blocked = append(blocked, to.IPBlock.Except...)
			}
		}
	}
	joined := strings.Join(blocked, ",")
	for _, want := range []string{"169.254.0.0/16", "100.100.100.200/32", "fd00:ec2::254/128", "fe80::/10"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("TaskNetworkPolicy missing metadata CIDR block %q (got %v)", want, blocked)
		}
	}
}

func TestNoPrivateDefaultDatasetCSIDriver(t *testing.T) {
	tk := task(1, 0)
	tk.Spec.DatasetMounts = []trainingv1alpha1.DatasetMountSpec{{Name: "ds", URI: "s3://bucket/prefix"}}
	rt := TrainingRuntime(tk, Round{RunID: 1, Round: 1}, Options{DatasetCSIDriver: ""})
	vols := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Volumes
	for _, v := range vols {
		if v.CSI != nil {
			t.Fatalf("must not silently inject private CSI driver when DatasetCSIDriver is empty, got %+v", v.CSI)
		}
	}

	rt2 := TrainingRuntime(tk, Round{RunID: 1, Round: 1}, Options{DatasetCSIDriver: "s3.csi.aws.com"})
	foundCSI := false
	for _, v := range rt2.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Volumes {
		if v.CSI != nil && v.CSI.Driver == "s3.csi.aws.com" {
			foundCSI = true
		}
	}
	if !foundCSI {
		t.Fatal("expected configured CSI driver s3.csi.aws.com on volume")
	}
}

func TestPreflightHardwareRunsInMainContainerForFlavorOrDisallowedInitDevices(t *testing.T) {
	tk := task(1, 1)
	tk.Spec.InstanceTypeRef = "gpu-5090-1x"
	tk.Spec.PreflightCheck = &trainingv1alpha1.PreflightCheckSpec{Enabled: true, TimeoutSeconds: 60}
	tk.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}

	flavor := &FlavorShape{CPU: "15", Memory: "123Gi", GPUs: 1, GPUModel: "NVIDIA-GeForce-RTX-5090"}
	pod := WorkerPodSpec(tk, Round{RunID: 1, Round: 1, Flavor: flavor}, Options{})
	if len(pod.InitContainers) != 0 {
		t.Fatalf("flavor-backed GPU preflight must not add initContainer requesting extended devices, got %+v", pod.InitContainers)
	}
	mainCmd := pod.Containers[0].Command
	if len(mainCmd) != 5 || !strings.Contains(mainCmd[2], PreflightFailureMarker) || !strings.Contains(mainCmd[3], "nvidia-smi") {
		t.Fatalf("expected main-container preflight gate + debug wrapper, got %q", mainCmd)
	}

	// Same behavior for standalone GPU task when DisallowPreflightInitDevices=true.
	tkStandalone := task(1, 1)
	tkStandalone.Spec.PreflightCheck = &trainingv1alpha1.PreflightCheckSpec{Enabled: true}
	podNoInitDev := WorkerPodSpec(tkStandalone, Round{RunID: 1, Round: 1}, Options{DisallowPreflightInitDevices: true})
	if len(podNoInitDev.InitContainers) != 0 {
		t.Fatalf("DisallowPreflightInitDevices must move GPU preflight into main container, got %+v", podNoInitDev.InitContainers)
	}

	// Non-device preflight (checkGPU=false) on a flavor-backed task still uses the lightweight initContainer without GPUs.
	tkStorageOnly := task(1, 1)
	tkStorageOnly.Spec.PreflightCheck = &trainingv1alpha1.PreflightCheckSpec{Enabled: true, CheckGPU: new(false)}
	podInitOnly := WorkerPodSpec(tkStorageOnly, Round{RunID: 1, Round: 1, Flavor: flavor}, Options{})
	if len(podInitOnly.InitContainers) != 1 || podInitOnly.InitContainers[0].Name != PreflightContainerName {
		t.Fatalf("checkGPU=false should still use lightweight preflight initContainer, got %+v", podInitOnly.InitContainers)
	}
	if _, hasGPU := podInitOnly.InitContainers[0].Resources.Limits[GPUKey]; hasGPU {
		t.Fatalf("lightweight preflight initContainer must not request GPU: %+v", podInitOnly.InitContainers[0].Resources)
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
