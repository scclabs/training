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
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestWorkerPodSecurityHardening(t *testing.T) {
	// Non-RDMA single worker: strict defaults drop ALL capabilities with no adds,
	// enforce AllowPrivilegeEscalation=false, and suppress default SA token mount.
	tkSingle := task(1, 1)
	pod := WorkerPodSpec(tkSingle, Round{RunID: 1, Round: 1}, Options{DisallowHostNetwork: true})

	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		t.Fatalf("AutomountServiceAccountToken = %v, want false when ServiceAccountName is empty", pod.AutomountServiceAccountToken)
	}
	if pod.SecurityContext == nil || pod.SecurityContext.SeccompProfile == nil ||
		pod.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("pod SecurityContext = %+v, want RuntimeDefault seccompProfile", pod.SecurityContext)
	}
	sc := pod.Containers[0].SecurityContext
	if sc == nil {
		t.Fatal("container SecurityContext must not be nil")
	}
	if sc.Privileged == nil || *sc.Privileged {
		t.Fatalf("Privileged = %v, want false", sc.Privileged)
	}
	if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Fatalf("AllowPrivilegeEscalation = %v, want false", sc.AllowPrivilegeEscalation)
	}
	if sc.Capabilities == nil || !slices.Contains(sc.Capabilities.Drop, corev1.Capability("ALL")) || len(sc.Capabilities.Add) != 0 {
		t.Fatalf("Capabilities = %+v, want ALL dropped and none added for non-RDMA task", sc.Capabilities)
	}

	// RDMA multi-node worker: DisallowHostNetwork blocks HostNetwork, while strict mode
	// still preserves IPC_LOCK alongside Drop: ALL for RDMA memory registration.
	tkRDMA := task(2, 8)
	rdmaPod := WorkerPodSpec(tkRDMA, Round{RunID: 1, Round: 1}, Options{DisallowHostNetwork: true})
	if rdmaPod.HostNetwork || rdmaPod.HostIPC || rdmaPod.HostPID {
		t.Fatalf("host namespaces must be disabled when DisallowHostNetwork=true: net=%v ipc=%v pid=%v",
			rdmaPod.HostNetwork, rdmaPod.HostIPC, rdmaPod.HostPID)
	}
	rdmaSC := rdmaPod.Containers[0].SecurityContext
	if rdmaSC == nil || rdmaSC.Capabilities == nil ||
		!slices.Contains(rdmaSC.Capabilities.Drop, corev1.Capability("ALL")) ||
		!slices.Contains(rdmaSC.Capabilities.Add, corev1.Capability("IPC_LOCK")) {
		t.Fatalf("RDMA Capabilities = %+v, want Drop ALL + Add IPC_LOCK", rdmaSC)
	}

	// Explicit ServiceAccountName preserves token automount (e.g. IRSA / Workload Identity).
	saPod := WorkerPodSpec(tkSingle, Round{RunID: 1, Round: 1}, Options{ServiceAccountName: "irsa-worker"})
	if saPod.ServiceAccountName != "irsa-worker" || saPod.AutomountServiceAccountToken != nil {
		t.Fatalf("explicit ServiceAccountName should keep AutomountServiceAccountToken nil: sa=%q automount=%v",
			saPod.ServiceAccountName, saPod.AutomountServiceAccountToken)
	}

	// RelaxedWorkerSecurity opts out of AllowPrivilegeEscalation=false and Drop: ALL
	// for legacy root ML / sshd / MPI images while keeping Privileged=false.
	relaxedPod := WorkerPodSpec(tkRDMA, Round{RunID: 1, Round: 1}, Options{RelaxedWorkerSecurity: true})
	relaxedSC := relaxedPod.Containers[0].SecurityContext
	if relaxedSC == nil || relaxedSC.Privileged == nil || *relaxedSC.Privileged {
		t.Fatalf("relaxed mode Privileged = %+v, want false", relaxedSC)
	}
	if relaxedSC.AllowPrivilegeEscalation != nil || relaxedSC.Capabilities != nil {
		t.Fatalf("relaxed mode should omit AllowPrivilegeEscalation and Capabilities drop, got %+v", relaxedSC)
	}
}

func TestKueueAndWorkspaceMetadataSpoofingBlocked(t *testing.T) {
	tk := task(1, 1)
	tk.Labels = map[string]string{
		QueueNameLabel:                          NoQueue,
		"kueue.x-k8s.io/prebuilt-workload-name": "hijack-wl",
		"kueue.x-k8s.io/workload":               "hijack",
		LabelInstanceType:                       "forged-h100",
		testWorkspaceNameLabel:                  "ws-a",
	}
	tk.Annotations = map[string]string{
		"kueue.x-k8s.io/parent-workload": "parent-wl",
		testPriorityClassAnnotation:      "high-prio",
	}

	opts := Options{
		DefaultQueueName:         "enforced-q",
		EnforceDefaultQueue:      true,
		PassthroughLabelPrefixes: []string{"workspace.scclabs.dev/"},
	}
	tj := TrainJob(tk, Round{RunID: 1, Round: 1}, opts)
	if tj.Labels[QueueNameLabel] != "enforced-q" {
		t.Fatalf("queue-name = %q, want enforced-q when EnforceDefaultQueue=true", tj.Labels[QueueNameLabel])
	}
	if tj.Spec.Suspend == nil || !*tj.Spec.Suspend {
		t.Fatal("TrainJob must remain suspended when default queue is enforced")
	}
	for _, forbidden := range []string{"kueue.x-k8s.io/prebuilt-workload-name", "kueue.x-k8s.io/workload", LabelInstanceType} {
		if _, ok := tj.Labels[forbidden]; ok {
			t.Fatalf("forbidden/spoofed label %q leaked onto TrainJob: %+v", forbidden, tj.Labels)
		}
	}
	if tj.Labels[testWorkspaceNameLabel] != "ws-a" {
		t.Fatalf("configured passthrough label lost: %+v", tj.Labels)
	}
	if _, ok := tj.Annotations["kueue.x-k8s.io/parent-workload"]; ok {
		t.Fatalf("forbidden annotation leaked onto TrainJob: %+v", tj.Annotations)
	}
	if tj.Annotations[testPriorityClassAnnotation] != "high-prio" {
		t.Fatalf("allowlisted priority annotation lost: %+v", tj.Annotations)
	}

	// Without passthrough prefixes, workspace labels are not blindly copied.
	tjNoPrefix := TrainJob(tk, Round{RunID: 1, Round: 1}, Options{})
	if _, ok := tjNoPrefix.Labels[testWorkspaceNameLabel]; ok {
		t.Fatalf("unconfigured prefix label leaked onto TrainJob: %+v", tjNoPrefix.Labels)
	}

	// PropagateChildMetadata also enforces the same allowlist.
	meta := &metav1.ObjectMeta{Labels: tk.Labels, Annotations: tk.Annotations}
	childLabels, childAnns := PropagateChildMetadata(meta, map[string]string{"group": "g"}, "workspace.scclabs.dev/")
	if _, ok := childLabels["kueue.x-k8s.io/prebuilt-workload-name"]; ok {
		t.Fatalf("PropagateChildMetadata leaked prebuilt-workload-name: %+v", childLabels)
	}
	if _, ok := childLabels[LabelInstanceType]; ok {
		t.Fatalf("PropagateChildMetadata leaked forged instance-type label: %+v", childLabels)
	}
	if _, ok := childAnns["kueue.x-k8s.io/parent-workload"]; ok {
		t.Fatalf("PropagateChildMetadata leaked parent-workload annotation: %+v", childAnns)
	}
}
