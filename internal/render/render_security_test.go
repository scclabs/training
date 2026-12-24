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
	"encoding/json"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
)

func TestWorkerPodSecurityHardening(t *testing.T) {
	// Non-RDMA worker: strict defaults drop ALL capabilities with no adds,
	// enforce AllowPrivilegeEscalation=false, and suppress default SA token mount.
	tkSingle := baseTask(1, 1)
	pod := WorkerPodSpec(tkSingle, Round{RunID: 1, Round: 1}, Options{DisallowHostNetwork: true})

	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		t.Fatalf("AutomountServiceAccountToken = %v, want false when ServiceAccountName is empty", pod.AutomountServiceAccountToken)
	}
	if pod.SecurityContext == nil || pod.SecurityContext.SeccompProfile == nil ||
		pod.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("pod SecurityContext = %+v, want RuntimeDefault seccompProfile", pod.SecurityContext)
	}
	sc := pod.Containers[0].SecurityContext
	if sc == nil || sc.Privileged == nil || *sc.Privileged {
		t.Fatalf("Privileged = %+v, want false", sc)
	}
	if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Fatalf("AllowPrivilegeEscalation = %v, want false", sc.AllowPrivilegeEscalation)
	}
	if sc.Capabilities == nil || !slices.Contains(sc.Capabilities.Drop, corev1.Capability("ALL")) || len(sc.Capabilities.Add) != 0 {
		t.Fatalf("Capabilities = %+v, want ALL dropped and none added for non-RDMA task", sc.Capabilities)
	}

	// Explicit RDMA worker: DisallowHostNetwork blocks HostNetwork, while strict mode
	// preserves IPC_LOCK alongside Drop: ALL unless DisallowRDMAIPCLock is set.
	tkRDMA := baseTask(2, 8)
	tkRDMA.Spec.Roles[0].RDMA = new(true)
	rdmaPod := WorkerPodSpec(tkRDMA, Round{RunID: 1, Round: 1}, Options{
		DisallowHostNetwork: true,
		RDMAResourceName:    "rdma/hca",
	})
	if rdmaPod.HostNetwork || rdmaPod.HostIPC || rdmaPod.HostPID {
		t.Fatalf("host namespaces must be disabled when DisallowHostNetwork=true")
	}
	rdmaSC := rdmaPod.Containers[0].SecurityContext
	if rdmaSC == nil || rdmaSC.Capabilities == nil ||
		!slices.Contains(rdmaSC.Capabilities.Drop, corev1.Capability("ALL")) ||
		!slices.Contains(rdmaSC.Capabilities.Add, corev1.Capability("IPC_LOCK")) {
		t.Fatalf("RDMA Capabilities = %+v, want Drop ALL + Add IPC_LOCK", rdmaSC)
	}

	// DisallowRDMAIPCLock omits IPC_LOCK for PSA baseline clusters.
	noIPCLockPod := WorkerPodSpec(tkRDMA, Round{RunID: 1, Round: 1}, Options{
		DisallowHostNetwork: true,
		DisallowRDMAIPCLock: true,
	})
	if len(noIPCLockPod.Containers[0].SecurityContext.Capabilities.Add) != 0 {
		t.Fatalf("expected no added capabilities when DisallowRDMAIPCLock=true")
	}

	// Explicit ServiceAccountName preserves token automount.
	saPod := WorkerPodSpec(tkSingle, Round{RunID: 1, Round: 1}, Options{ServiceAccountName: "irsa-worker"})
	if saPod.ServiceAccountName != "irsa-worker" || saPod.AutomountServiceAccountToken != nil {
		t.Fatalf("explicit ServiceAccountName should keep AutomountServiceAccountToken nil")
	}

	// RelaxedWorkerSecurity keeps Privileged=false while omitting capability drops.
	relaxedPod := WorkerPodSpec(tkRDMA, Round{RunID: 1, Round: 1}, Options{RelaxedWorkerSecurity: true})
	relaxedSC := relaxedPod.Containers[0].SecurityContext
	if relaxedSC == nil || relaxedSC.Privileged == nil || *relaxedSC.Privileged ||
		relaxedSC.AllowPrivilegeEscalation != nil || relaxedSC.Capabilities != nil {
		t.Fatalf("unexpected relaxed SecurityContext: %+v", relaxedSC)
	}
}

func TestKueueAndControlMetadataSpoofingBlocked(t *testing.T) {
	tk := baseTask(1, 1)
	tk.Labels = map[string]string{
		QueueNameLabel:                          NoQueue,
		"kueue.x-k8s.io/prebuilt-workload-name": "hijack-wl",
		"kueue.x-k8s.io/workload":               "hijack",
		"training.scclabs.dev/task":             "spoofed",
		testExternalTenantLabel:                 testTeamA,
	}
	tk.Annotations = map[string]string{
		"kueue.x-k8s.io/parent-workload": "parent-wl",
		testPriorityClassAnnotation:      testHighPrio,
	}
	tk.Spec.PodLabels = map[string]string{
		"training.scclabs.dev/role": "spoofed-role",
		"jobset.sigs.k8s.io/foo":    "bad",
		"custom.io/tier":            "gold",
	}

	opts := Options{
		DefaultQueueName:         "enforced-q",
		EnforceDefaultQueue:      true,
		PassthroughLabelPrefixes: []string{"tenant.example.com/", "custom.io/"},
	}
	js := JobSet(tk, Round{RunID: 1, Round: 1}, opts)
	if js.Labels[QueueNameLabel] != "enforced-q" {
		t.Fatalf("queue-name = %q, want enforced-q when EnforceDefaultQueue=true", js.Labels[QueueNameLabel])
	}
	if js.Spec.Suspend == nil || !*js.Spec.Suspend {
		t.Fatal("JobSet must remain suspended when default queue is enforced")
	}
	for _, forbidden := range []string{"kueue.x-k8s.io/prebuilt-workload-name", "kueue.x-k8s.io/workload"} {
		if _, ok := js.Labels[forbidden]; ok {
			t.Fatalf("forbidden label %q leaked onto JobSet", forbidden)
		}
	}
	if js.Labels[testExternalTenantLabel] != testTeamA {
		t.Fatalf("configured passthrough label lost: %+v", js.Labels)
	}
	podLabels := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Labels
	if podLabels[RoleLabel] != testRoleWorker || podLabels["custom.io/tier"] != "gold" {
		t.Fatalf("unexpected podLabels: %+v", podLabels)
	}
	if _, leaked := podLabels["jobset.sigs.k8s.io/foo"]; leaked {
		t.Fatal("reserved jobset.sigs.k8s.io/ label leaked into podLabels")
	}
}

// F2 fix: spec.podLabels and spec.podAnnotations are gated by the same
// --passthrough-label-prefixes allowlist as task-level metadata labels.
func TestPodLabelsAndAnnotationsRequirePassthroughPrefix(t *testing.T) {
	tk := baseTask(1, 0)
	tk.Spec.PodLabels = map[string]string{
		testWorkspaceInstanceTypeLabel: testH100SXM8,
		"tenant.example.com/team":      "attacker",
	}
	tk.Spec.PodAnnotations = map[string]string{
		testWorkspaceRDMALabel:     "true",
		"tenant.example.com/trace": "on",
	}

	// Default install: no passthrough prefixes -> nothing forwarded.
	js := JobSet(tk, Round{RunID: 1, Round: 1}, Options{})
	labels := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Labels
	anns := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Annotations
	if _, ok := labels[testWorkspaceInstanceTypeLabel]; ok {
		t.Fatalf("podLabel forwarded without passthrough prefix: %v", labels)
	}
	if _, ok := labels["tenant.example.com/team"]; ok {
		t.Fatalf("podLabel forwarded without passthrough prefix: %v", labels)
	}
	if _, ok := anns[testWorkspaceRDMALabel]; ok {
		t.Fatalf("podAnnotation forwarded without passthrough prefix: %v", anns)
	}

	// Opt-in prefix forwards matching keys only.
	js2 := JobSet(tk, Round{RunID: 1, Round: 1}, Options{PassthroughLabelPrefixes: []string{testWorkspacePrefix}})
	l2 := js2.Spec.ReplicatedJobs[0].Template.Spec.Template.Labels
	a2 := js2.Spec.ReplicatedJobs[0].Template.Spec.Template.Annotations
	if l2[testWorkspaceInstanceTypeLabel] != testH100SXM8 {
		t.Fatalf("allowed podLabel not forwarded: %v", l2)
	}
	if _, ok := l2["tenant.example.com/team"]; ok {
		t.Fatalf("non-allowed podLabel forwarded: %v", l2)
	}
	if a2[testWorkspaceRDMALabel] != testAnnotationTrue {
		t.Fatalf("allowed podAnnotation not forwarded: %v", a2)
	}
	if _, ok := a2["tenant.example.com/trace"]; ok {
		t.Fatalf("non-allowed podAnnotation forwarded: %v", a2)
	}

	// Multiple comma-separated prefixes (e.g. workspace + modeldock + datadock) forward all allowed keys.
	const (
		modelMountsKey = "modeldock.scclabs.dev/mounts"
		dataMountsKey  = "datadock.scclabs.dev/mounts"
	)
	tkMulti := tk.DeepCopy()
	tkMulti.Spec.PodAnnotations[modelMountsKey] = `[{"model":"qwen3","mountPath":"/models/qwen3"}]`
	tkMulti.Spec.Roles[0].PodAnnotations = map[string]string{
		dataMountsKey: `[{"dataset":"alpaca","mountPath":"/datasets/alpaca"}]`,
	}
	js3 := JobSet(tkMulti, Round{RunID: 1, Round: 1}, Options{
		PassthroughLabelPrefixes: []string{
			testWorkspacePrefix,
			"modeldock.scclabs.dev/",
			"datadock.scclabs.dev/",
		},
	})
	a3 := js3.Spec.ReplicatedJobs[0].Template.Spec.Template.Annotations
	if a3[modelMountsKey] == "" || a3[dataMountsKey] == "" {
		t.Fatalf("expected modeldock and datadock podAnnotations forwarded, got %v", a3)
	}
	if _, ok := a3["tenant.example.com/trace"]; ok {
		t.Fatalf("non-allowed podAnnotation forwarded with multi-prefix allowlist: %v", a3)
	}
}

// F6 fix: legacy in-container OpenSSH sshd is only used when the pod runs non-root
// (zero added capabilities). Root pods keep the hardened main container and run sshd
// in a dedicated native sidecar instead.
func TestLegacyInContainerSSHDRequiresNonRoot(t *testing.T) {
	mk := func(sc *trainingv1alpha1.PodSecurityContextSpec) *trainingv1alpha1.TrainTask {
		tk := baseTask(1, 0)
		tk.Spec.Command = nil
		tk.Spec.Script = testSleepInfinity
		tk.Spec.SSH = &trainingv1alpha1.SSHSpec{ServerRoles: []string{testRoleWorker}}
		tk.Spec.SecurityContext = sc
		return tk
	}

	rootPS := WorkerPodSpec(mk(nil), Round{RunID: 1, Round: 1}, Options{})
	rootMain := rootPS.Containers[0]
	if rootMain.SecurityContext == nil || rootMain.SecurityContext.Capabilities == nil ||
		len(rootMain.SecurityContext.Capabilities.Add) != 0 {
		t.Fatalf("root legacy sshd role must not add capabilities to main container: %+v", rootMain.SecurityContext)
	}
	if !slices.ContainsFunc(rootPS.InitContainers, func(c corev1.Container) bool {
		return c.Name == "training-sshd"
	}) {
		t.Fatalf("root legacy sshd role should run sshd in a dedicated sidecar: %+v", rootPS.InitContainers)
	}

	nonRootPS := WorkerPodSpec(mk(&trainingv1alpha1.PodSecurityContextSpec{
		RunAsNonRoot: new(true),
		RunAsUser:    new(int64(1000)),
	}), Round{RunID: 1, Round: 1}, Options{})
	nonRootMain := nonRootPS.Containers[0]
	if nonRootMain.SecurityContext == nil || nonRootMain.SecurityContext.Capabilities == nil ||
		len(nonRootMain.SecurityContext.Capabilities.Add) != 0 {
		t.Fatalf("non-root legacy sshd role must not add capabilities: %+v", nonRootMain.SecurityContext)
	}
	if slices.ContainsFunc(nonRootPS.InitContainers, func(c corev1.Container) bool {
		return c.Name == "training-sshd"
	}) {
		t.Fatalf("non-root legacy sshd role should keep sshd in-container, got sidecar: %+v", nonRootPS.InitContainers)
	}
}

func TestSSHBootstrapPinsHostKeyForVerification(t *testing.T) {
	task := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: testMPIImage,
			SSH: &trainingv1alpha1.SSHSpec{
				SecretName:  "ssh-hostkey-key",
				Port:        2222,
				ServerRoles: []string{testRoleWorker},
				ClientRoles: []string{testRoleLauncher},
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: testRoleWorker, Replicas: 2, Script: testSleepInfinity},
				{Name: testRoleLauncher, Replicas: 1, RendezvousScope: trainingv1alpha1.RendezvousScopeNone, Script: "mpirun app"},
			},
		},
	}
	task.Name = "ssh-hostkey-job"
	task.Namespace = "ml"

	// Built-in runtime: bootstrap configs and sshd argv point at the mounted Secret host key.
	js := JobSet(task, Round{RunID: 1, Round: 1}, Options{RuntimeImage: "ghcr.io/scclabs/training:v0.10.0"})
	workerPod := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	launcherPod := js.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec

	var serverCfg runtimehelper.BootstrapConfig
	if err := json.Unmarshal([]byte(envMap(workerPod.InitContainers[0].Env)["TRAINING_BOOTSTRAP_CONFIG"].Value), &serverCfg); err != nil {
		t.Fatalf("unmarshal worker bootstrap config: %v", err)
	}
	wantHostKey := runtimeSSHKeysDir + "/ssh_host_ed25519_key"
	if serverCfg.SSHServer == nil || serverCfg.SSHServer.HostKeyPath != wantHostKey {
		t.Fatalf("worker bootstrap SSHServer.HostKeyPath = %+v, want %q", serverCfg.SSHServer, wantHostKey)
	}
	mainCmd := workerPod.Containers[0].Command
	if !slices.Contains(mainCmd, "--host-key") || !slices.Contains(mainCmd, wantHostKey) {
		t.Fatalf("worker sshd argv must pin mounted host key %q, got %v", wantHostKey, mainCmd)
	}

	var clientCfg runtimehelper.BootstrapConfig
	if err := json.Unmarshal([]byte(envMap(launcherPod.InitContainers[0].Env)["TRAINING_BOOTSTRAP_CONFIG"].Value), &clientCfg); err != nil {
		t.Fatalf("unmarshal launcher bootstrap config: %v", err)
	}
	if clientCfg.SSHClient == nil || clientCfg.SSHClient.HostKeyPath != wantHostKey ||
		clientCfg.SSHClient.KnownHostsPath != runtimeSSHKnownHostsPath {
		t.Fatalf("launcher bootstrap SSHClient = %+v, want HostKeyPath=%q KnownHostsPath=%q",
			clientCfg.SSHClient, wantHostKey, runtimeSSHKnownHostsPath)
	}

	// Legacy shell bootstrap: strict verification from the mounted host key with a
	// generated fallback, and host key generation restricted to owner-only permissions.
	legacy := JobSet(task, Round{RunID: 1, Round: 1}, Options{RuntimeImage: "disabled"})
	legacyWorkerPod := legacy.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	legacyLauncherPod := legacy.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec
	serverScript := legacyWorkerPod.InitContainers[0].Command[2]
	for _, want := range []string{
		wantHostKey,
		"ssh-keygen -t ed25519 -N '' -f",
		"chmod 0600",
		"HostKey $HOST_KEY",
	} {
		if !strings.Contains(serverScript, want) {
			t.Fatalf("legacy server bootstrap script missing %q:\n%s", want, serverScript)
		}
	}
	clientScript := legacyLauncherPod.InitContainers[0].Command[2]
	for _, want := range []string{
		wantHostKey,
		"ssh-keygen -y -f",
		"known_hosts",
		"chmod 0644",
		"StrictHostKeyChecking $STRICT",
		"UserKnownHostsFile $UKH",
	} {
		if !strings.Contains(clientScript, want) {
			t.Fatalf("legacy client bootstrap script missing %q:\n%s", want, clientScript)
		}
	}
}

func TestRenderDeepReviewRegressions(t *testing.T) {
	// 1. User sidecars & initContainers do not mount training-ssh-key and always set NVIDIA_VISIBLE_DEVICES=void.
	tk := baseTask(2, 0)
	tk.Spec.Image = testMPIImage
	tk.Spec.SSH = &trainingv1alpha1.SSHSpec{SecretName: "ssh-k", Port: 2222, ServerRoles: []string{testRoleWorker}}
	tk.Spec.Env = []corev1.EnvVar{{Name: "CUSTOM_DUP", Value: "user-val"}}
	tk.Spec.InitContainers = []trainingv1alpha1.InitContainerSpec{{
		Name: "init-prep", Image: testMPIImage, Command: []string{"/bin/true"},
	}}
	tk.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "tail-log", Image: testMPIImage, Command: []string{"/bin/sh", "-c", "tail -f /dev/null"},
		Ports: []trainingv1alpha1.ContainerPortSpec{{Name: sshPortName, ContainerPort: 2200}},
	}}
	opts := Options{
		RuntimeImage:         "ghcr.io/scclabs/training:test",
		DefaultEnvByResource: map[string]map[string]string{string(GPUKey): {"CUSTOM_DUP": "default-val"}},
		DefaultWorkerCPU:     "8",
		DefaultWorkerMemory:  "16Gi",
		DisallowHostNetwork:  false,
	}
	opts.Compile()
	ps := WorkerPodSpec(tk, Round{RunID: 1, Round: 1}, opts)

	for _, p := range ps.Containers[0].Ports {
		if p.ContainerPort == 2222 && p.Name == sshPortName {
			t.Fatalf("main container SSH port collided with sidecar port named 'ssh': %+v", ps.Containers[0].Ports)
		}
	}
	for _, ic := range ps.InitContainers {
		if ic.Name != "init-prep" && ic.Name != "tail-log" {
			continue
		}
		for _, vm := range ic.VolumeMounts {
			if vm.Name == naming.SSHKeyVolumeName {
				t.Fatalf("user aux container %q must not mount training-ssh-key", ic.Name)
			}
		}
		if !slices.ContainsFunc(ic.Env, func(e corev1.EnvVar) bool {
			return e.Name == nvidiaVisibleDevicesEnv && e.Value == nvidiaVisibleDevicesVoid
		}) {
			t.Fatalf("user aux container %q must set NVIDIA_VISIBLE_DEVICES=void, got %+v", ic.Name, ic.Env)
		}
	}

	// 2. Multi-role HostNetwork injects task-wide PodAntiAffinity.
	multiHN := baseTask(1, 0)
	multiHN.Spec.RDMA = new(true)
	multiHN.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{Name: "head", Replicas: 1, Script: testSleepInfinity},
		{Name: testRoleWorker, Replicas: 1, Script: testSleepInfinity},
	}
	jsHN := JobSet(multiHN, Round{RunID: 1, Round: 1}, Options{DisallowHostNetwork: false})
	aff := jsHN.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Affinity
	if aff == nil || aff.PodAntiAffinity == nil ||
		len(aff.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) == 0 {
		t.Fatalf("expected task-wide PodAntiAffinity for multi-role HostNetwork task, got %+v", aff)
	}

	// 3. Non-root Secret defaultMode uses 0440 when fsGroup set and 0444 when non-root without fsGroup.
	const secVolName = "sec-creds"
	secTk := baseTask(1, 0)
	secTk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name: secVolName, MountPath: "/sec-creds", Secret: &corev1.SecretVolumeSource{SecretName: "my-sec"},
	}}
	secTk.Spec.SecurityContext = &trainingv1alpha1.PodSecurityContextSpec{RunAsNonRoot: new(true)}
	psNR := WorkerPodSpec(secTk, Round{RunID: 1, Round: 1}, Options{})
	for _, v := range psNR.Volumes {
		if v.Name == secVolName && (v.Secret.DefaultMode == nil || *v.Secret.DefaultMode != 0o444) {
			t.Fatalf("non-root secret without fsGroup should default to 0444, got %v", v.Secret.DefaultMode)
		}
	}
	secTk.Spec.SecurityContext.FSGroup = new(int64(1000))
	psFS := WorkerPodSpec(secTk, Round{RunID: 1, Round: 1}, Options{})
	for _, v := range psFS.Volumes {
		if v.Name == secVolName && (v.Secret.DefaultMode == nil || *v.Secret.DefaultMode != 0o440) {
			t.Fatalf("non-root secret with fsGroup should default to 0440, got %v", v.Secret.DefaultMode)
		}
	}
}
