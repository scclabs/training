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
	"time"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

const (
	testTaskName                = "nccl"
	testWorkspaceNameLabel      = "workspace.scclabs.dev/name"
	testPriorityClassAnnotation = "kueue.x-k8s.io/workload-priority-class"
	testDataClaim               = "data"
)

func task(workers, gpus int32) *trainingv1alpha1.TrainTask {
	return &trainingv1alpha1.TrainTask{
		Name: testTaskName, Namespace: "training",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "example/nccl:latest",
			Command: []string{"echo hello"},
			Workers: new(workers),
			Resources: trainingv1alpha1.WorkerResources{
				GPUsPerWorker: new(gpus),
				CPU:           qtyPtr("16"),
				Memory:        qtyPtr("64Gi"),
			},
			GPUType: "NVIDIA-A100-SXM4-80GB",
		},
	}
}

func TestNamesStayWithinDNSLabel(t *testing.T) {
	long := strings.Repeat("a", 63)
	got := Names(long, Round{RunID: 12, Round: 34})
	if len(got) > 63 {
		t.Fatalf("name %q is %d chars, want <= 63", got, len(got))
	}
	if !strings.HasSuffix(got, "-r12-34") {
		t.Fatalf("name %q lost the run/round suffix", got)
	}
	if got := Names(testTaskName, Round{RunID: 1, Round: 1}); got != "nccl-r1-1" {
		t.Fatalf("got %q", got)
	}
}

func TestJobSetQueueNameAndSuspend(t *testing.T) {
	const defaultQueue = "team-a"
	round := Round{RunID: 1, Round: 1}

	// No queue anywhere: the operator leaves scheduling alone.
	tk := task(2, 8)
	js := JobSet(tk, round, Options{})
	if _, ok := js.Labels[QueueNameLabel]; ok {
		t.Fatal("an unqueued JobSet must not carry a Kueue queue label")
	}
	if js.Spec.Suspend != nil {
		t.Fatal("an unqueued JobSet must be created unsuspended")
	}

	// The operator default applies when the task names no queue.
	js = JobSet(tk, round, Options{DefaultQueueName: defaultQueue})
	if got := js.Labels[QueueNameLabel]; got != defaultQueue {
		t.Fatalf("queue label = %q, want %q", got, defaultQueue)
	}
	if js.Spec.Suspend == nil || !*js.Spec.Suspend {
		t.Fatal("a queued JobSet must be created suspended for Kueue")
	}

	// The task's own queue label overrides the default.
	tk.Labels = map[string]string{QueueNameLabel: "research"}
	js = JobSet(tk, round, Options{DefaultQueueName: defaultQueue})
	if got := js.Labels[QueueNameLabel]; got != "research" {
		t.Fatalf("queue label = %q, want research", got)
	}

	// "none" opts a single task out even when a default queue exists.
	tk.Labels = map[string]string{QueueNameLabel: NoQueue}
	js = JobSet(tk, round, Options{DefaultQueueName: defaultQueue})
	if _, ok := js.Labels[QueueNameLabel]; ok {
		t.Fatal("queue-name=none must not carry a Kueue queue label")
	}
	if js.Spec.Suspend != nil {
		t.Fatal("queue-name=none must not suspend the JobSet")
	}
}

func TestMultiNodeEightGPUEnablesRDMA(t *testing.T) {
	pod := WorkerPodSpec(task(2, 8), Round{RunID: 1, Round: 1}, Options{})
	if !pod.HostNetwork {
		t.Fatal("two workers with 8 GPUs must use host networking for RDMA")
	}
	if pod.DNSPolicy != corev1.DNSClusterFirstWithHostNet {
		t.Fatalf("dnsPolicy = %q", pod.DNSPolicy)
	}
	c := pod.Containers[0]
	if _, ok := c.Resources.Limits[RDMAKey]; !ok {
		t.Fatal("rdma/hca must be requested")
	}
	if gpu := c.Resources.Limits[GPUKey]; gpu.Value() != 8 {
		t.Fatalf("gpu limit = %v", gpu.Value())
	}
}

func TestSingleNodeSkipsRDMA(t *testing.T) {
	pod := WorkerPodSpec(task(1, 8), Round{RunID: 1, Round: 1}, Options{})
	if pod.HostNetwork {
		t.Fatal("single-node tasks should not use host networking")
	}
	if _, ok := pod.Containers[0].Resources.Limits[RDMAKey]; ok {
		t.Fatal("single-node tasks should not request rdma/hca")
	}
}

func TestSharedMemoryIsHalfOfMemory(t *testing.T) {
	pod := WorkerPodSpec(task(1, 1), Round{RunID: 1, Round: 1}, Options{SharedMemoryRatio: 0.5})
	var vol *corev1.Volume
	for i := range pod.Volumes {
		if pod.Volumes[i].Name == SharedMemoryVolumeName {
			vol = &pod.Volumes[i]
		}
	}
	if vol == nil || vol.EmptyDir == nil {
		t.Fatal("dshm volume missing")
	}
	if vol.EmptyDir.Medium != corev1.StorageMediumMemory {
		t.Fatalf("dshm medium = %q", vol.EmptyDir.Medium)
	}
	// Worker memory is 64Gi, so /dev/shm must be 32Gi (default /dev/shm ratio).
	want := int64(64 * 1024 * 1024 * 1024 / 2)
	if got := (*vol.EmptyDir.SizeLimit).Value(); got != want {
		t.Fatalf("dshm size = %d, want %d", got, want)
	}
}

func TestPlatformEnvAndReservedNames(t *testing.T) {
	tk := task(3, 1)
	tk.Spec.Env = []corev1.EnvVar{
		{Name: "RUN_ID", Value: "hijack"},
		{Name: "PET_NNODES", Value: "1"},
		{Name: "JOBSET_DNS_SUBDOMAIN", Value: "evil"},
		{Name: "MY_VAR", Value: "ok"},
	}
	pod := WorkerPodSpec(tk, Round{RunID: 4, Round: 2, RestartCount: 3}, Options{})
	env := map[string]corev1.EnvVar{}
	for _, e := range pod.Containers[0].Env {
		env[e.Name] = e
	}
	if env["RUN_ID"].Value != "4" {
		t.Fatalf("RUN_ID = %q, platform value must win", env["RUN_ID"].Value)
	}
	if env["RESTART_COUNT"].Value != "3" {
		t.Fatalf("RESTART_COUNT = %q", env["RESTART_COUNT"].Value)
	}
	if env["NNODES"].Value != "3" || env["PET_NNODES"].Value != "3" {
		t.Fatalf("NNODES=%q PET_NNODES=%q, want 3", env["NNODES"].Value, env["PET_NNODES"].Value)
	}
	if env["MASTER_ADDR"].Value != "nccl-r4-2-node-0-0.nccl-r4-2" || env["PET_MASTER_ADDR"].Value != "nccl-r4-2-node-0-0.nccl-r4-2" {
		t.Fatalf("MASTER_ADDR=%q PET_MASTER_ADDR=%q", env["MASTER_ADDR"].Value, env["PET_MASTER_ADDR"].Value)
	}
	if env["MASTER_PORT"].Value != "29500" || env["PET_MASTER_PORT"].Value != "29500" {
		t.Fatalf("MASTER_PORT=%q PET_MASTER_PORT=%q", env["MASTER_PORT"].Value, env["PET_MASTER_PORT"].Value)
	}
	if env["PET_NPROC_PER_NODE"].Value != "1" {
		t.Fatalf("PET_NPROC_PER_NODE = %q, want 1", env["PET_NPROC_PER_NODE"].Value)
	}
	if env["JOBSET_DNS_SUBDOMAIN"].Value != "nccl-r4-2" {
		t.Fatalf("JOBSET_DNS_SUBDOMAIN = %q, want nccl-r4-2", env["JOBSET_DNS_SUBDOMAIN"].Value)
	}
	if env["MY_VAR"].Value != "ok" {
		t.Fatal("user variables must be kept")
	}
	if env["TORCH_NCCL_ASYNC_ERROR_HANDLING"].Value != "1" {
		t.Fatalf("TORCH_NCCL_ASYNC_ERROR_HANDLING = %q, want default 1", env["TORCH_NCCL_ASYNC_ERROR_HANDLING"].Value)
	}
	if env["NODE_RANK"].ValueFrom == nil ||
		!strings.Contains(env["NODE_RANK"].ValueFrom.FieldRef.FieldPath, "job-completion-index") {
		t.Fatal("NODE_RANK must come from the Job completion index annotation")
	}
	if env["PET_NODE_RANK"].ValueFrom == nil ||
		!strings.Contains(env["PET_NODE_RANK"].ValueFrom.FieldRef.FieldPath, "job-completion-index") {
		t.Fatal("PET_NODE_RANK must come from the Job completion index annotation")
	}

	// User may explicitly override TORCH_NCCL_ASYNC_ERROR_HANDLING.
	tk.Spec.Env = append(tk.Spec.Env, corev1.EnvVar{Name: "TORCH_NCCL_ASYNC_ERROR_HANDLING", Value: "0"})
	podOverride := WorkerPodSpec(tk, Round{RunID: 4, Round: 2}, Options{})
	for _, e := range podOverride.Containers[0].Env {
		if e.Name == "TORCH_NCCL_ASYNC_ERROR_HANDLING" && e.Value != "0" {
			t.Fatalf("expected user override TORCH_NCCL_ASYNC_ERROR_HANDLING=0, got %q", e.Value)
		}
	}
}

func TestWorkerAntiAffinityAndExclusion(t *testing.T) {
	tk := task(2, 8)
	pod := WorkerPodSpec(tk, Round{RunID: 1, Round: 2, ExcludedNodes: []string{"gn-a", "gn-b"}}, Options{})
	if pod.Affinity == nil || pod.Affinity.PodAntiAffinity == nil {
		t.Fatal("multi-worker tasks need hard hostname anti-affinity")
	}
	term := pod.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0]
	if term.TopologyKey != HostnameLabel {
		t.Fatalf("topology key = %q", term.TopologyKey)
	}
	if term.LabelSelector.MatchLabels[InstanceLabel] != "nccl" {
		t.Fatal("anti-affinity must be scoped to the task")
	}
	terms := pod.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions
	var excluded []string
	for _, e := range terms {
		if e.Key == HostnameLabel {
			excluded = e.Values
		}
	}
	if len(excluded) != 2 {
		t.Fatalf("excluded nodes = %v", excluded)
	}
}

func TestStorageMounts(t *testing.T) {
	tk := task(1, 1)
	tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
		{Name: testDataClaim, MountPath: "/data", PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testDataClaim}},
		{Name: "pub", MountPath: "/public", ReadOnly: true, PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pub"}},
	}
	pod := WorkerPodSpec(tk, Round{RunID: 1, Round: 1}, Options{})
	byPath := map[string]corev1.VolumeMount{}
	vols := map[string]corev1.Volume{}
	for _, m := range pod.Containers[0].VolumeMounts {
		byPath[m.MountPath] = m
	}
	for _, v := range pod.Volumes {
		vols[v.Name] = v
	}
	shared, ok := byPath["/data"]
	if !ok {
		t.Fatal("/data is not mounted")
	}
	if vols[shared.Name].PersistentVolumeClaim.ClaimName != testDataClaim {
		t.Fatal("wrong claim for /data")
	}
	pub, ok := byPath["/public"]
	if !ok {
		t.Fatal("/public is not mounted")
	}
	if !pub.ReadOnly || !vols[pub.Name].PersistentVolumeClaim.ReadOnly {
		t.Fatal("public data must be read-only")
	}
	if _, ok := byPath["/dev/shm"]; !ok {
		t.Fatal("/dev/shm is not mounted")
	}
}

// The worker entry point must be /bin/sh: images such as busybox ship no bash,
// and a missing interpreter fails the container at start, not at admission.
func TestCommandEntryPointIsPOSIXShell(t *testing.T) {
	tk := task(1, 1)
	tk.Spec.Command = []string{"echo a", "echo b"}
	pod := WorkerPodSpec(tk, Round{RunID: 1, Round: 1}, Options{})
	c := pod.Containers[0]
	if len(c.Command) != 4 || c.Command[0] != "/bin/sh" || c.Command[1] != "-c" {
		t.Fatalf("command = %v", c.Command)
	}
	// The script rides in as $0 so the wrapper is fixed text.
	if c.Command[3] != "echo a\necho b" {
		t.Fatalf("script = %q", c.Command[3])
	}
	if !strings.Contains(c.Command[2], `exec bash -lc "$0"`) {
		t.Fatalf("bash is not preferred when present: %q", c.Command[2])
	}
	if !strings.Contains(c.Command[2], `exec sh -c "$0"`) {
		t.Fatalf("sh fallback missing: %q", c.Command[2])
	}
}

func TestJobSetNeverRestartsOnItsOwn(t *testing.T) {
	js := JobSet(task(2, 8), Round{RunID: 3, Round: 1}, Options{})
	if js.Spec.FailurePolicy.MaxRestarts != 0 {
		t.Fatal("JobSet must not restart: the operator owns restart accounting")
	}
	if js.Spec.SuccessPolicy.Operator != "All" {
		t.Fatal("all trainer nodes must succeed for the round to succeed")
	}
	rj := js.Spec.ReplicatedJobs[0]
	if rj.Template.Spec.Parallelism == nil || *rj.Template.Spec.Parallelism != 2 ||
		rj.Template.Spec.Completions == nil || *rj.Template.Spec.Completions != 2 {
		t.Fatalf("parallelism/completions = %v/%v, want 2/2", rj.Template.Spec.Parallelism, rj.Template.Spec.Completions)
	}
	pod := rj.Template.Spec.Template
	if pod.Labels[RoleLabel] != DefaultRoleName {
		t.Fatalf("role label = %q, want %q", pod.Labels[RoleLabel], DefaultRoleName)
	}
	if pod.Spec.Containers[0].Name != NodeContainerName {
		t.Fatal("container must be named node")
	}
	if *rj.Template.Spec.BackoffLimit != 0 {
		t.Fatal("backoffLimit must be 0 so a failed pod ends the round")
	}
	// MASTER_ADDR is a DNS name; without the JobSet network there is no
	// headless Service and the name cannot resolve.
	net := js.Spec.Network
	if net == nil || net.EnableDNSHostnames == nil || !*net.EnableDNSHostnames || net.PublishNotReadyAddresses == nil || !*net.PublishNotReadyAddresses {
		t.Fatalf("JobSet network must enable DNS hostnames and publishNotReadyAddresses, got %+v", net)
	}
	_ = time.Second
}

func TestMultiNodeZeroGPUSkipsRDMA(t *testing.T) {
	pod := WorkerPodSpec(task(2, 0), Round{RunID: 1, Round: 1}, Options{})
	if pod.HostNetwork {
		t.Fatal("2-worker CPU-only task must not enable hostNetwork / RDMA")
	}
	if _, ok := pod.Containers[0].Resources.Limits[RDMAKey]; ok {
		t.Fatal("2-worker CPU-only task must not request rdma/hca")
	}
}

func TestRDMAOverrideAndPodOptions(t *testing.T) {
	tk := task(1, 0)
	tk.Spec.RDMA = new(true)
	port := int32(29600)
	tk.Spec.MasterPort = &port
	grace := int64(120)
	tk.Spec.TerminationGracePeriodSeconds = &grace
	tk.Spec.WorkingDir = "/workspace"
	tk.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "regcred"}}
	tk.Spec.EnvFrom = []corev1.EnvFromSource{{
		ConfigMapRef: &corev1.ConfigMapEnvSource{Name: "train-env"},
	}}

	pod := WorkerPodSpec(tk, Round{RunID: 1, Round: 1}, Options{
		RDMAResourceName: "nvidia.com/roce_gdr",
		RDMAPerWorker:    2,
	})
	if !pod.HostNetwork {
		t.Fatal("explicit spec.rdma=true must enable hostNetwork")
	}
	qty := pod.Containers[0].Resources.Limits["nvidia.com/roce_gdr"]
	if qty.Value() != 2 {
		t.Fatalf("custom RDMA quantity = %d, want 2", qty.Value())
	}
	if pod.TerminationGracePeriodSeconds == nil || *pod.TerminationGracePeriodSeconds != 120 {
		t.Fatalf("terminationGracePeriodSeconds = %v, want 120", pod.TerminationGracePeriodSeconds)
	}
	if pod.Containers[0].WorkingDir != "/workspace" {
		t.Fatalf("workingDir = %q", pod.Containers[0].WorkingDir)
	}
	if len(pod.ImagePullSecrets) != 1 || pod.ImagePullSecrets[0].Name != "regcred" {
		t.Fatalf("imagePullSecrets = %+v", pod.ImagePullSecrets)
	}
	if len(pod.Containers[0].EnvFrom) != 1 || pod.Containers[0].EnvFrom[0].ConfigMapRef.Name != "train-env" {
		t.Fatalf("envFrom = %+v", pod.Containers[0].EnvFrom)
	}
	var masterPort string
	for _, e := range pod.Containers[0].Env {
		if e.Name == "MASTER_PORT" {
			masterPort = e.Value
		}
	}
	if masterPort != "29600" {
		t.Fatalf("MASTER_PORT = %q, want 29600", masterPort)
	}

	// Explicit false disables RDMA even for 2x8 GPU.
	gpuTk := task(2, 8)
	gpuTk.Spec.RDMA = new(false)
	gpuPod := WorkerPodSpec(gpuTk, Round{RunID: 1, Round: 1}, Options{})
	if gpuPod.HostNetwork {
		t.Fatal("explicit spec.rdma=false must disable hostNetwork")
	}
	if _, ok := gpuPod.Containers[0].Resources.Limits[RDMAKey]; ok {
		t.Fatal("explicit spec.rdma=false must omit RDMA resource")
	}
}

func TestLongNamesIncludeHashToAvoidCollisions(t *testing.T) {
	prefix := strings.Repeat("a", 55)
	a := Names(prefix+"-alpha", Round{RunID: 1, Round: 1})
	b := Names(prefix+"-bravo", Round{RunID: 1, Round: 1})
	if len(a) > 63 || len(b) > 63 {
		t.Fatalf("truncated names exceeded 63 chars: %d, %d", len(a), len(b))
	}
	if a == b {
		t.Fatalf("long names collided: %q", a)
	}
}

func TestAffinityRoundScopedAndOptionalGPUType(t *testing.T) {
	tk := task(2, 8)
	tk.Spec.GPUType = ""
	pod := WorkerPodSpec(tk, Round{RunID: 3, Round: 4}, Options{GPULabel: GPULabel})
	if pod.Affinity == nil || pod.Affinity.PodAntiAffinity == nil {
		t.Fatal("expected PodAntiAffinity")
	}
	sel := pod.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].LabelSelector.MatchLabels
	if sel[InstanceLabel] != "nccl" || sel[RunIDLabel] != "3" || sel[RoundLabel] != "4" {
		t.Fatalf("anti-affinity labels not round-scoped: %+v", sel)
	}
	if pod.Affinity.NodeAffinity != nil {
		t.Fatalf("unexpected NodeAffinity when GPUType and ExcludedNodes are empty: %+v", pod.Affinity.NodeAffinity)
	}
}

func TestWorkspaceLabelsAndInstanceTypePropagation(t *testing.T) {
	const (
		wsName   = "ws-ai"
		prioName = "high-prio"
		instType = "gpu.h100.4x"
	)
	tk := task(2, 4)
	tk.Labels = map[string]string{
		testWorkspaceNameLabel:  wsName,
		QueueNameLabel:          "gpu-queue",
		"unrelated.example/key": "skip",
	}
	tk.Annotations = map[string]string{
		testPriorityClassAnnotation: prioName,
		"unrelated.example/ann":     "skip",
	}
	tk.Spec.InstanceTypeRef = instType

	round := Round{RunID: 1, Round: 1}
	opts := Options{PassthroughLabelPrefixes: []string{"workspace.scclabs.dev/"}}
	js := JobSet(tk, round, opts)
	podMeta := js.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	if js.Labels[testWorkspaceNameLabel] != wsName || js.Labels[LabelInstanceType] != instType || js.Labels[QueueNameLabel] != "gpu-queue" {
		t.Fatalf("JobSet labels missing passthrough/instanceType/queue: %+v", js.Labels)
	}
	if _, ok := js.Labels["unrelated.example/key"]; ok {
		t.Fatalf("unexpected unrelated label propagated: %+v", js.Labels)
	}
	if js.Annotations[testPriorityClassAnnotation] != prioName {
		t.Fatalf("JobSet annotations = %+v", js.Annotations)
	}
	if podMeta.Labels[LabelInstanceType] != instType || podMeta.Labels[testWorkspaceNameLabel] != wsName {
		t.Fatalf("pod template labels = %+v", podMeta.Labels)
	}
	if podMeta.Annotations[testPriorityClassAnnotation] != prioName {
		t.Fatalf("pod annotations = %+v", podMeta.Annotations)
	}
	if _, ok := podMeta.Annotations["unrelated.example/ann"]; ok {
		t.Fatalf("unexpected unrelated annotation: %+v", podMeta.Annotations)
	}
}

func TestQueueNameLabelTakesPrecedence(t *testing.T) {
	const (
		queueOndemand = "ondemand"
		queueDefault  = "default-q"
	)
	tk := task(1, 1)
	tk.Labels = map[string]string{QueueNameLabel: queueOndemand}
	if got := QueueName(tk, Options{DefaultQueueName: queueDefault}); got != queueOndemand {
		t.Fatalf("QueueName with label = %q, want %s", got, queueOndemand)
	}
	js := JobSet(tk, Round{RunID: 1, Round: 1}, Options{})
	if js.Labels[QueueNameLabel] != queueOndemand || js.Spec.Suspend == nil || !*js.Spec.Suspend {
		t.Fatalf("JobSet = labels:%v suspend:%v, want queued on %s", js.Labels, js.Spec.Suspend, queueOndemand)
	}

	// Explicit kueue.x-k8s.io/queue-name=none opts out and does not leak onto JobSet/pods.
	tk.Labels = map[string]string{QueueNameLabel: NoQueue}
	if got := QueueName(tk, Options{DefaultQueueName: queueDefault}); got != "" {
		t.Fatalf("QueueName with none = %q, want empty", got)
	}
	jsOptOut := JobSet(tk, Round{RunID: 1, Round: 1}, Options{DefaultQueueName: queueDefault})
	if _, ok := jsOptOut.Labels[QueueNameLabel]; ok {
		t.Fatalf("queue-name=none leaked onto JobSet labels: %+v", jsOptOut.Labels)
	}
}

func TestWorkerContainerUsesFallbackToLogsOnError(t *testing.T) {
	pod := WorkerPodSpec(task(1, 1), Round{RunID: 1, Round: 1}, Options{})
	if len(pod.Containers) != 1 {
		t.Fatalf("containers = %d, want 1", len(pod.Containers))
	}
	if got := pod.Containers[0].TerminationMessagePolicy; got != corev1.TerminationMessageFallbackToLogsOnError {
		t.Fatalf("TerminationMessagePolicy = %q, want %q", got, corev1.TerminationMessageFallbackToLogsOnError)
	}
}
