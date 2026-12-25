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
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
)

// WorkerPodSpec extracts the first role's rendered PodSpec for unit tests.
func WorkerPodSpec(task *trainingv1alpha1.TrainTask, r Round, opts Options) corev1.PodSpec {
	js := JobSet(task, r, opts)
	if len(js.Spec.ReplicatedJobs) == 0 {
		return corev1.PodSpec{}
	}
	return js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
}

const (
	testQueueGPU                   = "gpu-q"
	testDataClaim                  = "data"
	testPriorityClassAnnotation    = "kueue.x-k8s.io/workload-priority-class"
	testExternalTenantLabel        = "tenant.example.com/team"
	testTrainScript                = "train.py"
	testMPIImage                   = "example/mpi:v1"
	testRoleWorker                 = "worker"
	testRoleActor                  = "actor"
	testRoleHead                   = "head"
	testRoleSandbox                = "sandbox"
	testRoleLauncher               = "launcher"
	testLongPoolRole               = "compute-worker-pool-01"
	testTeamA                      = "team-a"
	testHighPrio                   = "high-prio"
	testAMDGPU                     = "amd.com/gpu"
	testTrainImage                 = "example/train:v1"
	testTorchNCCLEnv               = "TORCH_NCCL_ASYNC_ERROR_HANDLING"
	testShellPathEnv               = "PATH=/usr/bin:/bin"
	testBusyboxImage               = "busybox:1.36"
	testServeArg                   = "--serve"
	testSleepInfinity              = "sleep infinity"
	testRoleArgvWorker             = "argv-worker"
	testWorkspacePrefix            = "workspace.scclabs.dev/"
	testWorkspaceInstanceTypeLabel = "workspace.scclabs.dev/instance-type"
	testWorkspaceRDMALabel         = "workspace.scclabs.dev/rdma"
	testH100SXM8                   = "h100-sxm-8"
	testAnnotationTrue             = "true"
)

func resList(pairs ...string) corev1.ResourceList {
	out := make(corev1.ResourceList, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		out[corev1.ResourceName(pairs[i])] = resource.MustParse(pairs[i+1])
	}
	return out
}

func baseTask(workers, gpus int32) *trainingv1alpha1.TrainTask {
	res := resList("cpu", "8", "memory", "32Gi")
	if gpus > 0 {
		res[GPUKey] = *resource.NewQuantity(int64(gpus), resource.DecimalSI)
	}
	return &trainingv1alpha1.TrainTask{
		Name:      "train-job",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "pytorch/pytorch:2.4",
			Command: []string{"python", testTrainScript},
			RunID:   1,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      testRoleWorker,
				Replicas:  workers,
				Resources: res,
			}},
		},
	}
}

func envMap(env []corev1.EnvVar) map[string]corev1.EnvVar {
	out := make(map[string]corev1.EnvVar, len(env))
	for _, e := range env {
		out[e.Name] = e
	}
	return out
}

func assertGuaranteedQoS(t *testing.T, name string, req corev1.ResourceRequirements) {
	t.Helper()
	if len(req.Requests) != len(req.Limits) {
		t.Fatalf("container %s not Guaranteed QoS: req=%v lim=%v", name, req.Requests, req.Limits)
	}
	for k, rq := range req.Requests {
		lq, ok := req.Limits[k]
		if !ok || rq.Cmp(lq) != 0 {
			t.Fatalf("container %s resource %s mismatch: req=%v lim=%v", name, k, rq, lq)
		}
	}
}

func TestNativeCommandArgsNonLoginScriptAndGuaranteedQoS(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name: "exec-modes", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:             "example/img:v1",
			SchedulerName:     "volcano",
			PriorityClassName: testHighPrio,
			SecurityContext: &trainingv1alpha1.PodSecurityContextSpec{
				RunAsUser:    new(int64(1000)),
				RunAsGroup:   new(int64(1000)),
				FSGroup:      new(int64(1000)),
				RunAsNonRoot: new(true),
			},
			Checkpoint: &trainingv1alpha1.CheckpointSpec{Dir: "s3://bucket/ckpt"},
			InitContainers: []trainingv1alpha1.InitContainerSpec{{
				Name:      "prep",
				Image:     testBusyboxImage,
				Command:   []string{"echo", "prep"},
				Resources: resList("cpu", "2", "memory", "4Gi"),
				Roles:     []string{testRoleActor},
			}},
			Sidecars: []trainingv1alpha1.SidecarSpec{{
				Name:       "tb",
				Image:      "busybox:1.36",
				Script:     "tensorboard --logdir /tmp",
				Resources:  resList("cpu", "1", "memory", "2Gi"),
				LeaderOnly: true,
				ReadyCheck: &trainingv1alpha1.ReadyCheckSpec{
					TCPSocket: &trainingv1alpha1.TCPSocketProbeSpec{Port: 6006},
				},
			}},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:           testRoleActor,
					Replicas:       2,
					Resources:      resList("cpu", "8", "memory", "32Gi", "nvidia.com/gpu", "4"),
					Command:        []string{"torchrun"},
					Args:           []string{"--nproc_per_node=4", testTrainScript},
					PreStopCommand: "kill -USR1 1",
				},
				{
					Name:      "runner",
					Replicas:  1,
					Resources: resList("cpu", "4", "memory", "16Gi"),
					Script:    "echo hello",
				},
				{
					Name:      "entrypoint-only",
					Replicas:  1,
					Resources: resList("cpu", "2", "memory", "8Gi"),
					Args:      []string{testServeArg},
				},
			},
		},
	}

	js := JobSet(tk, Round{RunID: 1, Round: 1}, Options{SharedMemoryRatio: 0.5})
	if len(js.Spec.ReplicatedJobs) != 3 {
		t.Fatalf("expected 3 replicatedJobs, got %d", len(js.Spec.ReplicatedJobs))
	}

	// Actor: native argv, zero shell wrapping, initContainer + leader sidecar with Guaranteed QoS.
	actorPod := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	actorMain := actorPod.Containers[0]
	if !slices.Equal(actorMain.Command, []string{"torchrun"}) || !slices.Equal(actorMain.Args, []string{"--nproc_per_node=4", testTrainScript}) {
		t.Fatalf("expected native argv passthrough, got cmd=%v args=%v", actorMain.Command, actorMain.Args)
	}
	if actorPod.SchedulerName != "volcano" || actorPod.PriorityClassName != testHighPrio {
		t.Fatalf("scheduler/priority mismatch: %q / %q", actorPod.SchedulerName, actorPod.PriorityClassName)
	}
	if actorPod.SecurityContext == nil || *actorPod.SecurityContext.RunAsUser != 1000 || *actorPod.SecurityContext.FSGroup != 1000 {
		t.Fatalf("securityContext not applied: %+v", actorPod.SecurityContext)
	}
	if *actorPod.TerminationGracePeriodSeconds != DefaultCheckpointGraceSeconds {
		t.Fatalf("grace=%d, want %d", *actorPod.TerminationGracePeriodSeconds, DefaultCheckpointGraceSeconds)
	}
	if actorMain.Lifecycle == nil || actorMain.Lifecycle.PreStop == nil {
		t.Fatal("expected preStop lifecycle hook on actor")
	}
	assertGuaranteedQoS(t, "actor-main", actorMain.Resources)
	if len(actorPod.InitContainers) != 2 {
		t.Fatalf("expected prep init + tb sidecar on actor, got %d", len(actorPod.InitContainers))
	}
	for _, ic := range actorPod.InitContainers {
		assertGuaranteedQoS(t, ic.Name, ic.Resources)
		if ic.Name == "tb" && (ic.StartupProbe == nil || ic.StartupProbe.TCPSocket == nil || ic.StartupProbe.TCPSocket.Port.IntVal != 6006) {
			t.Fatalf("expected sidecar startupProbe on 6006, got %+v", ic.StartupProbe)
		}
	}

	// Runner: non-login bash -c (never bash -lc), no prep initContainer, no leader sidecar.
	runnerPod := js.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec
	runnerMain := runnerPod.Containers[0]
	if len(runnerMain.Command) != 4 || strings.Contains(runnerMain.Command[2], "-lc") || !strings.Contains(runnerMain.Command[2], "bash -c") {
		t.Fatalf("expected non-login bash -c wrapper, got %v", runnerMain.Command)
	}
	if len(runnerPod.InitContainers) != 0 {
		t.Fatalf("expected 0 initContainers on runner, got %d", len(runnerPod.InitContainers))
	}

	// Entrypoint-only: nil Command, non-empty Args.
	epMain := js.Spec.ReplicatedJobs[2].Template.Spec.Template.Spec.Containers[0]
	if len(epMain.Command) != 0 || !slices.Equal(epMain.Args, []string{"--serve"}) {
		t.Fatalf("expected args-only passthrough, got cmd=%v args=%v", epMain.Command, epMain.Args)
	}
}

func TestNoImplicitRDMAExactTolerationsAndResourceEnv(t *testing.T) {
	opts := Options{
		GPUResourceNames: []string{string(GPUKey), testAMDGPU},
		TolerationByResource: map[string]string{
			string(GPUKey): string(GPUKey),
			testAMDGPU:     testAMDGPU,
		},
		DefaultEnvByResource: map[string]map[string]string{
			string(GPUKey): {testTorchNCCLEnv: "1"},
			testAMDGPU:     {"NCCL_ASYNC_ERROR_HANDLING": "1"},
		},
		DefaultWorkerCPU:    "",
		DefaultWorkerMemory: "",
		RDMAResourceName:    "",
	}

	// 1) Multi-node 8-GPU task without explicit RDMA does NOT silently inject rdma/hca or hostNetwork.
	tk8 := baseTask(2, 8)
	pod8 := WorkerPodSpec(tk8, Round{RunID: 1, Round: 1}, opts)
	if pod8.HostNetwork {
		t.Fatal("2x8 GPU job without explicit rdma must not enable hostNetwork silently")
	}
	for k := range pod8.Containers[0].Resources.Limits {
		if strings.HasPrefix(string(k), "rdma/") {
			t.Fatalf("unexpected implicit RDMA resource %q injected", k)
		}
	}
	if len(pod8.Tolerations) != 1 || pod8.Tolerations[0].Key != "nvidia.com/gpu" {
		t.Fatalf("expected exact nvidia.com/gpu toleration, got %+v", pod8.Tolerations)
	}
	if envMap(pod8.Containers[0].Env)[testTorchNCCLEnv].Value != "1" {
		t.Fatal("expected TORCH_NCCL_ASYNC_ERROR_HANDLING=1 for nvidia.com/gpu role")
	}

	// 2) Pure CPU role gets ZERO GPU tolerations and ZERO TORCH_NCCL_* env vars.
	tkCPU := baseTask(2, 0)
	podCPU := WorkerPodSpec(tkCPU, Round{RunID: 1, Round: 1}, opts)
	if len(podCPU.Tolerations) != 0 {
		t.Fatalf("pure-CPU role must not receive GPU tolerations, got %+v", podCPU.Tolerations)
	}
	if _, has := envMap(podCPU.Containers[0].Env)[testTorchNCCLEnv]; has {
		t.Fatal("pure-CPU role must not receive TORCH_NCCL_ASYNC_ERROR_HANDLING")
	}

	// 3) Empty resources with empty DefaultWorkerCPU/Memory (external webhook mode):
	//    empty ResourceRequirements, unbounded /dev/shm emptyDir, dynamic PET_NPROC_PER_NODE in script mode.
	tkWebhook := &trainingv1alpha1.TrainTask{
		Name: "wh-task", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  testTrainImage,
			Script: "python train.py",
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      testRoleWorker,
				Replicas:  2,
				PodLabels: map[string]string{testWorkspaceInstanceTypeLabel: "gpu-h800-8x"},
			}},
		},
	}
	podWH := WorkerPodSpec(tkWebhook, Round{RunID: 1, Round: 1}, opts)
	if len(podWH.Containers[0].Resources.Requests) != 0 || len(podWH.Containers[0].Resources.Limits) != 0 {
		t.Fatalf("expected empty resources for webhook expansion, got %+v", podWH.Containers[0].Resources)
	}
	if podWH.Volumes[0].EmptyDir == nil || podWH.Volumes[0].EmptyDir.Medium != corev1.StorageMediumMemory ||
		podWH.Volumes[0].EmptyDir.SizeLimit != nil {
		t.Fatalf("expected unbounded Memory /dev/shm when memory limit and fallback are empty, got %+v", podWH.Volumes[0].EmptyDir)
	}
	optsWithFallbackShm := opts
	optsWithFallbackShm.DefaultSharedMemorySize = "8Gi"
	podWHFallback := WorkerPodSpec(tkWebhook, Round{RunID: 1, Round: 1}, optsWithFallbackShm)
	if podWHFallback.Volumes[0].EmptyDir == nil || podWHFallback.Volumes[0].EmptyDir.SizeLimit == nil ||
		podWHFallback.Volumes[0].EmptyDir.SizeLimit.String() != "8Gi" {
		t.Fatalf("expected fallback 8Gi /dev/shm sizeLimit when DefaultSharedMemorySize=8Gi, got %+v", podWHFallback.Volumes[0].EmptyDir)
	}
	if _, hasStatic := envMap(podWH.Containers[0].Env)["PET_NPROC_PER_NODE"]; hasStatic {
		t.Fatal("webhook-expanded empty resources should not statically hardcode PET_NPROC_PER_NODE=1")
	}
	if _, hasStatic := envMap(podWH.Containers[0].Env)[testTorchNCCLEnv]; hasStatic {
		t.Fatal("webhook-expanded empty resources should not statically hardcode GPU defaultEnvByResource")
	}
	if !strings.Contains(podWH.Containers[0].Command[3], "PET_NPROC_PER_NODE") {
		t.Fatalf("expected dynamic PET_NPROC_PER_NODE probe preamble in script mode, got %v", podWH.Containers[0].Command)
	}
	if !strings.Contains(podWH.Containers[0].Command[3], "export "+testTorchNCCLEnv+"='1'") {
		t.Fatalf("expected dynamic defaultEnvByResource preamble in script mode, got %v", podWH.Containers[0].Command[3])
	}
}

func TestDynamicDefaultEnvByResourcePreambleExecution(t *testing.T) {
	opts := Options{
		DefaultEnvByResource: map[string]map[string]string{
			string(GPUKey): {
				testTorchNCCLEnv: "1",
				"CUSTOM_QUOTED":  "a'b c",
			},
			testAMDGPU: {
				"NCCL_ASYNC_ERROR_HANDLING": "1",
			},
			"huawei.com/Ascend910": {
				"HCCL_CONNECT_TIMEOUT": "1800",
			},
		},
		DefaultWorkerCPU:    "",
		DefaultWorkerMemory: "",
	}

	// 1) User override suppresses dynamic preamble emission for that key.
	tkOverride := &trainingv1alpha1.TrainTask{
		Name: "wh-env-override", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  testTrainImage,
			Script: "echo ok",
			Env:    []corev1.EnvVar{{Name: testTorchNCCLEnv, Value: "0"}},
			Roles:  []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 1}},
		},
	}
	podOverride := WorkerPodSpec(tkOverride, Round{RunID: 1, Round: 1}, opts)
	overrideScript := podOverride.Containers[0].Command[3]
	if strings.Contains(overrideScript, testTorchNCCLEnv) {
		t.Fatalf("user-overridden env must be omitted from dynamic preamble: %s", overrideScript)
	}
	if !strings.Contains(overrideScript, `export CUSTOM_QUOTED='a'\''b c'`) {
		t.Fatalf("expected POSIX single-quoted value in dynamic preamble: %s", overrideScript)
	}

	// 2) Native command/args role without script is not wrapped.
	tkArgv := &trainingv1alpha1.TrainTask{
		Name: "wh-argv", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testTrainImage,
			Command: []string{"/bin/echo", "hi"},
			Roles:   []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 1}},
		},
	}
	podArgv := WorkerPodSpec(tkArgv, Round{RunID: 1, Round: 1}, opts)
	if !slices.Equal(podArgv.Containers[0].Command, []string{"/bin/echo", "hi"}) {
		t.Fatalf("native argv command must not be wrapped: %v", podArgv.Containers[0].Command)
	}

	// 3) Execute generated preamble directly under /bin/sh to verify runtime semantics.
	tkProbe := &trainingv1alpha1.TrainTask{
		Name: "wh-probe", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  testTrainImage,
			Script: `printf 'torch=%s quoted=%s amd=%s ascend=%s' "${TORCH_NCCL_ASYNC_ERROR_HANDLING:-UNSET}" "${CUSTOM_QUOTED:-UNSET}" "${NCCL_ASYNC_ERROR_HANDLING:-UNSET}" "${HCCL_CONNECT_TIMEOUT:-UNSET}"`,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:            testRoleWorker,
				Replicas:        1,
				RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
			}},
		},
	}
	podProbe := WorkerPodSpec(tkProbe, Round{RunID: 1, Round: 1}, opts)
	scriptBody := podProbe.Containers[0].Command[3]

	cases := []struct {
		name string
		env  []string
		want string
	}{
		{
			name: "nvidia device visible",
			env:  []string{testShellPathEnv, "NVIDIA_VISIBLE_DEVICES=GPU-1234"},
			want: "torch=1 quoted=a'b c amd=UNSET ascend=UNSET",
		},
		{
			name: "cuda base image placeholder all on cpu pod",
			env:  []string{testShellPathEnv, "NVIDIA_VISIBLE_DEVICES=all"},
			want: "torch=UNSET quoted=UNSET amd=UNSET ascend=UNSET",
		},
		{
			name: "pre-set runtime envFrom value preserved",
			env:  []string{testShellPathEnv, "NVIDIA_VISIBLE_DEVICES=GPU-1234", testTorchNCCLEnv + "=0"},
			want: "torch=0 quoted=a'b c amd=UNSET ascend=UNSET",
		},
		{
			name: "amd rocr device visible",
			env:  []string{testShellPathEnv, "ROCR_VISIBLE_DEVICES=0,1"},
			want: "torch=UNSET quoted=UNSET amd=1 ascend=UNSET",
		},
		{
			name: "ascend device visible",
			env:  []string{testShellPathEnv, "ASCEND_RT_VISIBLE_DEVICES=0"},
			want: "torch=UNSET quoted=UNSET amd=UNSET ascend=1800",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command("/bin/sh", "-c", scriptBody)
			cmd.Env = tc.env
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("sh execution failed: %v\noutput: %s", err, out)
			}
			if string(out) != tc.want {
				t.Fatalf("got %q, want %q", string(out), tc.want)
			}
		})
	}
}

func TestSpreadPolicyStandaloneTopologyGroupAndTopoSort(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name: "rlhf", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:      "example/verl:v1",
			LeaderRole: testRoleHead,
			Topology:   &trainingv1alpha1.TopologySpec{Required: "cloud.provider.com/nvlink"},
			SuccessPolicy: &trainingv1alpha1.SuccessPolicySpec{
				Operator:    trainingv1alpha1.SuccessPolicyOperatorAny,
				TargetRoles: []string{testRoleHead},
			},
			PodLabels: map[string]string{"team.example.com/shared": "yes"},
			Roles: []trainingv1alpha1.RoleSpec{
				// Deliberately declared BEFORE its dependency "head" to verify Kahn topo sort!
				{
					Name:            testRoleActor,
					Replicas:        4,
					RendezvousScope: trainingv1alpha1.RendezvousScopeRole,
					Resources:       resList("cpu", "32", "memory", "256Gi", "nvidia.com/gpu", "8"),
					PodLabels:       map[string]string{"team.example.com/role": testRoleActor},
					DependsOn:       []trainingv1alpha1.RoleDependencySpec{{Role: testRoleHead, Status: trainingv1alpha1.RoleDependencyReady}},
					Command:         []string{testRoleActor},
				},
				{
					Name:            testRoleSandbox,
					Replicas:        4,
					Topology:        &trainingv1alpha1.TopologySpec{Unconstrained: true},
					SpreadPolicy:    trainingv1alpha1.SpreadPolicyNone,
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					RestartPolicy:   trainingv1alpha1.RoleRestartPolicyPod,
					MaxPodFailures:  new(int32(25)),
					DependsOn:       []trainingv1alpha1.RoleDependencySpec{{Role: testRoleHead, Status: trainingv1alpha1.RoleDependencyReady}},
					Command:         []string{testRoleSandbox},
				},
				{
					Name:            testRoleHead,
					Replicas:        1,
					Topology:        &trainingv1alpha1.TopologySpec{Unconstrained: true},
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					Command:         []string{testRoleHead},
				},
			},
		},
	}

	js := JobSet(tk, Round{RunID: 1, Round: 1}, Options{PassthroughLabelPrefixes: []string{"team.example.com/"}})
	// Topo sort puts "head" BEFORE "actor" and "sandbox".
	gotOrder := []string{
		js.Spec.ReplicatedJobs[0].Name,
		js.Spec.ReplicatedJobs[1].Name,
		js.Spec.ReplicatedJobs[2].Name,
	}
	if !slices.Equal(gotOrder, []string{testRoleHead, testRoleActor, testRoleSandbox}) {
		t.Fatalf("topoSort order = %v, want [head actor sandbox]", gotOrder)
	}
	if js.Spec.SuccessPolicy.Operator != jobsetv1alpha2.OperatorAny ||
		!slices.Equal(js.Spec.SuccessPolicy.TargetReplicatedJobs, []string{testRoleHead}) {
		t.Fatalf("unexpected successPolicy: %+v", js.Spec.SuccessPolicy)
	}

	// Head & sandbox are unconstrained -> no TopologyGroupLabel, no PodAffinity, no MASTER_ADDR.
	headRJ := js.Spec.ReplicatedJobs[0]
	actorRJ := js.Spec.ReplicatedJobs[1]
	sandboxRJ := js.Spec.ReplicatedJobs[2]

	if _, has := headRJ.Template.Spec.Template.Labels[TopologyGroupLabel]; has {
		t.Fatal("unconstrained head must not get TopologyGroupLabel")
	}
	if _, has := envMap(headRJ.Template.Spec.Template.Spec.Containers[0].Env)["MASTER_ADDR"]; has {
		t.Fatal("rendezvousScope=None head must not get MASTER_ADDR")
	}
	// Actor gets TopologyGroupLabel and standalone PodAffinity targeting ONLY same topology-group,
	// default Preferred anti-affinity, and MASTER_ADDR pointing to actor-0 while LEADER_ADDR points to head-0.
	actorLabels := actorRJ.Template.Spec.Template.Labels
	if actorLabels["team.example.com/shared"] != "yes" || actorLabels["team.example.com/role"] != testRoleActor {
		t.Fatalf("podLabels merge failed: %+v", actorLabels)
	}
	topoGroup := actorLabels[TopologyGroupLabel]
	if topoGroup == "" {
		t.Fatal("constrained actor missing TopologyGroupLabel in standalone mode")
	}
	actorAff := actorRJ.Template.Spec.Template.Spec.Affinity
	if actorAff == nil || actorAff.PodAffinity == nil ||
		actorAff.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].LabelSelector.MatchLabels[TopologyGroupLabel] != topoGroup {
		t.Fatalf("actor standalone PodAffinity must scope to TopologyGroupLabel: %+v", actorAff)
	}
	if actorAff.PodAntiAffinity == nil || len(actorAff.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution) != 1 {
		t.Fatalf("expected default Preferred anti-affinity for actor, got %+v", actorAff.PodAntiAffinity)
	}
	actorEnv := envMap(actorRJ.Template.Spec.Template.Spec.Containers[0].Env)
	if !strings.Contains(actorEnv["MASTER_ADDR"].Value, "-actor-0-0.") ||
		!strings.Contains(actorEnv["LEADER_ADDR"].Value, "-head-0-0.") {
		t.Fatalf("rendezvousScope=Role env mismatch: MASTER_ADDR=%s LEADER_ADDR=%s",
			actorEnv["MASTER_ADDR"].Value, actorEnv["LEADER_ADDR"].Value)
	}

	// Sandbox: BackoffLimit=25, spreadPolicy=None -> nil PodAntiAffinity.
	if *sandboxRJ.Template.Spec.BackoffLimit != 25 {
		t.Fatalf("sandbox BackoffLimit=%d, want 25", *sandboxRJ.Template.Spec.BackoffLimit)
	}
	if sandboxRJ.Template.Spec.Template.Spec.Affinity != nil {
		t.Fatalf("sandbox with spreadPolicy=None and unconstrained topology should have nil affinity, got %+v",
			sandboxRJ.Template.Spec.Template.Spec.Affinity)
	}

	// Queued mode renders Kueue TAS unconstrained annotation on head/sandbox and required on actor.
	tkQueued := tk.DeepCopy()
	tkQueued.Labels = map[string]string{QueueNameLabel: testQueueGPU}
	jsQ := JobSet(tkQueued, Round{RunID: 1, Round: 1}, Options{})
	if jsQ.Spec.ReplicatedJobs[0].Template.Spec.Template.Annotations[KueueUnconstrainedTopologyAnnotation] != testAnnotationTrue {
		t.Fatal("queued unconstrained role must get Kueue unconstrained topology annotation")
	}
	if jsQ.Spec.ReplicatedJobs[1].Template.Spec.Template.Annotations[KueueRequiredTopologyAnnotation] != "cloud.provider.com/nvlink" {
		t.Fatal("queued constrained role must get Kueue required topology annotation")
	}
}

func TestBootstrapHostfileSSHReadyCheckAndDNS1035Budget(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "very-long-distributed-mpi-training-task-name-exceeding-limit",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: testMPIImage,
			Hostfile: &trainingv1alpha1.HostfileSpec{
				Format: trainingv1alpha1.HostfileFormatBoth,
				Roles:  []string{testLongPoolRole},
			},
			SSH: &trainingv1alpha1.SSHSpec{
				SecretName:  "mpi-ssh-key",
				Port:        2222,
				ServerRoles: []string{testLongPoolRole},
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:     testLongPoolRole, // 22 chars
					Replicas: 256,              // maxPodIndex=255 (3 chars) -> overhead=35 -> budget<=28
					Slots:    new(int32(8)),
					Command:  []string{"sleep", "infinity"},
					ReadyCheck: &trainingv1alpha1.ReadyCheckSpec{
						HTTPGet: &trainingv1alpha1.HTTPGetProbeSpec{Path: "/healthz", Port: 8080},
					},
				},
				{
					Name:            testRoleLauncher,
					Replicas:        1,
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					Command:         []string{"mpirun", "app"},
				},
			},
		},
	}

	js := JobSet(tk, Round{RunID: 1, Round: 1}, Options{})
	// Verify DNS-1035 longest pod name <= 63 chars.
	longestPod := fmt.Sprintf("%s-%s-0-255-abcde", js.Name, testLongPoolRole)
	if len(longestPod) > naming.MaxDNSLabelLen {
		t.Fatalf("longest pod name %q exceeds 63 chars (len=%d)", longestPod, len(longestPod))
	}

	workerPod := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	launcherPod := js.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec

	// Worker main container remains pure argv with HTTP startupProbe.
	if !slices.Equal(workerPod.Containers[0].Command, []string{"sleep", "infinity"}) {
		t.Fatalf("worker main command polluted: %v", workerPod.Containers[0].Command)
	}
	if workerPod.Containers[0].StartupProbe == nil || workerPod.Containers[0].StartupProbe.HTTPGet == nil {
		t.Fatal("expected HTTP startupProbe on worker")
	}
	// Worker gets training-bootstrap initContainer AND training-sshd native sidecar.
	var foundBoot, foundSSHD bool
	for _, ic := range workerPod.InitContainers {
		assertGuaranteedQoS(t, ic.Name, ic.Resources)
		switch ic.Name {
		case naming.ReservedContainerBootstrap:
			foundBoot = true
			if !strings.Contains(ic.Command[2], "StrictModes no") || !strings.Contains(ic.Command[2], "slots=8") {
				t.Fatalf("bootstrap script missing StrictModes no or slots=8: %s", ic.Command[2])
			}
		case naming.ReservedContainerSSHD:
			foundSSHD = true
			if ic.RestartPolicy == nil || *ic.RestartPolicy != corev1.ContainerRestartPolicyAlways {
				t.Fatal("training-sshd must be a native sidecar (RestartPolicy=Always)")
			}
			if ic.StartupProbe == nil || ic.StartupProbe.TCPSocket == nil || ic.StartupProbe.TCPSocket.Port.IntVal != 2222 {
				t.Fatalf("training-sshd missing TCP 2222 startupProbe: %+v", ic.StartupProbe)
			}
		}
	}
	if !foundBoot || !foundSSHD {
		t.Fatalf("expected bootstrap (%v) and sshd (%v) on worker", foundBoot, foundSSHD)
	}

	// Launcher gets training-bootstrap (hostfile + ssh client config) but NOT training-sshd.
	if len(launcherPod.InitContainers) != 1 || launcherPod.InitContainers[0].Name != naming.ReservedContainerBootstrap {
		t.Fatalf("expected only training-bootstrap on launcher, got %+v", launcherPod.InitContainers)
	}
	lEnv := envMap(launcherPod.Containers[0].Env)
	if lEnv["TRAINING_HOSTFILE"].Value != runtimeHostfilePath ||
		lEnv["TRAINING_SSH_CONFIG"].Value != runtimeSSHConfigPath ||
		lEnv["OMPI_MCA_orte_keep_fqdn_hostnames"].Value != "1" {
		t.Fatalf("launcher missing discovery env vars: %+v", lEnv)
	}
}

func TestSSHServerInContainerAndSecurityContext(t *testing.T) {
	baseMPI := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: testMPIImage,
			SSH: &trainingv1alpha1.SSHSpec{
				SecretName:  "mpi-ssh-key",
				Port:        2222,
				ServerRoles: []string{testRoleWorker},
				ClientRoles: []string{testRoleLauncher},
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:     testRoleWorker,
					Replicas: 2,
					Script:   testSleepInfinity,
				},
				{
					Name:            testRoleLauncher,
					Replicas:        1,
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					Script:          "mpirun app",
				},
			},
		},
	}

	// 1. Root script-based SSH server role keeps the hardened main container and runs sshd
	//    in a dedicated native sidecar carrying the minimal OpenSSH privsep capabilities.
	baseMPI.Name = "mpi-job"
	baseMPI.Namespace = "ml"
	jsScript := JobSet(baseMPI, Round{RunID: 1, Round: 1}, Options{})
	wPodScript := jsScript.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	var rootSSHD *corev1.Container
	for i := range wPodScript.InitContainers {
		if wPodScript.InitContainers[i].Name == naming.ReservedContainerSSHD {
			rootSSHD = &wPodScript.InitContainers[i]
		}
	}
	if rootSSHD == nil {
		t.Fatal("root script-based SSH server role should run sshd in a dedicated native sidecar")
	}
	if rootSSHD.SecurityContext == nil || rootSSHD.SecurityContext.Capabilities == nil ||
		!slices.Contains(rootSSHD.SecurityContext.Capabilities.Drop, corev1.Capability("ALL")) ||
		len(rootSSHD.SecurityContext.Capabilities.Add) != 4 {
		t.Fatalf("root training-sshd sidecar must drop ALL and keep only 4 minimal privsep caps, got %+v", rootSSHD.SecurityContext)
	}
	mainC := wPodScript.Containers[0]
	if mainC.SecurityContext == nil || mainC.SecurityContext.Capabilities == nil ||
		len(mainC.SecurityContext.Capabilities.Add) != 0 ||
		!slices.Contains(mainC.SecurityContext.Capabilities.Drop, corev1.Capability("ALL")) {
		t.Fatalf("root SSH server main container must stay hardened with drop ALL and no added caps, got %+v", mainC.SecurityContext)
	}

	// 2. Non-root PodSecurityContext runs legacy sshd in-container with zero added capabilities
	//    (PSA restricted).
	tkNonRoot := baseMPI.DeepCopy()
	tkNonRoot.Spec.SecurityContext = &trainingv1alpha1.PodSecurityContextSpec{RunAsNonRoot: new(true), RunAsUser: new(int64(1000))}
	nrPod := JobSet(tkNonRoot, Round{RunID: 1, Round: 1}, Options{}).
		Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if slices.ContainsFunc(nrPod.InitContainers, func(c corev1.Container) bool { return c.Name == naming.ReservedContainerSSHD }) {
		t.Fatal("non-root script-based SSH server role should run sshd in-container, not as a separate sidecar")
	}
	nrMain := nrPod.Containers[0]
	if len(nrMain.Command) < 4 || !strings.Contains(nrMain.Command[3], "/usr/sbin/sshd -e -f ") {
		t.Fatalf("expected in-container sshd preamble in non-root worker script, got %v", nrMain.Command)
	}
	nrSecCtx := nrMain.SecurityContext
	if nrSecCtx == nil || nrSecCtx.Capabilities == nil || !slices.Contains(nrSecCtx.Capabilities.Drop, corev1.Capability("ALL")) ||
		len(nrSecCtx.Capabilities.Add) != 0 {
		t.Fatalf("non-root SSH server must drop ALL capabilities with no adds for PSA restricted, got %+v", nrSecCtx)
	}

	// 3. Explicit ssh.image (or pure argv command) keeps training-sshd native sidecar with GPU isolation.
	tkSidecar := baseMPI.DeepCopy()
	tkSidecar.Spec.SSH.Image = "example/sshd:v1"
	sidecarPod := JobSet(tkSidecar, Round{RunID: 1, Round: 1}, Options{}).
		Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	var sshdC *corev1.Container
	for i := range sidecarPod.InitContainers {
		if sidecarPod.InitContainers[i].Name == naming.ReservedContainerSSHD {
			sshdC = &sidecarPod.InitContainers[i]
		}
	}
	if sshdC == nil {
		t.Fatal("expected training-sshd native sidecar when spec.ssh.image is set")
	}
	if sshdC.SecurityContext == nil || sshdC.SecurityContext.Capabilities == nil ||
		!slices.Contains(sshdC.SecurityContext.Capabilities.Drop, corev1.Capability("ALL")) ||
		len(sshdC.SecurityContext.Capabilities.Add) != 4 {
		t.Fatalf("default root training-sshd must drop ALL and keep only 4 minimal privsep caps, got %+v", sshdC.SecurityContext)
	}
	if envMap(sshdC.Env)["NVIDIA_VISIBLE_DEVICES"].Value != "void" {
		t.Fatalf("training-sshd sidecar must set NVIDIA_VISIBLE_DEVICES=void to prevent host GPU leakage")
	}
}

func TestTaskServicesAndEndpointsRoleQualified(t *testing.T) {
	tk := baseTask(2, 1)
	tk.Spec.Roles[0].Ports = []trainingv1alpha1.ContainerPortSpec{
		{Name: "ui", ContainerPort: 8080, Expose: true},
		{Name: "metrics", ContainerPort: 9090, Expose: true, ExposeTarget: trainingv1alpha1.PortExposeTargetAll},
	}
	svcs, eps := TaskServices(tk, Round{RunID: 1, Round: 1})
	if len(svcs) != 2 || len(eps) != 2 {
		t.Fatalf("expected 2 services and 2 endpoints, got %d / %d", len(svcs), len(eps))
	}
	if svcs[0].Name != "train-job-worker-svc" || svcs[1].Name != "train-job-worker-all-svc" {
		t.Fatalf("unexpected service names: %s, %s", svcs[0].Name, svcs[1].Name)
	}
}

func TestHardeningRenderRegressions(t *testing.T) {
	// A8: tolerationByResource supports explicit NoExecute / PreferNoSchedule effects.
	tkTol := baseTask(1, 4)
	opts := Options{
		TolerationByResource: map[string]string{
			string(GPUKey): "gpu-taint:NoExecute",
		},
	}
	opts.Compile()
	pod := WorkerPodSpec(tkTol, Round{RunID: 1, Round: 1}, opts)
	foundTol := false
	for _, tol := range pod.Tolerations {
		if tol.Key == "gpu-taint" && tol.Effect == corev1.TaintEffectNoExecute {
			foundTol = true
		}
	}
	if !foundTol {
		t.Fatalf("expected gpu-taint:NoExecute toleration, got %+v", pod.Tolerations)
	}

	// S3 & E2: training-bootstrap only mounts runtime+ssh-key (not user secret volumes),
	// sshd_config narrows AcceptEnv (no wildcard '*'), and user port named "ssh" avoids duplicate port name.
	tkSSH := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           testMPIImage,
			RunID:           1,
			SecurityContext: &trainingv1alpha1.PodSecurityContextSpec{RunAsNonRoot: new(true), RunAsUser: new(int64(1000))},
			Volumes: []trainingv1alpha1.TrainTaskVolume{{
				Name:      "biz-secret",
				MountPath: "/etc/biz",
				Secret:    &corev1.SecretVolumeSource{SecretName: "business-creds"},
			}},
			SSH: &trainingv1alpha1.SSHSpec{
				SecretName:  "mpi-ssh",
				Port:        2222,
				ServerRoles: []string{testRoleWorker},
			},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     testRoleWorker,
				Replicas: 2,
				Script:   testSleepInfinity,
				Ports:    []trainingv1alpha1.ContainerPortSpec{{Name: "ssh", ContainerPort: 2200}},
			}},
		},
	}
	tkSSH.Name = "ssh-hardened"
	tkSSH.Namespace = "ml"
	js := JobSet(tkSSH, Round{RunID: 1, Round: 1}, Options{})
	sshPod := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec

	var bootC *corev1.Container
	for i := range sshPod.InitContainers {
		if sshPod.InitContainers[i].Name == naming.ReservedContainerBootstrap {
			bootC = &sshPod.InitContainers[i]
		}
	}
	if bootC == nil {
		t.Fatal("expected training-bootstrap initContainer")
	}
	for _, vm := range bootC.VolumeMounts {
		if vm.Name == "biz-secret" {
			t.Fatalf("training-bootstrap must NOT mount user secret volume biz-secret: %+v", bootC.VolumeMounts)
		}
	}
	if len(bootC.Command) < 3 || strings.Contains(bootC.Command[2], "AcceptEnv *") || !strings.Contains(bootC.Command[2], "AcceptEnv OMPI_*") {
		t.Fatalf("sshd_config should narrow AcceptEnv instead of wildcard '*': %v", bootC.Command)
	}
	mainPorts := sshPod.Containers[0].Ports
	portNames := map[string]int{}
	for _, p := range mainPorts {
		portNames[p.Name]++
	}
	if portNames["ssh"] != 1 || portNames["training-ssh"] != 1 {
		t.Fatalf("expected deduplicated port names ssh + training-ssh, got %+v", mainPorts)
	}
}

func TestBuiltinRuntimeSSHAndAutoSecretRender(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: testBusyboxImage,
			RunID: 1,
			Hostfile: &trainingv1alpha1.HostfileSpec{
				Format: trainingv1alpha1.HostfileFormatOpenMPI,
				Roles:  []string{testRoleWorker},
			},
			SSH: &trainingv1alpha1.SSHSpec{
				// SecretName omitted -> auto-generated per-task Secret name.
				ServerRoles: []string{testRoleWorker, testRoleArgvWorker, "entrypoint-worker"},
				ClientRoles: []string{testRoleLauncher},
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:     testRoleWorker,
					Replicas: 2,
					Script:   testSleepInfinity,
				},
				{
					Name:     testRoleArgvWorker,
					Replicas: 1,
					Command:  []string{"/bin/sleep"},
					Args:     []string{"300"},
				},
				{
					Name:     "entrypoint-worker",
					Replicas: 1,
					Args:     []string{testServeArg},
				},
				{
					Name:            testRoleLauncher,
					Replicas:        1,
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					Script:          "ssh worker-0 hostname",
				},
			},
		},
	}
	tk.Name = "builtin-ssh-job"
	tk.Namespace = "ml"
	tk.UID = "12345678-90ab-cdef-1234-567890abcdef"

	opts := Options{RuntimeImage: "ghcr.io/scclabs/training:v0.10.0"}
	js := JobSet(tk, Round{RunID: 1, Round: 1}, opts)

	wantSecret := naming.AutoSSHSecretName(tk.Name, string(tk.UID))
	if got := EffectiveSSHSecretName(tk); got != wantSecret {
		t.Fatalf("EffectiveSSHSecretName = %q, want %q", got, wantSecret)
	}

	scriptPod := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	argvPod := js.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec
	entryPod := js.Spec.ReplicatedJobs[2].Template.Spec.Template.Spec
	launcherPod := js.Spec.ReplicatedJobs[3].Template.Spec.Template.Spec

	assertBuiltinSSHSecretAndBootstrap(t, scriptPod, wantSecret, opts.RuntimeImage)
	assertBuiltinInContainerSSHD(t, "script-worker", scriptPod)
	assertBuiltinInContainerSSHD(t, testRoleArgvWorker, argvPod)
	if !slices.Equal(argvPod.Containers[0].Args, []string{"300"}) {
		t.Fatalf("argv-worker lost original args: %v", argvPod.Containers[0].Args)
	}
	assertBuiltinSSHDSidecarFallback(t, entryPod, entryPod.Containers[0].Image)
	assertBuiltinSSHClientLauncher(t, launcherPod)
}

func assertBuiltinSSHSecretAndBootstrap(t *testing.T, pod corev1.PodSpec, wantSecret, runtimeImg string) {
	t.Helper()
	var foundSSHVol bool
	for _, v := range pod.Volumes {
		if v.Name == naming.SSHKeyVolumeName && v.Secret != nil {
			foundSSHVol = true
			if v.Secret.SecretName != wantSecret {
				t.Fatalf("SSH SecretName = %q, want %q", v.Secret.SecretName, wantSecret)
			}
			if v.Secret.DefaultMode == nil || *v.Secret.DefaultMode != 0o444 {
				t.Fatalf("built-in SSH Secret DefaultMode = %v, want 0444", v.Secret.DefaultMode)
			}
		}
	}
	if !foundSSHVol {
		t.Fatal("missing training-ssh-key volume on worker pod")
	}
	if len(pod.InitContainers) != 1 || pod.InitContainers[0].Name != naming.ReservedContainerBootstrap {
		t.Fatalf("expected only training-bootstrap on script worker, got %+v", pod.InitContainers)
	}
	boot := pod.InitContainers[0]
	if boot.Image != runtimeImg || !slices.Equal(boot.Command, []string{"/training-runtime", "bootstrap"}) {
		t.Fatalf("unexpected builtin bootstrap container: image=%q cmd=%v", boot.Image, boot.Command)
	}
	if !strings.Contains(envMap(boot.Env)["TRAINING_BOOTSTRAP_CONFIG"].Value, `"installBinary":true`) {
		t.Fatalf("expected installBinary=true in bootstrap config: %+v", boot.Env)
	}
}

func assertBuiltinInContainerSSHD(t *testing.T, name string, pod corev1.PodSpec) {
	t.Helper()
	c := pod.Containers[0]
	if len(c.Command) < 4 || c.Command[0] != "/var/run/training/bin/training-runtime" || c.Command[1] != "run-with-sshd" {
		t.Fatalf("%s expected run-with-sshd wrapper, got cmd=%v", name, c.Command)
	}
	if c.StartupProbe == nil || c.StartupProbe.TCPSocket == nil || c.StartupProbe.TCPSocket.Port.IntVal != 2222 {
		t.Fatalf("%s missing TCP 2222 startupProbe", name)
	}
	if c.SecurityContext == nil || c.SecurityContext.Capabilities == nil ||
		!slices.Contains(c.SecurityContext.Capabilities.Drop, corev1.Capability("ALL")) ||
		len(c.SecurityContext.Capabilities.Add) != 0 {
		t.Fatalf("%s pure-Go sshd must drop ALL caps with zero privsep caps, got %+v", name, c.SecurityContext)
	}
}

func assertBuiltinSSHDSidecarFallback(t *testing.T, pod corev1.PodSpec, workerImg string) {
	t.Helper()
	var entrySSHD *corev1.Container
	for i := range pod.InitContainers {
		if pod.InitContainers[i].Name == naming.ReservedContainerSSHD {
			entrySSHD = &pod.InitContainers[i]
		}
	}
	if entrySSHD == nil || entrySSHD.Image != workerImg ||
		len(entrySSHD.Command) < 2 || entrySSHD.Command[0] != "/var/run/training/bin/training-runtime" || entrySSHD.Command[1] != "sshd" {
		t.Fatalf("entrypoint-worker expected pure-Go training-sshd sidecar in worker image, got %+v", entrySSHD)
	}
	if len(entrySSHD.SecurityContext.Capabilities.Add) != 0 {
		t.Fatalf("pure-Go training-sshd sidecar must require zero Linux capabilities, got %+v", entrySSHD.SecurityContext)
	}
}

func assertBuiltinSSHClientLauncher(t *testing.T, launcherPod corev1.PodSpec) {
	t.Helper()
	lEnv := envMap(launcherPod.Containers[0].Env)
	for _, k := range []string{
		"OMPI_MCA_plm_rsh_agent", "PRTE_MCA_plm_ssh_agent",
		"HYDRA_LAUNCHER_EXEC", "I_MPI_HYDRA_BOOTSTRAP_EXEC",
	} {
		if lEnv[k].Value != "/var/run/training/bin/ssh" {
			t.Fatalf("launcher env %s = %q, want /var/run/training/bin/ssh", k, lEnv[k].Value)
		}
	}
	if len(launcherPod.Containers[0].Command) < 4 ||
		!strings.Contains(launcherPod.Containers[0].Command[3], `export PATH="/var/run/training/bin${PATH:+:$PATH}"`) {
		t.Fatalf("launcher script missing runtime bin PATH prepend: %v", launcherPod.Containers[0].Command)
	}
}

func TestMPIDefaultHostfileAndBindingPolicyEnv(t *testing.T) {
	makeTask := func(format trainingv1alpha1.HostfileFormat) *trainingv1alpha1.TrainTask {
		return &trainingv1alpha1.TrainTask{
			Name: "mpi-defaults", Namespace: "ml",
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:    testMPIImage,
				Hostfile: &trainingv1alpha1.HostfileSpec{Format: format, Roles: []string{testRoleWorker}},
				Roles: []trainingv1alpha1.RoleSpec{
					{Name: testRoleWorker, Replicas: 2, Script: testSleepInfinity},
					{
						Name:            testRoleLauncher,
						Replicas:        1,
						RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
						Script:          "mpirun hostname",
					},
				},
			},
		}
	}

	// 1) OpenMPI format: sets OMPI/PRTE default hostfile + hwloc binding policy=none, omits Hydra hostfile.
	jsOMPI := JobSet(makeTask(trainingv1alpha1.HostfileFormatOpenMPI), Round{RunID: 1, Round: 1}, Options{})
	envOMPI := envMap(jsOMPI.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec.Containers[0].Env)
	if envOMPI["OMPI_MCA_orte_default_hostfile"].Value != runtimeHostfilePath ||
		envOMPI["PRTE_MCA_prte_default_hostfile"].Value != runtimeHostfilePath {
		t.Fatalf("expected OpenMPI/PRTE default hostfile env, got %+v", envOMPI)
	}
	if _, has := envOMPI["HYDRA_HOST_FILE"]; has {
		t.Fatalf("OpenMPI slots=N hostfile must not set HYDRA_HOST_FILE, got %+v", envOMPI["HYDRA_HOST_FILE"])
	}
	if _, has := envOMPI["I_MPI_HYDRA_HOST_FILE"]; has {
		t.Fatalf("OpenMPI slots=N hostfile must not set I_MPI_HYDRA_HOST_FILE")
	}
	if envOMPI["OMPI_MCA_hwloc_base_binding_policy"].Value != "none" ||
		envOMPI["PRTE_MCA_hwloc_default_binding_policy"].Value != "none" {
		t.Fatalf("strict security must default hwloc binding policy to none, got %+v", envOMPI)
	}

	// 2) Plain format: Hydra & Intel MPI point to runtimeHostfilePath.
	jsPlain := JobSet(makeTask(trainingv1alpha1.HostfileFormatPlain), Round{RunID: 1, Round: 1}, Options{})
	envPlain := envMap(jsPlain.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec.Containers[0].Env)
	if envPlain["HYDRA_HOST_FILE"].Value != runtimeHostfilePath ||
		envPlain["I_MPI_HYDRA_HOST_FILE"].Value != runtimeHostfilePath {
		t.Fatalf("Plain format must set Hydra hostfile to %s, got %+v", runtimeHostfilePath, envPlain)
	}

	// 3) Both format: OpenMPI/PRTE point to slots file; Hydra/Intel MPI point to .plain file.
	jsBoth := JobSet(makeTask(trainingv1alpha1.HostfileFormatBoth), Round{RunID: 1, Round: 1}, Options{})
	envBoth := envMap(jsBoth.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec.Containers[0].Env)
	if envBoth["OMPI_MCA_orte_default_hostfile"].Value != runtimeHostfilePath ||
		envBoth["HYDRA_HOST_FILE"].Value != runtimeHostfilePlain ||
		envBoth["I_MPI_HYDRA_HOST_FILE"].Value != runtimeHostfilePlain {
		t.Fatalf("Both format hostfile envs mismatch: %+v", envBoth)
	}

	// 4) RelaxedWorkerSecurity skips hwloc binding override; user spec.env overrides defaults.
	tkOverride := makeTask(trainingv1alpha1.HostfileFormatOpenMPI)
	tkOverride.Spec.Env = []corev1.EnvVar{
		{Name: "OMPI_MCA_orte_default_hostfile", Value: "/custom/hosts"},
		{Name: "OMPI_MCA_hwloc_base_binding_policy", Value: "core"},
	}
	jsOver := JobSet(tkOverride, Round{RunID: 1, Round: 1}, Options{})
	envOver := envMap(jsOver.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec.Containers[0].Env)
	if envOver["OMPI_MCA_orte_default_hostfile"].Value != "/custom/hosts" ||
		envOver["OMPI_MCA_hwloc_base_binding_policy"].Value != "core" {
		t.Fatalf("user spec.env must override default MPI discovery envs, got %+v", envOver)
	}
	jsRelaxed := JobSet(makeTask(trainingv1alpha1.HostfileFormatOpenMPI), Round{RunID: 1, Round: 1},
		Options{RelaxedWorkerSecurity: true})
	envRelaxed := envMap(jsRelaxed.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec.Containers[0].Env)
	if _, has := envRelaxed["OMPI_MCA_hwloc_base_binding_policy"]; has {
		t.Fatal("RelaxedWorkerSecurity should not force OMPI_MCA_hwloc_base_binding_policy=none")
	}
}
