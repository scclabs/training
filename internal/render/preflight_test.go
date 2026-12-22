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
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
)

func decodeBootstrapConfig(t *testing.T, pod corev1.PodSpec) runtimehelper.BootstrapConfig {
	t.Helper()
	var boot *corev1.Container
	for i := range pod.InitContainers {
		if pod.InitContainers[i].Name == naming.ReservedContainerBootstrap {
			boot = &pod.InitContainers[i]
			break
		}
	}
	if boot == nil {
		t.Fatal("missing training-bootstrap initContainer")
	}
	var cfg runtimehelper.BootstrapConfig
	for _, ev := range boot.Env {
		if ev.Name == runtimehelper.BootstrapConfigEnv {
			if err := json.Unmarshal([]byte(ev.Value), &cfg); err != nil {
				t.Fatalf("parse bootstrap config: %v", err)
			}
			return cfg
		}
	}
	t.Fatal("training-bootstrap missing TRAINING_BOOTSTRAP_CONFIG env")
	return cfg
}

func assertWorkerPreflightPod(t *testing.T, workerPod corev1.PodSpec) {
	t.Helper()
	bootCfg := decodeBootstrapConfig(t, workerPod)
	pf := bootCfg.Preflight
	if !bootCfg.InstallBinary || pf == nil ||
		!pf.CheckGPU || pf.ExpectedGPUs != 8 ||
		!pf.CheckRDMA || pf.MinRDMAPorts != 4 || pf.MinRDMARateGbps != 200 ||
		!pf.CheckStorage || pf.CustomScript != "" {
		t.Fatalf("unexpected worker preflight bootstrap config: %+v", pf)
	}

	workerMain := workerPod.Containers[0]
	if len(workerMain.Command) < 4 || workerMain.Command[0] != runtimehelper.RuntimeBinaryPath ||
		workerMain.Command[1] != preflightRunSubcmd || !slices.Contains(workerMain.Command, "--with-sshd") {
		t.Fatalf("expected unified preflight-run --with-sshd command on worker, got: %v", workerMain.Command)
	}
	if workerMain.ReadinessProbe == nil {
		t.Fatal("expected orthogonal ReadinessProbe for DebugHolding on worker")
	}
	if workerMain.StartupProbe == nil || workerMain.StartupProbe.Exec == nil {
		t.Fatal("expected composite StartupProbe on worker")
	}
	probeCmd := strings.Join(workerMain.StartupProbe.Exec.Command, " ")
	for _, tok := range []string{
		"--require-file " + runtimehelper.PreflightPassedPath,
		"--tcp-ports 2222",
		"--http-url http://127.0.0.1:8265/health",
	} {
		if !strings.Contains(probeCmd, tok) {
			t.Fatalf("composite StartupProbe missing %q: %s", tok, probeCmd)
		}
	}
	if gotBudget := workerMain.StartupProbe.PeriodSeconds * workerMain.StartupProbe.FailureThreshold; gotBudget < 240+60+30 {
		t.Fatalf("StartupProbe budget %ds must cover preflight(240s)+readyCheck(60s)+30s", gotBudget)
	}
}

func assertLauncherPreflightPod(t *testing.T, launcherPod corev1.PodSpec) {
	t.Helper()
	bootCfg := decodeBootstrapConfig(t, launcherPod)
	if bootCfg.Preflight == nil || bootCfg.Preflight.CheckGPU ||
		bootCfg.Preflight.CustomScript != "mpirun --allow-run-as-root ./nccl_test" {
		t.Fatalf("unexpected launcher preflight config: %+v", bootCfg.Preflight)
	}
	hasResultEnv := slices.ContainsFunc(launcherPod.Containers[0].Env, func(ev corev1.EnvVar) bool {
		return ev.Name == runtimehelper.PreflightResultEnv && ev.Value == runtimehelper.PreflightResultPath
	})
	if !hasResultEnv {
		t.Fatal("launcher missing TRAINING_PREFLIGHT_RESULT_FILE env var")
	}
}

func TestRenderPreflightCompositeWithSSHReadyCheckAndDebug(t *testing.T) {
	task := &trainingv1alpha1.TrainTask{
		Name:      "pf-mpi",
		Namespace: "default",
		UID:       "uid-1234",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:      "pytorch/pytorch:2.5",
			RDMA:       new(true),
			Hostfile:   &trainingv1alpha1.HostfileSpec{Format: trainingv1alpha1.HostfileFormatOpenMPI, Roles: []string{testRoleWorker}},
			SSH:        &trainingv1alpha1.SSHSpec{Port: 2222, ServerRoles: []string{testRoleWorker}, ClientRoles: []string{testRoleLauncher}},
			Debug:      &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 600},
			Checkpoint: &trainingv1alpha1.CheckpointSpec{Dir: "/data/ckpt"},
			Volumes: []trainingv1alpha1.TrainTaskVolume{{
				Name:                  "data",
				MountPath:             "/data",
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "train-pvc"},
			}},
			Preflight: &trainingv1alpha1.PreflightSpec{
				Roles:          []string{testRoleWorker},
				CommandRoles:   []string{testRoleLauncher},
				TimeoutSeconds: 240,
				Checks: &trainingv1alpha1.PreflightBuiltinChecks{
					MinRDMAPorts:    4,
					MinRDMARateGbps: 200,
				},
				Script: "mpirun --allow-run-as-root ./nccl_test",
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:     testRoleWorker,
					Replicas: 4,
					Script:   "sleep infinity",
					Resources: corev1.ResourceList{
						GPUKey:                resource.MustParse("8"),
						corev1.ResourceCPU:    resource.MustParse("32"),
						corev1.ResourceMemory: resource.MustParse("128Gi"),
					},
					ReadyCheck: &trainingv1alpha1.ReadyCheckSpec{
						HTTPGet:          &trainingv1alpha1.HTTPGetProbeSpec{Port: 8265, Path: "/health"},
						PeriodSeconds:    5,
						FailureThreshold: 12,
					},
				},
				{
					Name:            testRoleLauncher,
					Replicas:        1,
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					Script:          "mpirun --allow-run-as-root ./train",
					Resources: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("8Gi"),
					},
				},
			},
		},
	}

	opts := Options{RuntimeImage: "ghcr.io/scclabs/training:v0.11.2"}
	opts.Compile()

	js := JobSet(task, Round{RunID: 1, Round: 1}, opts)
	if len(js.Spec.ReplicatedJobs) != 2 {
		t.Fatalf("expected 2 ReplicatedJobs, got %d", len(js.Spec.ReplicatedJobs))
	}
	assertWorkerPreflightPod(t, js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec)
	assertLauncherPreflightPod(t, js.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec)
}

func TestRenderClusterDefaultPreflightMinReplicas(t *testing.T) {
	opts := Options{
		RuntimeImage:                   "ghcr.io/scclabs/training:v0.11.2",
		DefaultPreflightMinReplicas:    2,
		DefaultPreflightTimeoutSeconds: 120,
	}
	opts.Compile()

	task := &trainingv1alpha1.TrainTask{
		Name:      "auto-pf",
		Namespace: "default",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: "pytorch/pytorch:2.5",
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      "gpu-worker",
					Replicas:  2,
					Script:    "torchrun train.py",
					Resources: corev1.ResourceList{GPUKey: resource.MustParse("8")},
				},
				{
					Name:      "cpu-helper",
					Replicas:  4,
					Script:    "python serve.py",
					Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				},
			},
		},
	}

	js := JobSet(task, Round{RunID: 1, Round: 1}, opts)
	gpuMain := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0]
	cpuMain := js.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec.Containers[0]
	if len(gpuMain.Command) < 2 || gpuMain.Command[1] != preflightRunSubcmd {
		t.Fatalf("expected auto preflight on 2-replica GPU role, got: %v", gpuMain.Command)
	}
	if len(cpuMain.Command) >= 2 && cpuMain.Command[1] == preflightRunSubcmd {
		t.Fatalf("expected CPU-only role not to trigger default GPU/RDMA preflight, got: %v", cpuMain.Command)
	}

	task.Spec.Preflight = &trainingv1alpha1.PreflightSpec{Disabled: true}
	jsDisabled := JobSet(task, Round{RunID: 1, Round: 1}, opts)
	gpuMainDisabled := jsDisabled.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0]
	if len(gpuMainDisabled.Command) >= 2 && gpuMainDisabled.Command[1] == preflightRunSubcmd {
		t.Fatalf("expected spec.preflight.disabled=true to skip default preflight, got: %v", gpuMainDisabled.Command)
	}
}
