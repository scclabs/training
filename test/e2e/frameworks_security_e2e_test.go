//go:build e2e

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

package e2e

import (
	"fmt"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/render"
)

// TestE2E_Volumes_Checkpoint_PETEnv_And_MultiRole verifies:
//   - Unified DevBox-aligned spec.volumes[] (PVC, ConfigMap, Secret 0400, memory EmptyDir),
//     checkpoint preStop/grace, initContainers, podAnnotations, runtimeClassName
//   - Direct JobSet rendering with PET_* + JOBSET_DNS_SUBDOMAIN + headless DNS hostnames
//   - Slim O(1) WorkerSummary status
//   - Multi-role JobSet rendering with per-role discovery env vars.
func TestE2E_Volumes_Checkpoint_PETEnv_And_MultiRole(t *testing.T) {
	ns := newTestNamespace(t, "volumes")
	startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	// 1. Single-role distributed task with all volume sources, checkpoint, initContainer, PET_* envs.
	ptTask := &trainingv1alpha1.TrainTask{
		Name:      "fw-pytorch",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:            e2eTestImage,
			Command:          []string{e2eTestCmd},
			Workers:          new(int32(2)),
			RuntimeClassName: "nvidia",
			PodAnnotations:   map[string]string{"custom.example.com/trace": "enabled"},
			Resources:        trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(1)), CPU: e2eQty("4"), Memory: e2eQty(e2eMem16Gi)},
			Ports:            []trainingv1alpha1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9090, Expose: true}},
			Volumes: []trainingv1alpha1.TrainTaskVolume{
				{
					Name:                  "ckpt",
					MountPath:             "/checkpoints",
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "ckpt-pvc"},
				},
				{
					Name:      "train-cfg",
					MountPath: "/etc/train-cfg",
					ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "train-cfg"}},
				},
				{
					Name:      "api-creds",
					MountPath: "/etc/api-creds",
					Secret:    &corev1.SecretVolumeSource{SecretName: "api-creds"},
				},
				{
					Name:      "scratch",
					MountPath: "/tmp/scratch",
					EmptyDir: &corev1.EmptyDirVolumeSource{
						Medium:    corev1.StorageMediumMemory,
						SizeLimit: new(resource.MustParse("4Gi")),
					},
				},
			},
			Checkpoint: &trainingv1alpha1.CheckpointSpec{
				Dir:            "/checkpoints/run1",
				PreStopCommand: "touch /checkpoints/run1/flush.ok",
			},
			InitContainers: []trainingv1alpha1.InitContainerSpec{{
				Name:    "prep-data",
				Image:   e2eTestImage,
				Command: []string{"echo preparing"},
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), ptTask); err != nil {
		t.Fatalf("create PyTorch task: %v", err)
	}

	ptRound := render.Names(ptTask.Name, render.Round{RunID: 1, Round: 1})
	ptJS := waitJobSet(t, ns, ptRound)
	verifyJobSetContract(t, ptJS, ptRound)

	now := time.Now().Add(-2 * time.Second)
	for i, node := range []string{e2eNode0, e2eNode1} {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: ptTask.Name, roundName: ptRound, runID: 1, round: 1,
			index: i, nodeName: node, jobSetUID: ptJS.UID, status: runningReadyPodStatus(now),
		})
	}
	ptRunning := waitTaskPhase(t, ns, ptTask.Name, trainingv1alpha1.PhaseRunning)
	if ws := ptRunning.Status.WorkerSummary; ws == nil || ws.Ready != 2 || ws.Total != 2 {
		t.Fatalf("expected workerSummary Total=2 Ready=2, got %+v", ptRunning.Status.WorkerSummary)
	}
	completeJobSet(t, ns, ptRound, true)
	waitTaskPhase(t, ns, ptTask.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskServices(t, ns, ptTask.Name)

	// 2. Multi-role JobSet contract verification (e.g. Ray / MPI head + worker).
	multiTask := &trainingv1alpha1.TrainTask{
		Name:      "multi-role-dns",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			CompletionPolicy: trainingv1alpha1.CompletionPolicyLeader,
			Image:            e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      e2eRoleHead,
					Replicas:  1,
					Command:   []string{e2eTestCmd},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(0)), CPU: e2eQty("2"), Memory: e2eQty(e2eMem8Gi)},
				},
				{
					Name:      e2eRoleWorker,
					Replicas:  2,
					Command:   []string{e2eTestCmd},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(1)), CPU: e2eQty("2"), Memory: e2eQty(e2eMem8Gi)},
				},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), multiTask); err != nil {
		t.Fatalf("create multi-role task: %v", err)
	}
	rn := render.Names(multiTask.Name, render.Round{RunID: 1, Round: 1})
	js := waitJobSet(t, ns, rn)
	if js.Spec.Network == nil || js.Spec.Network.EnableDNSHostnames == nil || !*js.Spec.Network.EnableDNSHostnames {
		t.Fatal("expected JobSet EnableDNSHostnames=true")
	}
	workerEnv := js.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec.Containers[0].Env
	for _, envKey := range []string{
		e2eEnvLeaderAddr, e2eEnvTotalWorkers, "JOBSET_DNS_SUBDOMAIN",
		"ROLE_NAME", "ROLE_REPLICAS", "HEAD_REPLICAS", "WORKER_REPLICAS",
	} {
		assertEnvNonEmpty(t, workerEnv, envKey)
	}
	assertEnvEquals(t, workerEnv, "JOBSET_DNS_SUBDOMAIN", rn)

	st := time.Now().Add(-2 * time.Second)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: multiTask.Name, roundName: rn, runID: 1, round: 1,
		role: e2eRoleHead, index: 0, nodeName: e2eNode0, jobSetUID: js.UID, status: runningReadyPodStatus(st),
	})
	for i, node := range []string{e2eNode1, e2eNode2} {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: multiTask.Name, roundName: rn, runID: 1, round: 1,
			role: e2eRoleWorker, index: i, nodeName: node, jobSetUID: js.UID, status: runningReadyPodStatus(st),
		})
	}
	waitTaskPhase(t, ns, multiTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, rn, true)
	waitTaskPhase(t, ns, multiTask.Name, trainingv1alpha1.PhaseSucceeded)
}

// TestE2E_HardeningFlags_RDMA_TAS_AntiAffinity_PerRoleFlavor verifies:
//   - Kueue TAS-compatible soft PodAntiAffinity on queued non-hostNetwork multi-worker GPU tasks
//     vs hard PodAntiAffinity on standalone GPU tasks
//   - PSA baseline flags: --allow-rdma-ipc-lock=false, --allow-host-network=false
//   - Per-role InstanceTypeRef + RDMA override precedence (spec.rdma=false overrides flavor RDMA;
//     spec.rdma=true on non-RDMA flavor sets InstanceTypeReady=False).
func TestE2E_HardeningFlags_RDMA_TAS_AntiAffinity_PerRoleFlavor(t *testing.T) {
	ns := newTestNamespace(t, "hardening")

	rdmaFlavorName := fmt.Sprintf("gpu-rdma-%d", e2eNSSeq.Add(1))
	noRDMAFlavorName := fmt.Sprintf("gpu-plain-%d", e2eNSSeq.Add(1))
	rdmaIT := makeInstanceType(rdmaFlavorName, map[string]any{
		e2eKeyCPU: "8", e2eKeyMemory: "32Gi", e2eKeyGPU: int64(2), e2eKeyGPUModel: e2eGPUModel,
		"rdma": map[string]any{
			"mode":      "HostNetwork",
			"resources": map[string]any{e2eRDMAResource: "2"},
			"env":       map[string]any{"NCCL_IB_DISABLE": "0"},
		},
	})
	plainIT := makeInstanceType(noRDMAFlavorName, map[string]any{
		e2eKeyCPU: "4", e2eKeyMemory: e2eMem16Gi, e2eKeyGPU: int64(1), e2eKeyGPUModel: e2eGPUModel,
	})
	if err := e2eClient.Create(testCtx(t), rdmaIT); err != nil {
		t.Fatalf("create rdma InstanceType: %v", err)
	}
	t.Cleanup(func() { _ = e2eClient.Delete(testCtx(t), rdmaIT) })
	if err := e2eClient.Create(testCtx(t), plainIT); err != nil {
		t.Fatalf("create plain InstanceType: %v", err)
	}
	t.Cleanup(func() { _ = e2eClient.Delete(testCtx(t), plainIT) })

	f := false
	startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableWebhook:       true,
		webhookNamespace:    ns,
		defaultQueueName:    e2eDefaultQueue,
		enforceDefaultQueue: false, // allow queue-name=none to test standalone vs queued anti-affinity
		enableWorkspace:     true,
		allowHostNetwork:    &f,
		allowRDMAIPCLock:    &f,
	})

	// A. Queued non-hostNetwork 2-worker GPU task -> soft PodAntiAffinity (TAS-compatible).
	queuedTask := &trainingv1alpha1.TrainTask{
		Name:      "tas-queued",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:     e2eTestImage,
			Command:   []string{e2eTestCmd},
			Workers:   new(int32(2)),
			Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(1)), CPU: e2eQty("2"), Memory: e2eQty(e2eMem8Gi)},
		},
	}
	if err := e2eClient.Create(testCtx(t), queuedTask); err != nil {
		t.Fatalf("create queuedTask: %v", err)
	}
	qJS := waitJobSet(t, ns, render.Names(queuedTask.Name, render.Round{RunID: 1, Round: 1}))
	qAff := qJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Affinity
	if qAff == nil || qAff.PodAntiAffinity == nil ||
		len(qAff.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution) != 1 ||
		len(qAff.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 0 {
		t.Fatalf("queued non-hostNetwork task must use soft PodAntiAffinity for Kueue TAS, got %+v", qAff)
	}

	// B. Standalone (queue-name=none) 2-worker GPU task -> hard PodAntiAffinity.
	standaloneTask := &trainingv1alpha1.TrainTask{
		Name:      "standalone-hard",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:     e2eTestImage,
			Command:   []string{e2eTestCmd},
			Workers:   new(int32(2)),
			Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(1)), CPU: e2eQty("2"), Memory: e2eQty(e2eMem8Gi)},
		},
	}
	if err := e2eClient.Create(testCtx(t), standaloneTask); err != nil {
		t.Fatalf("create standaloneTask: %v", err)
	}
	sJS := waitJobSet(t, ns, render.Names(standaloneTask.Name, render.Round{RunID: 1, Round: 1}))
	sAff := sJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Affinity
	if sAff == nil || sAff.PodAntiAffinity == nil ||
		len(sAff.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 1 {
		t.Fatalf("standalone multi-worker GPU task must use hard PodAntiAffinity, got %+v", sAff)
	}

	// C. RDMA under PSA baseline flags (--allow-rdma-ipc-lock=false, --allow-host-network=false).
	rdmaTask := &trainingv1alpha1.TrainTask{
		Name:      "psa-rdma",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           e2eTestImage,
			Command:         []string{e2eTestCmd},
			Workers:         new(int32(2)),
			InstanceTypeRef: rdmaFlavorName,
		},
	}
	if err := e2eClient.Create(testCtx(t), rdmaTask); err != nil {
		t.Fatalf("create rdmaTask: %v", err)
	}
	rRound := render.Names(rdmaTask.Name, render.Round{RunID: 1, Round: 1})
	rJS := waitJobSet(t, ns, rRound)
	rPodSpec := rJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if rPodSpec.HostNetwork {
		t.Fatal("expected HostNetwork=false when --allow-host-network=false")
	}
	rMain := rPodSpec.Containers[0]
	if rMain.Resources.Limits[e2eRDMAResource] != resource.MustParse("2") {
		t.Fatalf("expected rdma/hca=2 from flavor, got %+v", rMain.Resources.Limits)
	}
	if rMain.SecurityContext == nil || rMain.SecurityContext.Capabilities == nil ||
		slices.Contains(rMain.SecurityContext.Capabilities.Add, corev1.Capability("IPC_LOCK")) {
		t.Fatalf("expected no IPC_LOCK capability when --allow-rdma-ipc-lock=false, got %+v", rMain.SecurityContext)
	}

	// D. RDMA precedence: spec.rdma=false overrides flavor RDMA; spec.rdma=true on non-RDMA flavor rejected.
	overrideTask := &trainingv1alpha1.TrainTask{
		Name:      "rdma-override-off",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           e2eTestImage,
			Command:         []string{e2eTestCmd},
			Workers:         new(int32(1)),
			InstanceTypeRef: rdmaFlavorName,
			RDMA:            new(false),
		},
	}
	if err := e2eClient.Create(testCtx(t), overrideTask); err != nil {
		t.Fatalf("create overrideTask: %v", err)
	}
	ovJS := waitJobSet(t, ns, render.Names(overrideTask.Name, render.Round{RunID: 1, Round: 1}))
	ovLim := ovJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0].Resources.Limits
	if _, hasRDMA := ovLim[e2eRDMAResource]; hasRDMA {
		t.Fatal("spec.rdma=false must suppress flavor RDMA resource")
	}

	badRDMATask := &trainingv1alpha1.TrainTask{
		Name:      "rdma-incompat",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           e2eTestImage,
			Command:         []string{e2eTestCmd},
			Workers:         new(int32(1)),
			InstanceTypeRef: noRDMAFlavorName,
			RDMA:            new(true),
		},
	}
	if err := e2eClient.Create(testCtx(t), badRDMATask); err != nil {
		t.Fatalf("create badRDMATask: %v", err)
	}
	waitFor(t, "InstanceTypeReady=False for rdma=true on non-RDMA flavor", func() (bool, error) {
		cur := getTask(t, ns, badRDMATask.Name)
		cond := meta.FindStatusCondition(cur.Status.Conditions, controller.ConditionInstanceTypeReady)
		return cond != nil && cond.Status == metav1.ConditionFalse, nil
	})
	assertNoTaskJobSets(t, ns, badRDMATask.Name)

	// E. Heterogeneous per-role InstanceTypeRef (head uses plainIT=1 GPU, worker uses rdmaIT=2 GPUs x2 = 5 GPUs total).
	perRoleTask := &trainingv1alpha1.TrainTask{
		Name:      "per-role-flavor",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: e2eRoleHead, Replicas: 1, Command: []string{e2eTestCmd}, InstanceTypeRef: noRDMAFlavorName},
				{Name: e2eRoleWorker, Replicas: 2, Command: []string{e2eTestCmd}, InstanceTypeRef: rdmaFlavorName},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), perRoleTask); err != nil {
		t.Fatalf("create perRoleTask: %v", err)
	}
	prJS := waitJobSet(t, ns, render.Names(perRoleTask.Name, render.Round{RunID: 1, Round: 1}))
	headLim := prJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0].Resources.Limits
	workerLim := prJS.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec.Containers[0].Resources.Limits
	if headLim[render.GPUKey] != resource.MustParse("1") || workerLim[render.GPUKey] != resource.MustParse("2") ||
		workerLim[e2eRDMAResource] != resource.MustParse("2") {
		t.Fatalf("unexpected per-role flavor limits: head=%+v worker=%+v", headLim, workerLim)
	}
	waitFor(t, "per-role resolvedTotalGPUs=5", func() (bool, error) {
		cur := getTask(t, ns, perRoleTask.Name)
		if cur.Status.ResolvedTotalGPUs != 5 {
			return false, fmt.Errorf("got %d", cur.Status.ResolvedTotalGPUs)
		}
		return true, nil
	})
}

func verifyJobSetContract(t *testing.T, js *jobsetv1alpha2.JobSet, roundName string) {
	t.Helper()
	if js.Spec.Network == nil || js.Spec.Network.EnableDNSHostnames == nil || !*js.Spec.Network.EnableDNSHostnames {
		t.Fatalf("JobSet expected EnableDNSHostnames=true, got %+v", js.Spec.Network)
	}
	ptPodSpec := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if ptPodSpec.RuntimeClassName == nil || *ptPodSpec.RuntimeClassName != "nvidia" {
		t.Fatalf("expected runtimeClassName=nvidia, got %v", ptPodSpec.RuntimeClassName)
	}
	if ptPodSpec.TerminationGracePeriodSeconds == nil ||
		*ptPodSpec.TerminationGracePeriodSeconds != render.DefaultCheckpointGraceSeconds {
		t.Fatalf("expected checkpoint default grace=%ds, got %v",
			render.DefaultCheckpointGraceSeconds, ptPodSpec.TerminationGracePeriodSeconds)
	}
	ptMain := ptPodSpec.Containers[0]
	assertEnvEquals(t, ptMain.Env, "CHECKPOINT_DIR", "/checkpoints/run1")
	assertEnvEquals(t, ptMain.Env, "MASTER_PORT", "29500")
	assertEnvEquals(t, ptMain.Env, "PET_MASTER_PORT", "29500")
	assertEnvEquals(t, ptMain.Env, "PET_NNODES", "2")
	assertEnvEquals(t, ptMain.Env, "PET_NPROC_PER_NODE", "1")
	assertEnvEquals(t, ptMain.Env, "JOBSET_DNS_SUBDOMAIN", roundName)
	if ptMain.Lifecycle == nil || ptMain.Lifecycle.PreStop == nil || ptMain.Lifecycle.PreStop.Exec == nil {
		t.Fatalf("expected checkpoint preStop exec hook on main container")
	}
	assertHasVolume(t, ptPodSpec.Volumes, func(v corev1.Volume) bool {
		return v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == "ckpt-pvc"
	}, "PVC volume")
	assertHasVolume(t, ptPodSpec.Volumes, func(v corev1.Volume) bool {
		return v.ConfigMap != nil && v.ConfigMap.Name == "train-cfg"
	}, "ConfigMap volume")
	assertHasVolume(t, ptPodSpec.Volumes, func(v corev1.Volume) bool {
		return v.Secret != nil && v.Secret.SecretName == "api-creds" &&
			v.Secret.DefaultMode != nil && *v.Secret.DefaultMode == 0o400
	}, "Secret volume with defaultMode 0400")
	assertHasVolume(t, ptPodSpec.Volumes, func(v corev1.Volume) bool {
		return v.EmptyDir != nil && v.EmptyDir.Medium == corev1.StorageMediumMemory && v.Name != "dshm"
	}, "memory EmptyDir volume")
	if len(ptPodSpec.InitContainers) != 1 || ptPodSpec.InitContainers[0].Name != "prep-data" {
		t.Fatalf("expected user initContainer prep-data, got %+v", ptPodSpec.InitContainers)
	}
}

func findEnv(envs []corev1.EnvVar, name string) string {
	for _, e := range envs {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

func assertEnvEquals(t *testing.T, envs []corev1.EnvVar, name, want string) {
	t.Helper()
	if got := findEnv(envs, name); got != want {
		t.Fatalf("env %s = %q, want %q", name, got, want)
	}
}

func assertEnvNonEmpty(t *testing.T, envs []corev1.EnvVar, name string) {
	t.Helper()
	if got := findEnv(envs, name); got == "" {
		t.Fatalf("expected non-empty env %s in %+v", name, envs)
	}
}

func assertHasVolume(t *testing.T, vols []corev1.Volume, match func(corev1.Volume) bool, desc string) {
	t.Helper()
	if !slices.ContainsFunc(vols, match) {
		t.Fatalf("missing expected %s in volumes %+v", desc, vols)
	}
}
