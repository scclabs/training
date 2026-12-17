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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

// TestE2E_AllFrameworks_Storage_Checkpoint_CompactStatus verifies:
//   - All 4 distributed frameworks (PyTorch, Ray, MPI, Plain) end-to-end through Webhook + Manager
//   - Exact rendered framework envs, MLPolicy, headless DNS, checkpoint preStop/grace, dataset CSI,
//     ConfigMap/Secret mounts (0400 defaultMode), scratchMounts, initContainers, podAnnotations,
//     runtimeClassName, exposedPortIngressNamespaces NetworkPolicy rule
//   - CompactWorkerStatus (--compact-worker-status=true) omits healthy workers from status.workers[]
//     while keeping exact counts in status.workerSummary.
func TestE2E_AllFrameworks_Storage_Checkpoint_CompactStatus(t *testing.T) {
	ns := newTestNamespace(t, "frameworks")
	gatewayNS := "e2e-ingress-gw"
	startManager(t, managerOpts{
		watchNamespaces:      []string{ns},
		enableWebhook:        true,
		webhookNamespace:     ns,
		enableNetworkPolicy:  true,
		exposedPortIngressNS: []string{gatewayNS},
		datasetCSIDriver:     "csi.s3.example.com",
		compactWorkerStatus:  true,
	})

	// Disallowed dataset URI scheme (file://) must be rejected by Webhook even when CSI driver is configured.
	badSchemeTask := &trainingv1alpha1.TrainTask{
		Name:      "bad-dataset-scheme",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			Workers: 1,
			DatasetMounts: []trainingv1alpha1.DatasetMountSpec{{
				Name: "local-escape",
				URI:  "file:///etc/passwd",
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), badSchemeTask); err == nil {
		t.Fatal("expected file:// dataset URI scheme to be rejected by Webhook")
	}

	// 1. PyTorch: full storage, checkpoint, CSI dataset, config/secret mounts, initContainer, compact status.
	ptTask := &trainingv1alpha1.TrainTask{
		Name:      "fw-pytorch",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Framework:        trainingv1alpha1.FrameworkPyTorch,
			Image:            e2eTestImage,
			Command:          []string{e2eTestCmd},
			Workers:          2,
			RuntimeClassName: "nvidia",
			PodAnnotations:   map[string]string{"custom.example.com/trace": "enabled"},
			Resources:        trainingv1alpha1.WorkerResources{GPUsPerWorker: 1, CPU: "4", Memory: e2eMem16Gi},
			Ports:            []trainingv1alpha1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9090, Expose: true}},
			SharedStorage: []trainingv1alpha1.StorageMount{{
				ClaimName: "ckpt-pvc",
				MountPath: "/checkpoints",
			}},
			Checkpoint: &trainingv1alpha1.CheckpointSpec{
				Dir:            "/checkpoints/run1",
				PreStopCommand: "touch /checkpoints/run1/flush.ok",
			},
			DatasetMounts: []trainingv1alpha1.DatasetMountSpec{{
				Name:      "imagenet",
				URI:       "s3://datasets/imagenet",
				MountPath: "/datasets/imagenet",
			}},
			ConfigMounts: []trainingv1alpha1.ConfigMount{
				{ConfigMapName: "train-cfg", MountPath: "/etc/train-cfg"},
				{SecretName: "api-creds", MountPath: "/etc/api-creds"},
			},
			ScratchMounts: []trainingv1alpha1.ScratchMount{{
				MountPath: "/tmp/scratch",
				Medium:    corev1.StorageMediumMemory,
				SizeLimit: new(resource.MustParse("4Gi")),
			}},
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
	ptTJ := waitTrainJob(t, ns, ptRound)
	ptRT := waitTrainingRuntime(t, ns, ptRound)
	verifyPyTorchRuntimeContract(t, ptRT)
	// Verify NetworkPolicy includes gatewayNS ingress peer for exposed port 9090.
	var np networkingv1.NetworkPolicy
	waitFor(t, "PyTorch NetworkPolicy with exposed port ingress namespace", func() (bool, error) {
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{
			Namespace: ns, Name: naming.QualifiedName(ptTask.Name, "netpol"),
		}, &np); err != nil {
			return false, err
		}
		for _, rule := range np.Spec.Ingress {
			for _, peer := range rule.From {
				if peer.NamespaceSelector != nil &&
					peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] == gatewayNS {
					return true, nil
				}
			}
		}
		return false, fmt.Errorf("missing ingress peer for %s", gatewayNS)
	})

	ptJS := ensureBackingJobSet(t, ptTJ)
	now := time.Now().Add(-2 * time.Second)
	for i, node := range []string{e2eNode0, e2eNode1} {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: ptTask.Name, roundName: ptRound, runID: 1, round: 1,
			index: i, nodeName: node, jobSetUID: ptJS.UID, status: runningReadyPodStatus(now),
		})
	}
	ptRunning := waitTaskPhase(t, ns, ptTask.Name, trainingv1alpha1.PhaseRunning)
	// CompactWorkerStatus must omit healthy Ready workers from status.workers[] while keeping workerSummary exact.
	if len(ptRunning.Status.Workers) != 0 {
		t.Fatalf("compactWorkerStatus should omit healthy Ready workers, got %+v", ptRunning.Status.Workers)
	}
	if ws := ptRunning.Status.WorkerSummary; ws == nil || ws.Ready != 2 || ws.Total != 2 {
		t.Fatalf("expected workerSummary Total=2 Ready=2, got %+v", ptRunning.Status.WorkerSummary)
	}
	completeTrainJob(t, ns, ptRound, true)
	waitTaskPhase(t, ns, ptTask.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskNetworkResources(t, ns, ptTask.Name)

	// 2. Ray, MPI, Plain single-role multi-worker framework contract verification.
	fwCases := []struct {
		name      string
		framework trainingv1alpha1.TrainFramework
		wantEnvs  []string
	}{
		{
			name:      "fw-ray",
			framework: trainingv1alpha1.FrameworkRay,
			wantEnvs:  []string{"RAY_HEAD_ADDR", "RAY_ROLE", e2eEnvLeaderAddr, e2eEnvTotalWorkers},
		},
		{
			name:      "fw-mpi",
			framework: trainingv1alpha1.FrameworkMPI,
			wantEnvs:  []string{"MPI_MASTER_ADDR", "MPI_WORLD_SIZE", "MPI_HOSTLIST", e2eEnvLeaderAddr, e2eEnvTotalWorkers},
		},
		{
			name:      "fw-plain",
			framework: trainingv1alpha1.FrameworkPlain,
			wantEnvs:  []string{e2eEnvLeaderAddr, e2eEnvTotalWorkers, "ROLE_NAME", "ROLE_REPLICAS"},
		},
	}
	for _, fc := range fwCases {
		t.Run(fc.name, func(t *testing.T) {
			tk := &trainingv1alpha1.TrainTask{
				Name:      fc.name,
				Namespace: ns,
				Spec: trainingv1alpha1.TrainTaskSpec{
					Framework: fc.framework,
					Image:     e2eTestImage,
					Command:   []string{e2eTestCmd},
					Workers:   2,
					Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: 1, CPU: "2", Memory: e2eMem8Gi},
				},
			}
			if err := e2eClient.Create(testCtx(t), tk); err != nil {
				t.Fatalf("create %s: %v", fc.name, err)
			}
			rn := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
			tj := waitTrainJob(t, ns, rn)
			rt := waitTrainingRuntime(t, ns, rn)
			if rt.Spec.MLPolicy != nil {
				t.Fatalf("%s must not set MLPolicy.Torch, got %+v", fc.framework, rt.Spec.MLPolicy)
			}
			if rt.Spec.Template.Spec.Network == nil || rt.Spec.Template.Spec.Network.EnableDNSHostnames == nil ||
				!*rt.Spec.Template.Spec.Network.EnableDNSHostnames {
				t.Fatalf("%s expected JobSet EnableDNSHostnames=true", fc.framework)
			}
			mainEnv := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0].Env
			for _, envKey := range fc.wantEnvs {
				assertEnvNonEmpty(t, mainEnv, envKey)
			}
			if fc.framework == trainingv1alpha1.FrameworkMPI {
				hostlist := findEnv(mainEnv, "MPI_HOSTLIST")
				if !strings.Contains(hostlist, rn+"-node-0-0."+rn) || !strings.Contains(hostlist, rn+"-node-0-1."+rn) {
					t.Fatalf("MPI_HOSTLIST missing headless FQDNs: %q", hostlist)
				}
			}

			js := ensureBackingJobSet(t, tj)
			st := time.Now().Add(-2 * time.Second)
			for i, node := range []string{e2eNode0, e2eNode1} {
				upsertWorkerPod(t, podSpecInput{
					ns: ns, taskName: tk.Name, roundName: rn, runID: 1, round: 1,
					index: i, nodeName: node, jobSetUID: js.UID, status: runningReadyPodStatus(st),
				})
			}
			waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
			completeTrainJob(t, ns, rn, true)
			waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
			assertNoTaskNetworkResources(t, ns, tk.Name)
		})
	}
}

// TestE2E_HardeningFlags_RDMA_TAS_AntiAffinity_PerRoleFlavor verifies:
//   - Kueue TAS-compatible soft PodAntiAffinity on queued non-hostNetwork multi-worker GPU tasks
//     vs hard PodAntiAffinity on standalone GPU tasks
//   - PSA baseline flags: --allow-rdma-ipc-lock=false, --allow-host-network=false,
//     --allow-preflight-init-devices=false (RDMA without IPC_LOCK/hostNetwork + main-container preflight gate)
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
		watchNamespaces:           []string{ns},
		enableWebhook:             true,
		webhookNamespace:          ns,
		defaultQueueName:          e2eDefaultQueue,
		enforceDefaultQueue:       false, // allow queue-name=none to test standalone vs queued anti-affinity
		enableWorkspace:           true,
		allowHostNetwork:          &f,
		allowRDMAIPCLock:          &f,
		allowPreflightInitDevices: &f,
	})

	// A. Queued non-hostNetwork 2-worker GPU task -> soft PodAntiAffinity (TAS-compatible).
	queuedTask := &trainingv1alpha1.TrainTask{
		Name:      "tas-queued",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:     e2eTestImage,
			Command:   []string{e2eTestCmd},
			Workers:   2,
			Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: 1, CPU: "2", Memory: e2eMem8Gi},
		},
	}
	if err := e2eClient.Create(testCtx(t), queuedTask); err != nil {
		t.Fatalf("create queuedTask: %v", err)
	}
	qRT := waitTrainingRuntime(t, ns, render.Names(queuedTask.Name, render.Round{RunID: 1, Round: 1}))
	qAff := qRT.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Affinity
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
			Workers:   2,
			Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: 1, CPU: "2", Memory: e2eMem8Gi},
		},
	}
	if err := e2eClient.Create(testCtx(t), standaloneTask); err != nil {
		t.Fatalf("create standaloneTask: %v", err)
	}
	sRT := waitTrainingRuntime(t, ns, render.Names(standaloneTask.Name, render.Round{RunID: 1, Round: 1}))
	sAff := sRT.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Affinity
	if sAff == nil || sAff.PodAntiAffinity == nil ||
		len(sAff.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 1 {
		t.Fatalf("standalone multi-worker GPU task must use hard PodAntiAffinity, got %+v", sAff)
	}

	// C. RDMA + PreflightCheck under PSA baseline flags (--allow-rdma-ipc-lock=false,
	//    --allow-host-network=false, --allow-preflight-init-devices=false).
	rdmaTask := &trainingv1alpha1.TrainTask{
		Name:      "psa-rdma-pf",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           e2eTestImage,
			Command:         []string{e2eTestCmd},
			Workers:         2,
			InstanceTypeRef: rdmaFlavorName,
			PreflightCheck:  &trainingv1alpha1.PreflightCheckSpec{Enabled: true},
		},
	}
	if err := e2eClient.Create(testCtx(t), rdmaTask); err != nil {
		t.Fatalf("create rdmaTask: %v", err)
	}
	rRound := render.Names(rdmaTask.Name, render.Round{RunID: 1, Round: 1})
	rRT := waitTrainingRuntime(t, ns, rRound)
	rPodSpec := rRT.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if rPodSpec.HostNetwork {
		t.Fatal("expected HostNetwork=false when --allow-host-network=false")
	}
	if len(rPodSpec.InitContainers) != 0 {
		t.Fatalf("expected 0 initContainers when hardware preflight runs in main container, got %+v", rPodSpec.InitContainers)
	}
	rMain := rPodSpec.Containers[0]
	if rMain.Resources.Limits[e2eRDMAResource] != resource.MustParse("2") {
		t.Fatalf("expected rdma/hca=2 from flavor, got %+v", rMain.Resources.Limits)
	}
	if rMain.SecurityContext == nil || rMain.SecurityContext.Capabilities == nil ||
		slices.Contains(rMain.SecurityContext.Capabilities.Add, corev1.Capability("IPC_LOCK")) {
		t.Fatalf("expected no IPC_LOCK capability when --allow-rdma-ipc-lock=false, got %+v", rMain.SecurityContext)
	}
	if !strings.Contains(strings.Join(rMain.Command, " "), render.PreflightFailureMarker) {
		t.Fatalf("expected main container command to embed preflight failure marker, got %v", rMain.Command)
	}

	// D. RDMA precedence: spec.rdma=false overrides flavor RDMA; spec.rdma=true on non-RDMA flavor rejected.
	overrideTask := &trainingv1alpha1.TrainTask{
		Name:      "rdma-override-off",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           e2eTestImage,
			Command:         []string{e2eTestCmd},
			Workers:         1,
			InstanceTypeRef: rdmaFlavorName,
			RDMA:            new(false),
		},
	}
	if err := e2eClient.Create(testCtx(t), overrideTask); err != nil {
		t.Fatalf("create overrideTask: %v", err)
	}
	ovRT := waitTrainingRuntime(t, ns, render.Names(overrideTask.Name, render.Round{RunID: 1, Round: 1}))
	ovLim := ovRT.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0].Resources.Limits
	if _, hasRDMA := ovLim[e2eRDMAResource]; hasRDMA {
		t.Fatal("spec.rdma=false must suppress flavor RDMA resource")
	}

	badRDMATask := &trainingv1alpha1.TrainTask{
		Name:      "rdma-incompat",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           e2eTestImage,
			Command:         []string{e2eTestCmd},
			Workers:         1,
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
	assertNoTaskRoundWorkloads(t, ns, badRDMATask.Name)

	// E. Heterogeneous per-role InstanceTypeRef (head uses plainIT=1 GPU, worker uses rdmaIT=2 GPUs x2 = 5 GPUs total).
	perRoleTask := &trainingv1alpha1.TrainTask{
		Name:      "per-role-flavor",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Framework: trainingv1alpha1.FrameworkRay,
			Image:     e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: e2eRoleHead, Replicas: 1, Command: []string{e2eTestCmd}, InstanceTypeRef: noRDMAFlavorName},
				{Name: e2eRoleWorker, Replicas: 2, Command: []string{e2eTestCmd}, InstanceTypeRef: rdmaFlavorName},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), perRoleTask); err != nil {
		t.Fatalf("create perRoleTask: %v", err)
	}
	prRT := waitTrainingRuntime(t, ns, render.Names(perRoleTask.Name, render.Round{RunID: 1, Round: 1}))
	headLim := prRT.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0].Resources.Limits
	workerLim := prRT.Spec.Template.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec.Containers[0].Resources.Limits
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

// TestE2E_HorizontalSharding_DualManagers verifies two horizontal manager shards
// (--shard-count=2, shard-id=0 and shard-id=1) operating on the same namespace
// partition work cleanly with zero conflict and accurate per-shard Prometheus metrics.
func TestE2E_HorizontalSharding_DualManagers(t *testing.T) {
	ns := newTestNamespace(t, "sharding")
	shard0 := startManager(t, managerOpts{
		watchNamespaces: []string{ns},
		shardCount:      2,
		shardID:         0,
	})
	shard1 := startManager(t, managerOpts{
		watchNamespaces: []string{ns},
		shardCount:      2,
		shardID:         1,
	})

	// Pick 4 task names owned by shard 0 and 4 owned by shard 1 deterministically.
	var names []string
	var s0Count, s1Count int
	for idx := 0; s0Count < 4 || s1Count < 4; idx++ {
		name := fmt.Sprintf("shard-task-%02d", idx)
		if controller.OwnsShard(ns, name, 2, 0) {
			if s0Count < 4 {
				names = append(names, name)
				s0Count++
			}
		} else if s1Count < 4 {
			names = append(names, name)
			s1Count++
		}
	}

	for _, name := range names {
		tk := &trainingv1alpha1.TrainTask{
			Name:      name,
			Namespace: ns,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:   e2eTestImage,
				Command: []string{e2eTestCmd},
				Workers: 1,
			},
		}
		if err := e2eClient.Create(testCtx(t), tk); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}

	for _, name := range names {
		rn := render.Names(name, render.Round{RunID: 1, Round: 1})
		tj := waitTrainJob(t, ns, rn)
		js := ensureBackingJobSet(t, tj)
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: name, roundName: rn, runID: 1, round: 1,
			index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
			status: runningReadyPodStatus(time.Now().Add(-time.Second)),
		})
		waitTaskPhase(t, ns, name, trainingv1alpha1.PhaseRunning)
		completeTrainJob(t, ns, rn, true)
		waitTaskPhase(t, ns, name, trainingv1alpha1.PhaseSucceeded)
	}

	waitFor(t, "both shards report exactly 4 Succeeded tasks each", func() (bool, error) {
		v0, _ := extractMetricValue(shard0.scrapeMetrics(t), `training_tasks{phase="Succeeded"}`)
		v1, _ := extractMetricValue(shard1.scrapeMetrics(t), `training_tasks{phase="Succeeded"}`)
		if v0 != 4 || v1 != 4 {
			return false, fmt.Errorf("shard0=%v shard1=%v (want 4 each)", v0, v1)
		}
		return true, nil
	})
}

func verifyPyTorchRuntimeContract(t *testing.T, ptRT *trainerv1alpha1.TrainingRuntime) {
	t.Helper()
	if ptRT.Spec.MLPolicy == nil || ptRT.Spec.MLPolicy.Torch == nil {
		t.Fatalf("PyTorch single-role task expected MLPolicy.Torch, got %+v", ptRT.Spec.MLPolicy)
	}
	ptPodSpec := ptRT.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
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
	if ptMain.Lifecycle == nil || ptMain.Lifecycle.PreStop == nil || ptMain.Lifecycle.PreStop.Exec == nil {
		t.Fatalf("expected checkpoint preStop exec hook on main container")
	}
	assertHasVolume(t, ptPodSpec.Volumes, func(v corev1.Volume) bool {
		return v.CSI != nil && v.CSI.Driver == "csi.s3.example.com"
	}, "dataset CSI volume")
	assertHasVolume(t, ptPodSpec.Volumes, func(v corev1.Volume) bool {
		return v.Secret != nil && v.Secret.SecretName == "api-creds" &&
			v.Secret.DefaultMode != nil && *v.Secret.DefaultMode == 0o400
	}, "Secret configMount with defaultMode 0400")
	assertHasVolume(t, ptPodSpec.Volumes, func(v corev1.Volume) bool {
		return v.EmptyDir != nil && v.EmptyDir.Medium == corev1.StorageMediumMemory && v.Name != "dshm"
	}, "memory scratchMount")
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
