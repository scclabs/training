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
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

// TestE2E_Volumes_Checkpoint_PETEnv_Hostfile_SSH_And_MultiRole verifies:
//   - Unified spec.volumes[] (PVC, ConfigMap, Secret 0400, memory EmptyDir),
//     checkpoint preStop/grace, initContainers, podAnnotations, runtimeClassName
//   - Direct JobSet rendering with PET_* + JOBSET_DNS_SUBDOMAIN + headless DNS hostnames
//   - Multi-role JobSet rendering with composable hostfile + ssh (training-bootstrap + training-sshd),
//     native command+args, and per-role rendezvousScope.
func TestE2E_Volumes_Checkpoint_PETEnv_Hostfile_SSH_And_MultiRole(t *testing.T) {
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
			RuntimeClassName: "nvidia",
			PodAnnotations:   map[string]string{"custom.example.com/trace": "enabled"},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  2,
				Script:    e2eTestCmd,
				Resources: e2eRes("4", e2eMem16Gi, 1),
				Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9090, Expose: true}},
			}},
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
				Dir: "/checkpoints/run1",
			},
			PreStopCommand: "touch /checkpoints/run1/flush.ok",
			InitContainers: []trainingv1alpha1.InitContainerSpec{{
				Name:   "prep-data",
				Image:  e2eTestImage,
				Script: "echo preparing",
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), ptTask); err != nil {
		t.Fatalf("create PyTorch task: %v", err)
	}

	ptRound := roundName(ptTask, 1, 1)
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

	// 2. Multi-role JobSet with hostfile + ssh (MPI pattern) + native command+args + rendezvousScope.
	multiTask := &trainingv1alpha1.TrainTask{
		Name:      "multi-role-mpi",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			SuccessPolicy: &trainingv1alpha1.SuccessPolicySpec{
				Operator:    trainingv1alpha1.SuccessPolicyOperatorAll,
				TargetRoles: []string{e2eRoleHead},
			},
			Hostfile: &trainingv1alpha1.HostfileSpec{
				Format: trainingv1alpha1.HostfileFormatOpenMPI,
				Roles:  []string{e2eRoleWorker},
			},
			SSH: &trainingv1alpha1.SSHSpec{
				SecretName:  "mpi-ssh-key",
				Port:        2222,
				ServerRoles: []string{e2eRoleWorker},
				ClientRoles: []string{e2eRoleHead},
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:            e2eRoleHead,
					Replicas:        1,
					Command:         []string{"mpirun", "--hostfile", "/var/run/training/hostfile"},
					Args:            []string{"python", "train.py"},
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					Resources:       e2eRes("2", e2eMem8Gi, 0),
				},
				{
					Name:            e2eRoleWorker,
					Replicas:        2,
					Script:          "sleep infinity",
					RendezvousScope: trainingv1alpha1.RendezvousScopeRole,
					Resources:       e2eRes("2", e2eMem8Gi, 1),
				},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), multiTask); err != nil {
		t.Fatalf("create multi-role task: %v", err)
	}
	rn := roundName(multiTask, 1, 1)
	js := waitJobSet(t, ns, rn)
	if js.Spec.Network == nil || js.Spec.Network.EnableDNSHostnames == nil || !*js.Spec.Network.EnableDNSHostnames {
		t.Fatal("expected JobSet EnableDNSHostnames=true")
	}

	headPodSpec := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	var workerPodSpec corev1.PodSpec
	var foundWorker bool
	for i := range js.Spec.ReplicatedJobs {
		if js.Spec.ReplicatedJobs[i].Name == e2eRoleWorker {
			workerPodSpec = js.Spec.ReplicatedJobs[i].Template.Spec.Template.Spec
			foundWorker = true
			break
		}
	}
	if !foundWorker {
		t.Fatalf("worker replicatedJob missing from JobSet: %+v", js.Spec.ReplicatedJobs)
	}

	// Native command + args rendered without /bin/sh -c wrapping.
	if !slices.Equal(headPodSpec.Containers[0].Command, []string{"mpirun", "--hostfile", "/var/run/training/hostfile"}) ||
		!slices.Equal(headPodSpec.Containers[0].Args, []string{"python", "train.py"}) {
		t.Fatalf("expected direct native command+args on head, got cmd=%v args=%v",
			headPodSpec.Containers[0].Command, headPodSpec.Containers[0].Args)
	}
	// rendezvousScope=None omits MASTER_ADDR on head, while worker (Role scope) gets MASTER_ADDR & hostfile/ssh env.
	if findEnv(headPodSpec.Containers[0].Env, "MASTER_ADDR") != "" {
		t.Fatalf("head with rendezvousScope=None must not receive MASTER_ADDR")
	}
	assertEnvEquals(t, headPodSpec.Containers[0].Env, "TRAINING_HOSTFILE", naming.PlatformRuntimePath+"/hostfile")
	assertEnvEquals(t, headPodSpec.Containers[0].Env, "TRAINING_SSH_CONFIG", naming.PlatformRuntimePath+"/ssh/config")

	// training-bootstrap initContainer on both roles; script-based worker runs sshd in a
	// native sidecar (with TCP 2222 startupProbe) so the hardened main container keeps
	// dropped capabilities and mpirun inherits worker GPUs & memory.
	if !slices.ContainsFunc(headPodSpec.InitContainers, func(c corev1.Container) bool { return c.Name == naming.ReservedContainerBootstrap }) {
		t.Fatalf("head missing %s initContainer", naming.ReservedContainerBootstrap)
	}
	if slices.ContainsFunc(headPodSpec.InitContainers, func(c corev1.Container) bool { return c.Name == naming.ReservedContainerSSHD }) {
		t.Fatalf("head (clientRole only) must not run %s sidecar", naming.ReservedContainerSSHD)
	}
	var sshdSidecar *corev1.Container
	for i := range workerPodSpec.InitContainers {
		if workerPodSpec.InitContainers[i].Name == naming.ReservedContainerSSHD {
			sshdSidecar = &workerPodSpec.InitContainers[i]
			break
		}
	}
	if sshdSidecar == nil {
		t.Fatalf("script-based SSH server worker missing %s sidecar", naming.ReservedContainerSSHD)
	}
	if sshdSidecar.StartupProbe == nil || sshdSidecar.StartupProbe.TCPSocket == nil ||
		sshdSidecar.StartupProbe.TCPSocket.Port.IntVal != 2222 {
		t.Fatalf("script-based SSH server worker sidecar missing TCP 2222 startupProbe: %+v", sshdSidecar.StartupProbe)
	}

	workerEnv := workerPodSpec.Containers[0].Env
	for _, envKey := range []string{
		e2eEnvLeaderAddr, e2eEnvTotalWorkers, "JOBSET_DNS_SUBDOMAIN",
		"ROLE_NAME", "ROLE_REPLICAS", "HEAD_REPLICAS", "WORKER_REPLICAS", "MASTER_ADDR",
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

// TestE2E_BuiltinSSH_AutoSecret_And_PolicyToggle verifies:
//   - Built-in pure-Go runtime SSH injection (--runtime-image) wraps worker command/script with run-with-sshd
//   - Omitting spec.ssh.secretName automatically creates an immutable Ed25519 Secret owned by TrainTask
//   - Disabling --auto-ssh-secret causes the admission webhook to reject empty spec.ssh.secretName.
func TestE2E_BuiltinSSH_AutoSecret_And_PolicyToggle(t *testing.T) {
	ns := newTestNamespace(t, "builtin-ssh")
	const testRuntimeImg = "ghcr.io/scclabs/training:e2e-runtime"

	startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
		runtimeImage:     testRuntimeImg,
	})

	autoTask := &trainingv1alpha1.TrainTask{
		Name:      "auto-ssh-mpi",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: "busybox:1.36",
			Hostfile: &trainingv1alpha1.HostfileSpec{
				Format: trainingv1alpha1.HostfileFormatOpenMPI,
				Roles:  []string{e2eRoleWorker},
			},
			SSH: &trainingv1alpha1.SSHSpec{
				ServerRoles: []string{e2eRoleWorker},
				ClientRoles: []string{e2eRoleHead},
			},
			SuccessPolicy: &trainingv1alpha1.SuccessPolicySpec{
				Operator:    trainingv1alpha1.SuccessPolicyOperatorAll,
				TargetRoles: []string{e2eRoleHead},
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:            e2eRoleHead,
					Replicas:        1,
					Script:          `ssh -n "${WORKER_HOST}" hostname`,
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					DependsOn:       []trainingv1alpha1.RoleDependencySpec{{Role: e2eRoleWorker, Status: trainingv1alpha1.RoleDependencyReady}},
					Resources:       e2eRes("1", "1Gi", 0),
				},
				{
					Name:      e2eRoleWorker,
					Replicas:  2,
					Command:   []string{"/bin/sleep", "300"},
					Resources: e2eRes("1", "1Gi", 0),
				},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), autoTask); err != nil {
		t.Fatalf("create auto-ssh TrainTask: %v", err)
	}

	rn := roundName(autoTask, 1, 1)
	js := waitJobSet(t, ns, rn)

	wantSecret := naming.AutoSSHSecretName(autoTask.Name, string(autoTask.UID))
	var sec corev1.Secret
	if err := e2eClient.Get(testCtx(t), client.ObjectKey{Namespace: ns, Name: wantSecret}, &sec); err != nil {
		t.Fatalf("expected auto-generated SSH Secret %q: %v", wantSecret, err)
	}
	if sec.Immutable == nil || !*sec.Immutable {
		t.Fatalf("auto SSH Secret must be immutable")
	}
	if len(sec.Data["id_rsa"]) == 0 || len(sec.Data["id_ed25519"]) == 0 || len(sec.Data["authorized_keys"]) == 0 {
		t.Fatalf("auto SSH Secret missing expected key data keys: %v", sec.Data)
	}
	if len(sec.OwnerReferences) != 1 || sec.OwnerReferences[0].UID != autoTask.UID {
		t.Fatalf("auto SSH Secret missing TrainTask OwnerReference: %+v", sec.OwnerReferences)
	}

	var workerPodSpec corev1.PodSpec
	var foundWorker bool
	for i := range js.Spec.ReplicatedJobs {
		if js.Spec.ReplicatedJobs[i].Name == e2eRoleWorker {
			workerPodSpec = js.Spec.ReplicatedJobs[i].Template.Spec.Template.Spec
			foundWorker = true
			break
		}
	}
	if !foundWorker {
		t.Fatalf("worker replicatedJob missing from JobSet: %+v", js.Spec.ReplicatedJobs)
	}
	if len(workerPodSpec.InitContainers) != 1 ||
		workerPodSpec.InitContainers[0].Name != naming.ReservedContainerBootstrap ||
		workerPodSpec.InitContainers[0].Image != testRuntimeImg {
		t.Fatalf("expected pure-Go training-bootstrap using runtimeImage %q, got %+v",
			testRuntimeImg, workerPodSpec.InitContainers)
	}
	workerCmd := workerPodSpec.Containers[0].Command
	if len(workerCmd) < 4 || workerCmd[0] != "/var/run/training/bin/training-runtime" || workerCmd[1] != "run-with-sshd" {
		t.Fatalf("expected worker wrapped with pure-Go run-with-sshd, got %v", workerCmd)
	}
	if len(workerPodSpec.Containers[0].SecurityContext.Capabilities.Add) != 0 {
		t.Fatalf("pure-Go run-with-sshd must require zero Linux capabilities, got %+v", workerPodSpec.Containers[0].SecurityContext)
	}
	assertHasVolume(t, workerPodSpec.Volumes, func(v corev1.Volume) bool {
		return v.Name == naming.SSHKeyVolumeName && v.Secret != nil &&
			v.Secret.SecretName == wantSecret && v.Secret.DefaultMode != nil && *v.Secret.DefaultMode == 0o444
	}, "auto SSH Secret volume mounted 0444")

	// Second isolated namespace with --auto-ssh-secret=false rejects missing spec.ssh.secretName at webhook.
	nsStrict := newTestNamespace(t, "no-auto-ssh")
	disabled := false
	startManager(t, managerOpts{
		watchNamespaces:  []string{nsStrict},
		enableWebhook:    true,
		webhookNamespace: nsStrict,
		autoSSHSecret:    &disabled,
	})
	strictTask := autoTask.DeepCopy()
	strictTask.Name = "strict-ssh-rejected"
	strictTask.Namespace = nsStrict
	strictTask.ResourceVersion = ""
	strictTask.UID = ""
	if err := e2eClient.Create(testCtx(t), strictTask); err == nil {
		t.Fatal("expected webhook to reject empty spec.ssh.secretName when --auto-ssh-secret=false")
	}
}

// TestE2E_HardeningFlags_RDMA_TAS_SpreadPolicy_And_PerRoleResources verifies:
//   - Kueue TAS annotations + SpreadPolicy (Preferred/Required/None) on queued vs standalone tasks
//   - PSA baseline flags: --allow-rdma-ipc-lock=false, --allow-host-network=false
//   - Per-role native resources & RDMA override precedence (role.rdma=false suppresses RDMA).
func TestE2E_HardeningFlags_RDMA_TAS_SpreadPolicy_And_PerRoleResources(t *testing.T) {
	ns := newTestNamespace(t, "hardening")

	f := false
	rdmaTwo := 2
	startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableWebhook:       true,
		webhookNamespace:    ns,
		defaultQueueName:    e2eDefaultQueue,
		enforceDefaultQueue: false, // allow queue-name=none to test standalone vs queued TAS/spread
		rdmaResourceName:    e2eRDMAResource,
		rdmaPerWorker:       &rdmaTwo,
		allowHostNetwork:    &f,
		allowRDMAIPCLock:    &f,
	})

	// A. Queued 2-worker GPU task with topology.preferred -> Kueue TAS annotation + soft PodAntiAffinity.
	queuedTask := &trainingv1alpha1.TrainTask{
		Name:      "tas-queued",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:    e2eTestImage,
			Topology: &trainingv1alpha1.TopologySpec{Preferred: "topology.kubernetes.io/rack"},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  2,
				Script:    e2eTestCmd,
				Resources: e2eRes("2", e2eMem8Gi, 1),
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), queuedTask); err != nil {
		t.Fatalf("create queuedTask: %v", err)
	}
	qJS := waitJobSet(t, ns, roundName(queuedTask, 1, 1))
	qPodTmpl := qJS.Spec.ReplicatedJobs[0].Template.Spec.Template
	if qPodTmpl.Annotations[render.KueuePreferredTopologyAnnotation] != "topology.kubernetes.io/rack" {
		t.Fatalf("expected Kueue preferred topology annotation, got %+v", qPodTmpl.Annotations)
	}
	qAff := qPodTmpl.Spec.Affinity
	if qAff == nil || qAff.PodAntiAffinity == nil ||
		len(qAff.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution) != 1 ||
		len(qAff.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 0 {
		t.Fatalf("default spreadPolicy=Preferred must use soft PodAntiAffinity, got %+v", qAff)
	}

	// B. Standalone (queue-name=none) 2-worker GPU task with spreadPolicy=Required -> hard PodAntiAffinity.
	standaloneTask := &trainingv1alpha1.TrainTask{
		Name:      "standalone-hard",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:         e2eRoleWorker,
				Replicas:     2,
				Script:       e2eTestCmd,
				SpreadPolicy: trainingv1alpha1.SpreadPolicyRequired,
				Resources:    e2eRes("2", e2eMem8Gi, 1),
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), standaloneTask); err != nil {
		t.Fatalf("create standaloneTask: %v", err)
	}
	sJS := waitJobSet(t, ns, roundName(standaloneTask, 1, 1))
	sAff := sJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Affinity
	if sAff == nil || sAff.PodAntiAffinity == nil ||
		len(sAff.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 1 {
		t.Fatalf("spreadPolicy=Required must use hard PodAntiAffinity, got %+v", sAff)
	}

	// C. RDMA under PSA baseline flags (--allow-rdma-ipc-lock=false, --allow-host-network=false).
	rdmaTask := &trainingv1alpha1.TrainTask{
		Name:      "psa-rdma",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			RDMA:  new(true),
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  2,
				Script:    e2eTestCmd,
				Resources: e2eRes("8", "32Gi", 2),
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), rdmaTask); err != nil {
		t.Fatalf("create rdmaTask: %v", err)
	}
	rJS := waitJobSet(t, ns, roundName(rdmaTask, 1, 1))
	rPodSpec := rJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if rPodSpec.HostNetwork {
		t.Fatal("expected HostNetwork=false when --allow-host-network=false")
	}
	rMain := rPodSpec.Containers[0]
	if rMain.Resources.Limits[e2eRDMAResource] != resource.MustParse("2") {
		t.Fatalf("expected rdma/hca=2, got %+v", rMain.Resources.Limits)
	}
	if rMain.SecurityContext == nil || rMain.SecurityContext.Capabilities == nil ||
		slices.Contains(rMain.SecurityContext.Capabilities.Add, corev1.Capability("IPC_LOCK")) {
		t.Fatalf("expected no IPC_LOCK capability when --allow-rdma-ipc-lock=false, got %+v", rMain.SecurityContext)
	}

	// D. Heterogeneous per-role native resources + per-role RDMA override (head=1 GPU rdma=false, worker=2 GPUs x2 rdma=true => 5 GPUs).
	perRoleTask := &trainingv1alpha1.TrainTask{
		Name:      "per-role-resources",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			RDMA:  new(true),
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      e2eRoleHead,
					Replicas:  1,
					Script:    e2eTestCmd,
					RDMA:      new(false),
					Resources: e2eRes("4", e2eMem16Gi, 1),
				},
				{
					Name:      e2eRoleWorker,
					Replicas:  2,
					Script:    e2eTestCmd,
					Resources: e2eRes("8", "32Gi", 2),
				},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), perRoleTask); err != nil {
		t.Fatalf("create perRoleTask: %v", err)
	}
	prJS := waitJobSet(t, ns, roundName(perRoleTask, 1, 1))
	headLim := prJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0].Resources.Limits
	workerLim := prJS.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec.Containers[0].Resources.Limits
	if headLim[render.GPUKey] != resource.MustParse("1") || workerLim[render.GPUKey] != resource.MustParse("2") ||
		workerLim[e2eRDMAResource] != resource.MustParse("2") {
		t.Fatalf("unexpected per-role limits: head=%+v worker=%+v", headLim, workerLim)
	}
	if _, hasRDMA := headLim[e2eRDMAResource]; hasRDMA {
		t.Fatalf("role.rdma=false must suppress RDMA on head role, got %+v", headLim)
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
