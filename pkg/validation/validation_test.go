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

package validation

import (
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

const (
	testBusyboxImg    = "busybox:1.36"
	testDataMount     = "/data"
	testScratchMount  = "/scratch"
	testCfgName       = "cfg"
	testRoleWorker    = "worker"
	testCmdSleep      = "sleep"
	testValTrue       = "true"
	testInstTypeLbl   = "workspace.scclabs.dev/instance-type"
	testQueueOndemand = "ondemand"
)

func baseTask() *trainingv1alpha1.TrainTask {
	return &trainingv1alpha1.TrainTask{
		Name:      "task-a",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "pytorch/pytorch:2.4",
			Command: []string{"torchrun", "train.py"},
			RunID:   1,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     testRoleWorker,
				Replicas: 1,
			}},
		},
	}
}

func TestCrossContainerExposedPortCollisionsB05(t *testing.T) {
	tk := baseTask()
	tk.Spec.Roles[0].Ports = []trainingv1alpha1.ContainerPortSpec{{Name: "ui", ContainerPort: 6006, Expose: true}}
	tk.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "tb", Image: testBusyboxImg, Command: []string{testCmdSleep, "10"},
		Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
	}}
	if errs := ValidateTrainTaskCreate(tk, Options{}); len(errs) == 0 {
		t.Fatal("B05: exposed port number collision between main and sidecar must be rejected")
	}

	tk2 := baseTask()
	tk2.Spec.Roles[0].Ports = []trainingv1alpha1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9090, Expose: true}}
	tk2.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "exp", Image: testBusyboxImg, Command: []string{testCmdSleep, "10"},
		Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9091, Expose: true}},
	}}
	if errs := ValidateTrainTaskCreate(tk2, Options{}); len(errs) == 0 {
		t.Fatal("B05: exposed port name collision between main and sidecar must be rejected")
	}

	tk3 := baseTask()
	tk3.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{
			Name: "head", Replicas: 1, Command: []string{"ray", "start", "--head"},
			Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "dash", ContainerPort: 8265, Expose: true}},
		},
		{Name: testRoleWorker, Replicas: 2, Command: []string{"ray", "start"}},
	}
	tk3.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "tb", Image: testBusyboxImg, Command: []string{testCmdSleep, "10"},
		Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
	}}
	if errs := ValidateTrainTaskCreate(tk3, Options{}); len(errs) != 0 {
		t.Fatalf("distinct exposed ports rejected: %v", errs)
	}
}

func TestValidateCommandArgsScriptAndVolumesByRole(t *testing.T) {
	// Args-only reusing image ENTRYPOINT is valid.
	tk := baseTask()
	tk.Spec.Command = nil
	tk.Spec.Roles[0].Args = []string{"--model", "llama"}
	if errs := ValidateTrainTaskCreate(tk, Options{}); len(errs) != 0 {
		t.Fatalf("args-only role rejected: %v", errs)
	}

	// Script + args mutually exclusive.
	badExec := baseTask()
	badExec.Spec.Command = nil
	badExec.Spec.Script = "echo hi"
	badExec.Spec.Args = []string{"--flag"}
	if errs := ValidateTrainTaskCreate(badExec, Options{}); len(errs) == 0 {
		t.Fatal("expected error when both script and args are set")
	}

	// Disjoint role volumes may share the same mountPath; overlapping roles may not.
	volTask := baseTask()
	volTask.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{Name: "actor", Replicas: 2},
		{Name: "sandbox", Replicas: 4},
	}
	volTask.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
		{
			Name: "actor-data", MountPath: testDataMount, Roles: []string{"actor"},
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-a"},
		},
		{
			Name: "sandbox-data", MountPath: testDataMount, Roles: []string{"sandbox"},
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-b"},
		},
	}
	if errs := ValidateTrainTaskCreate(volTask, Options{}); len(errs) != 0 {
		t.Fatalf("disjoint role volumes on same mountPath rejected: %v", errs)
	}

	volTask.Spec.Volumes[1].Roles = nil
	if errs := ValidateTrainTaskCreate(volTask, Options{}); len(errs) == 0 {
		t.Fatal("overlapping role volumes on same mountPath must be rejected")
	}

	// Nested sub-mounts within the same role scope are valid in Kubernetes (e.g. /data and /data/sub).
	nestedVol := baseTask()
	nestedVol.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
		{Name: "work", MountPath: "/tmp/work", EmptyDir: &corev1.EmptyDirVolumeSource{}},
		{Name: "sub", MountPath: "/tmp/work/sub", EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
	if errs := ValidateTrainTaskCreate(nestedVol, Options{}); len(errs) != 0 {
		t.Fatalf("nested sub-mount within same role scope rejected: %v", errs)
	}

	// Reserved volume / mount paths / container names rejected.
	badVol := baseTask()
	badVol.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name: "training-runtime", MountPath: testScratchMount, EmptyDir: &corev1.EmptyDirVolumeSource{},
	}}
	if errs := ValidateTrainTaskCreate(badVol, Options{}); len(errs) == 0 {
		t.Fatal("reserved volume name training-runtime must be rejected")
	}
	badMount := baseTask()
	badMount.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name: "rt", MountPath: "/var/run/training/sub", EmptyDir: &corev1.EmptyDirVolumeSource{},
	}}
	if errs := ValidateTrainTaskCreate(badMount, Options{}); len(errs) == 0 {
		t.Fatal("reserved path /var/run/training must be rejected")
	}
	badInit := baseTask()
	badInit.Spec.InitContainers = []trainingv1alpha1.InitContainerSpec{{
		Name: "training-bootstrap", Image: testBusyboxImg, Command: []string{testValTrue},
	}}
	if errs := ValidateTrainTaskCreate(badInit, Options{}); len(errs) == 0 {
		t.Fatal("reserved initContainer name training-bootstrap must be rejected")
	}
	badSidecar := baseTask()
	badSidecar.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "training-sshd", Image: testBusyboxImg, Command: []string{testValTrue},
	}}
	if errs := ValidateTrainTaskCreate(badSidecar, Options{}); len(errs) == 0 {
		t.Fatal("reserved sidecar name training-sshd must be rejected")
	}
}

func TestValidateResourceListPodLabelsSpreadAndScheduling(t *testing.T) {
	// Valid multi-vendor GPU + explicit RDMA + object storage checkpoint + scheduling/identity.
	ok := baseTask()
	ok.Spec.SchedulerName = "volcano"
	ok.Spec.PriorityClassName = "high-priority"
	ok.Spec.SecurityContext = &trainingv1alpha1.PodSecurityContextSpec{
		RunAsUser:  new(int64(1000)),
		RunAsGroup: new(int64(1000)),
		FSGroup:    new(int64(1000)),
	}
	ok.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: "s3://bucket/checkpoints/run1"}
	ok.Spec.Roles[0].Resources = resList("cpu", "32", "memory", "256Gi", "amd.com/gpu", "8", "rdma/roce_gdr", "2")
	ok.Spec.Roles[0].PodLabels = map[string]string{testInstTypeLbl: "gpu-mi300x-8x"}
	ok.Spec.Roles[0].PodAnnotations = map[string]string{"k8s.v1.cni.cncf.io/networks": "roce"}
	if errs := ValidateTrainTaskCreate(ok, Options{AllowHostNetwork: true}); len(errs) != 0 {
		t.Fatalf("expected valid spec, got %v", errs)
	}

	// Hugepages rejected.
	badHP := baseTask()
	badHP.Spec.Roles[0].Resources = resList("hugepages-2Mi", "2Gi")
	if errs := ValidateTrainTaskCreate(badHP, Options{}); len(errs) == 0 {
		t.Fatal("hugepages-* must be rejected")
	}

	// Two accelerator types in one role rejected.
	dualGPU := baseTask()
	dualGPU.Spec.Roles[0].Resources = resList("nvidia.com/gpu", "4", "amd.com/gpu", "4")
	if errs := ValidateTrainTaskCreate(dualGPU, Options{}); len(errs) == 0 {
		t.Fatal("dual accelerator resources in one role must be rejected")
	}

	// Fractional GPU rejected.
	fracGPU := baseTask()
	fracGPU.Spec.Roles[0].Resources = resList("nvidia.com/gpu", "500m")
	if errs := ValidateTrainTaskCreate(fracGPU, Options{}); len(errs) == 0 {
		t.Fatal("fractional GPU must be rejected")
	}

	// Explicit RDMA resource with rdma=false rejected.
	badRDMA := baseTask()
	badRDMA.Spec.Roles[0].RDMA = new(false)
	badRDMA.Spec.Roles[0].Resources = resList("rdma/hca", "1")
	if errs := ValidateTrainTaskCreate(badRDMA, Options{}); len(errs) == 0 {
		t.Fatal("explicit RDMA resource with rdma=false must be rejected")
	}

	// hostNetwork RDMA + spreadPolicy=None rejected.
	badSpread := baseTask()
	badSpread.Spec.Roles[0].RDMA = new(true)
	badSpread.Spec.Roles[0].SpreadPolicy = trainingv1alpha1.SpreadPolicyNone
	if errs := ValidateTrainTaskCreate(badSpread, Options{AllowHostNetwork: true}); len(errs) == 0 {
		t.Fatal("hostNetwork RDMA + spreadPolicy=None must be rejected")
	}
	if errs := ValidateTrainTaskCreate(badSpread, Options{AllowHostNetwork: false}); len(errs) != 0 {
		t.Fatalf("non-hostNetwork RDMA + spreadPolicy=None should be allowed, got %v", errs)
	}

	// Sidecar requesting GPU rejected.
	gpuSidecar := baseTask()
	gpuSidecar.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "s", Image: testBusyboxImg, Command: []string{testValTrue},
		Resources: resList("nvidia.com/gpu", "1"),
	}}
	if errs := ValidateTrainTaskCreate(gpuSidecar, Options{}); len(errs) == 0 {
		t.Fatal("sidecar requesting GPU must be rejected")
	}

	// Reserved podLabels prefix rejected.
	badLabel := baseTask()
	badLabel.Spec.Roles[0].PodLabels = map[string]string{"jobset.sigs.k8s.io/foo": "bar"}
	if errs := ValidateTrainTaskCreate(badLabel, Options{}); len(errs) == 0 {
		t.Fatal("reserved jobset.sigs.k8s.io/ podLabel must be rejected")
	}

	// Digit-starting metadata.name rejected (DNS-1035).
	digitName := baseTask()
	digitName.Name = "123-task"
	if errs := ValidateTrainTaskCreate(digitName, Options{}); len(errs) == 0 {
		t.Fatal("digit-starting metadata.name must be rejected")
	}
}

func TestValidateDependsOnDAGReadyCheckRendezvousAndHostfileSSH(t *testing.T) {
	// 3-role cycle rejected by Kahn DAG detector.
	cyc := baseTask()
	cyc.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{
			Name: "a", Replicas: 1,
			DependsOn: []trainingv1alpha1.RoleDependencySpec{{Role: "c", Status: trainingv1alpha1.RoleDependencyReady}},
		},
		{
			Name: "b", Replicas: 1,
			DependsOn: []trainingv1alpha1.RoleDependencySpec{{Role: "a", Status: trainingv1alpha1.RoleDependencyReady}},
		},
		{
			Name: "c", Replicas: 1,
			DependsOn: []trainingv1alpha1.RoleDependencySpec{{Role: "b", Status: trainingv1alpha1.RoleDependencyComplete}},
		},
	}
	if errs := ValidateTrainTaskCreate(cyc, Options{}); len(errs) == 0 {
		t.Fatal("3-role dependency cycle must be rejected")
	}

	// Topology 3-way mutual exclusion.
	badTopo := baseTask()
	badTopo.Spec.Roles[0].Topology = &trainingv1alpha1.TopologySpec{Required: "rack", Unconstrained: true}
	if errs := ValidateTrainTaskCreate(badTopo, Options{}); len(errs) == 0 {
		t.Fatal("topology.required + unconstrained must be rejected")
	}

	// maxPodFailures requires restartPolicy=Pod.
	badMaxFail := baseTask()
	badMaxFail.Spec.Roles[0].MaxPodFailures = new(int32(5))
	if errs := ValidateTrainTaskCreate(badMaxFail, Options{}); len(errs) == 0 {
		t.Fatal("maxPodFailures without restartPolicy=Pod must be rejected")
	}

	// rendezvousScope=None allows user MASTER_ADDR/PET_*, while TASK_ID remains forbidden.
	noneScope := baseTask()
	noneScope.Spec.Roles[0].RendezvousScope = trainingv1alpha1.RendezvousScopeNone
	noneScope.Spec.Roles[0].Env = []corev1.EnvVar{
		{Name: "MASTER_ADDR", Value: "custom-master"},
		{Name: "PET_CUSTOM", Value: "ok"},
	}
	if errs := ValidateTrainTaskCreate(noneScope, Options{}); len(errs) != 0 {
		t.Fatalf("rendezvousScope=None should allow MASTER_ADDR/PET_*, got %v", errs)
	}
	noneScope.Spec.Roles[0].Env = append(noneScope.Spec.Roles[0].Env, corev1.EnvVar{Name: "TASK_ID", Value: "evil"})
	if errs := ValidateTrainTaskCreate(noneScope, Options{}); len(errs) == 0 {
		t.Fatal("TASK_ID must remain forbidden even with rendezvousScope=None")
	}

	// Valid readyCheck + hostfile + ssh + fastFailExitCodes + startupTimeoutSeconds.
	full := baseTask()
	full.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{
			Name: testRoleWorker, Replicas: 2, Slots: new(int32(8)),
			ReadyCheck: &trainingv1alpha1.ReadyCheckSpec{TCPSocket: &trainingv1alpha1.TCPSocketProbeSpec{Port: 8080}},
		},
		{
			Name: "launcher", Replicas: 1, RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
			DependsOn: []trainingv1alpha1.RoleDependencySpec{
				{Role: testRoleWorker, Status: trainingv1alpha1.RoleDependencyReady},
			},
		},
	}
	full.Spec.Hostfile = &trainingv1alpha1.HostfileSpec{
		Format: trainingv1alpha1.HostfileFormatOpenMPI,
		Roles:  []string{testRoleWorker},
	}
	full.Spec.SSH = &trainingv1alpha1.SSHSpec{
		SecretName:  "mpi-keys",
		Port:        2222,
		ServerRoles: []string{testRoleWorker},
	}
	full.Spec.FaultTolerance.FastFailExitCodes = []int32{2, 127}
	full.Spec.FaultTolerance.StartupTimeoutSeconds = new(int64(1800))
	if errs := ValidateTrainTaskCreate(full, Options{}); len(errs) != 0 {
		t.Fatalf("valid full mechanism spec rejected: %v", errs)
	}

	// Local checkpoint without writable PVC produces warning, not error.
	warnTask := baseTask()
	warnTask.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: "/checkpoints/run1"}
	if errs := ValidateTrainTaskCreate(warnTask, Options{}); len(errs) != 0 {
		t.Fatalf("local checkpoint without PVC should warn, not fail: %v", errs)
	}
	if w := CollectWarnings(warnTask); len(w) == 0 {
		t.Fatal("expected warning for local checkpoint without writable PVC")
	}

	// DevBox volume validation sanity (Memory emptyDir requires sizeLimit).
	memLim := resource.MustParse("2Gi")
	volOK := baseTask()
	volOK.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name: "tmp-mem", MountPath: testScratchMount,
		EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory, SizeLimit: &memLim},
	}}
	if errs := ValidateTrainTaskCreate(volOK, Options{}); len(errs) != 0 {
		t.Fatalf("valid Memory emptyDir rejected: %v", errs)
	}
	volOK.Spec.Volumes[0].EmptyDir.SizeLimit = nil
	if errs := ValidateTrainTaskCreate(volOK, Options{}); len(errs) == 0 {
		t.Fatal("Memory emptyDir without sizeLimit must be rejected")
	}
}

func TestHardeningValidationRegressions(t *testing.T) {
	// E2: Cross-role exposed Service suffix collision ("worker" All vs "worker-all" Leader).
	svcCollide := baseTask()
	svcCollide.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{
			Name: testRoleWorker, Replicas: 1,
			Ports: []trainingv1alpha1.ContainerPortSpec{{
				Name: "http", ContainerPort: 8080, Expose: true, ExposeTarget: trainingv1alpha1.PortExposeTargetAll,
			}},
		},
		{
			Name: "worker-all", Replicas: 1,
			Ports: []trainingv1alpha1.ContainerPortSpec{{
				Name: "api", ContainerPort: 8081, Expose: true, ExposeTarget: trainingv1alpha1.PortExposeTargetLeader,
			}},
		},
	}
	if errs := ValidateTrainTaskCreate(svcCollide, Options{}); len(errs) == 0 {
		t.Fatal("expected cross-role exposed Service suffix collision to be rejected")
	}

	// E2: Port name > 15 chars rejected.
	longPort := baseTask()
	longPort.Spec.Roles[0].Ports = []trainingv1alpha1.ContainerPortSpec{{
		Name: "port-name-too-long-16", ContainerPort: 8080,
	}}
	if errs := ValidateTrainTaskCreate(longPort, Options{}); len(errs) == 0 {
		t.Fatal("expected port name > 15 chars to be rejected")
	}

	// E5: Role-aware checkpointCoveredByWritablePVC warns when PVC only mounts on non-leader role.
	rolePVC := baseTask()
	rolePVC.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{Name: "head", Replicas: 1},
		{Name: testRoleWorker, Replicas: 1},
	}
	rolePVC.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: "/ckpt/run1"}
	rolePVC.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name: "ckpt", MountPath: "/ckpt", Roles: []string{testRoleWorker},
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "ckpt-pvc"},
	}}
	if warns := CollectWarnings(rolePVC); len(warns) == 0 {
		t.Fatal("expected warning when checkpoint PVC is not mounted on all roles / leader role")
	}

	// MIG accelerator resource recognition.
	if !IsAcceleratorResourceName("nvidia.com/mig-1g.5gb", nil) {
		t.Fatal("expected nvidia.com/mig-1g.5gb to be recognized as an accelerator resource")
	}

	// SSH filename traversal rejected.
	badSSH := baseTask()
	badSSH.Spec.SSH = &trainingv1alpha1.SSHSpec{
		SecretName:     "ssh-sec",
		PrivateKeyFile: "../id_rsa",
		ServerRoles:    []string{testRoleWorker},
	}
	if errs := ValidateTrainTaskCreate(badSSH, Options{}); len(errs) == 0 {
		t.Fatal("expected SSH key file path traversal to be rejected")
	}

	// Auto-generated SSH secret (secretName omitted) allowed by default, rejected when disabled.
	autoSSH := baseTask()
	autoSSH.Spec.SSH = &trainingv1alpha1.SSHSpec{
		ServerRoles: []string{testRoleWorker},
	}
	if errs := ValidateTrainTaskCreate(autoSSH, Options{}); len(errs) != 0 {
		t.Fatalf("expected auto-generated SSH secret (empty secretName) to be allowed by default, got %v", errs)
	}
	if errs := ValidateTrainTaskCreate(autoSSH, Options{DisableAutoSSHSecret: true}); len(errs) == 0 {
		t.Fatal("expected empty spec.ssh.secretName to be rejected when DisableAutoSSHSecret is true")
	}
	autoSSHCustomKey := baseTask()
	autoSSHCustomKey.Spec.SSH = &trainingv1alpha1.SSHSpec{
		ServerRoles:    []string{testRoleWorker},
		PrivateKeyFile: "custom_key",
	}
	if errs := ValidateTrainTaskCreate(autoSSHCustomKey, Options{}); len(errs) == 0 {
		t.Fatal("expected custom privateKeyFile with auto-generated SSH secret to be rejected")
	}

	// spec.env MASTER_ADDR allowed when all roles set rendezvousScope=None.
	rdzvNone := baseTask()
	rdzvNone.Spec.Roles[0].RendezvousScope = trainingv1alpha1.RendezvousScopeNone
	rdzvNone.Spec.Env = []corev1.EnvVar{{Name: "MASTER_ADDR", Value: "custom.svc"}}
	if errs := ValidateTrainTaskCreate(rdzvNone, Options{}); len(errs) != 0 {
		t.Fatalf("expected MASTER_ADDR in spec.env allowed when all roles set rendezvousScope=None, got %v", errs)
	}

	// Kueue TAS + spreadPolicy=Required warning on multi-replica queued roles.
	hasTASWarning := func(warns []string) bool {
		return slices.ContainsFunc(warns, func(w string) bool {
			return strings.Contains(w, "spreadPolicy=Required") && strings.Contains(w, "TAS")
		})
	}
	tasWarn := baseTask()
	tasWarn.Labels = map[string]string{QueueNameLabel: testQueueOndemand}
	tasWarn.Spec.SpreadPolicy = trainingv1alpha1.SpreadPolicyRequired
	tasWarn.Spec.Roles[0].Replicas = 2
	if warns := CollectWarnings(tasWarn); !hasTASWarning(warns) {
		t.Fatalf("expected Kueue TAS spreadPolicy=Required warning, got %v", warns)
	}

	// DefaultQueueName triggers TAS warning when queue label is omitted, but queue-name=none suppresses it.
	tasDefaultQ := baseTask()
	tasDefaultQ.Spec.Roles[0].Replicas = 2
	tasDefaultQ.Spec.Roles[0].SpreadPolicy = trainingv1alpha1.SpreadPolicyRequired
	if w := CollectWarnings(tasDefaultQ, Options{DefaultQueueName: testQueueOndemand}); !hasTASWarning(w) {
		t.Fatalf("expected TAS warning when DefaultQueueName is active, got %v", w)
	}
	if w := CollectWarnings(tasDefaultQ); hasTASWarning(w) {
		t.Fatalf("expected no TAS warning on standalone task without queue, got %v", w)
	}
	tasOptOut := tasDefaultQ.DeepCopy()
	tasOptOut.Labels = map[string]string{QueueNameLabel: NoQueue}
	if w := CollectWarnings(tasOptOut, Options{DefaultQueueName: testQueueOndemand}); hasTASWarning(w) {
		t.Fatalf("expected no TAS warning when queue-name=none, got %v", w)
	}

	// Single replica or default Preferred spreadPolicy produces no TAS warning.
	tasSingle := tasWarn.DeepCopy()
	tasSingle.Spec.Roles[0].Replicas = 1
	if w := CollectWarnings(tasSingle); hasTASWarning(w) {
		t.Fatalf("expected no TAS warning for replicas=1, got %v", w)
	}
	tasPreferred := tasWarn.DeepCopy()
	tasPreferred.Spec.SpreadPolicy = trainingv1alpha1.SpreadPolicyPreferred
	if w := CollectWarnings(tasPreferred); hasTASWarning(w) {
		t.Fatalf("expected no TAS warning for spreadPolicy=Preferred, got %v", w)
	}
}

func TestDeepReviewValidationRegressions(t *testing.T) {
	// 1. metadata.name > 63 chars rejected; 63 chars allowed.
	longName := baseTask()
	longName.Name = "a" + strings.Repeat("b", 63)
	if errs := ValidateTrainTaskCreate(longName, Options{}); len(errs) == 0 {
		t.Fatal("expected 64-char metadata.name to be rejected")
	}
	longName.Name = "a" + strings.Repeat("b", 62)
	if errs := ValidateTrainTaskCreate(longName, Options{}); len(errs) != 0 {
		t.Fatalf("expected 63-char metadata.name to be allowed, got: %v", errs)
	}

	// 2. Fractional and int32-overflowing GPU quantities rejected.
	for _, badGPU := range []string{"0.9999", "1.5", "3000000000"} {
		tk := baseTask()
		tk.Spec.Roles[0].Resources = resList("nvidia.com/gpu", badGPU)
		if errs := ValidateTrainTaskCreate(tk, Options{}); len(errs) == 0 {
			t.Fatalf("expected GPU quantity %q to be rejected", badGPU)
		}
	}

	// 3. HTTPGet readyCheck path > 256 rejected.
	badProbe := baseTask()
	badProbe.Spec.Roles[0].ReadyCheck = &trainingv1alpha1.ReadyCheckSpec{
		HTTPGet: &trainingv1alpha1.HTTPGetProbeSpec{Path: "/" + strings.Repeat("a", 256), Port: 8080},
	}
	if errs := ValidateTrainTaskCreate(badProbe, Options{}); len(errs) == 0 {
		t.Fatal("expected HTTPGet probe path > 256 chars to be rejected")
	}

	// 4. Preflight bounds validated even when disabled=true.
	badPF := baseTask()
	badPF.Spec.Preflight = &trainingv1alpha1.PreflightSpec{Disabled: true, TimeoutSeconds: 5}
	if errs := ValidateTrainTaskCreate(badPF, Options{}); len(errs) == 0 {
		t.Fatal("expected out-of-range preflight.timeoutSeconds rejected even when disabled=true")
	}

	// 5. Update allows DeletionTimestamp != nil and pure suspend=true under tightened operator policy.
	strictOpts := Options{DisableAutoSSHSecret: true}
	oldTk := baseTask()
	oldTk.Spec.SSH = &trainingv1alpha1.SSHSpec{ServerRoles: []string{"worker"}}
	if errs := ValidateTrainTaskCreate(oldTk, Options{}); len(errs) != 0 {
		t.Fatalf("auto-SSH task must pass permissive options, got: %v", errs)
	}
	if errs := ValidateTrainTaskCreate(oldTk, strictOpts); len(errs) == 0 {
		t.Fatal("auto-SSH task must be rejected under tightened DisableAutoSSHSecret policy")
	}
	delTk := oldTk.DeepCopy()
	now := metav1.Now()
	delTk.DeletionTimestamp = &now
	if errs := ValidateTrainTaskUpdate(oldTk, delTk, strictOpts); len(errs) != 0 {
		t.Fatalf("terminating task update must be allowed under tightened policy, got: %v", errs)
	}
	suspTk := oldTk.DeepCopy()
	suspTk.Spec.Suspend = true
	if errs := ValidateTrainTaskUpdate(oldTk, suspTk, strictOpts); len(errs) != 0 {
		t.Fatalf("pure suspend=true update must be allowed under tightened policy, got: %v", errs)
	}
	mutatedSuspTk := suspTk.DeepCopy()
	mutatedSuspTk.Spec.Image = "other:latest"
	if errs := ValidateTrainTaskUpdate(oldTk, mutatedSuspTk, strictOpts); len(errs) == 0 {
		t.Fatal("suspend=true with frozen field mutation must still be rejected")
	}

	// 6. DefaultQueueName="none" must NOT emit Kueue TAS warning.
	noQ := baseTask()
	noQ.Spec.Roles[0].Replicas = 2
	noQ.Spec.SpreadPolicy = trainingv1alpha1.SpreadPolicyRequired
	for _, w := range CollectWarnings(noQ, Options{DefaultQueueName: NoQueue}) {
		if strings.Contains(w, "TAS") {
			t.Fatalf("DefaultQueueName=none must not trigger TAS warning, got: %q", w)
		}
	}
}

func TestFilteredPassthroughKeysAndWarnings(t *testing.T) {
	const (
		modelDockPrefix = "modeldock.scclabs.dev/"
		dataDockPrefix  = "datadock.scclabs.dev/"
		workspacePrefix = "workspace.scclabs.dev/"
		modelMountsAnn  = "modeldock.scclabs.dev/mounts"
		dataMountsAnn   = "datadock.scclabs.dev/mounts"
		customLbl       = "team.example.com/tier"
	)

	if lbls, anns := FilteredPassthroughKeys(nil, nil); len(lbls) != 0 || len(anns) != 0 {
		t.Fatalf("nil task should return no filtered keys, got labels=%v anns=%v", lbls, anns)
	}

	tk := baseTask()
	tk.Spec.PodLabels = map[string]string{
		customLbl:       "gold",
		testInstTypeLbl: "gpu-h100-8x",
		// Reserved prefix is validated as a hard error and excluded from passthrough warnings.
		"training.scclabs.dev/role": "spoofed",
	}
	tk.Spec.PodAnnotations = map[string]string{
		modelMountsAnn:             `[{"model":"qwen3","mountPath":"/models/qwen3"}]`,
		"kueue.x-k8s.io/forbidden": "x",
	}
	tk.Spec.Roles[0].PodLabels = map[string]string{
		customLbl: "gold-override", // duplicate across spec & role must be deduplicated
	}
	tk.Spec.Roles[0].PodAnnotations = map[string]string{
		dataMountsAnn: `[{"dataset":"alpaca","mountPath":"/datasets/alpaca"}]`,
	}

	// Only workspace.scclabs.dev/ allowlisted: customLbl and modeldock/datadock annotations
	// are reported, sorted, and deduplicated.
	lbls, anns := FilteredPassthroughKeys(tk, []string{workspacePrefix})
	if !slices.Equal(lbls, []string{customLbl}) {
		t.Fatalf("droppedLabels = %v, want [%s]", lbls, customLbl)
	}
	if !slices.Equal(anns, []string{dataMountsAnn, modelMountsAnn}) {
		t.Fatalf("droppedAnnotations = %v, want [%s, %s]", anns, dataMountsAnn, modelMountsAnn)
	}

	warns := CollectWarnings(tk, Options{PassthroughLabelPrefixes: []string{workspacePrefix}})
	joined := strings.Join(warns, "\n")
	for _, want := range []string{
		"podLabels [" + customLbl + "]",
		"podAnnotations [" + dataMountsAnn + ", " + modelMountsAnn + "]",
		"--passthrough-label-prefixes",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("CollectWarnings missing %q; got %v", want, warns)
		}
	}
	if strings.Contains(joined, testInstTypeLbl) || strings.Contains(joined, "training.scclabs.dev/role") {
		t.Fatalf("CollectWarnings should not list allowlisted or reserved keys; got %v", warns)
	}

	// Full allowlist emits no passthrough warning.
	fullOpts := Options{
		PassthroughLabelPrefixes: []string{workspacePrefix, modelDockPrefix, dataDockPrefix, "team.example.com/"},
	}
	if msg := FormatFilteredPassthroughWarning(tk, fullOpts.PassthroughLabelPrefixes); msg != "" {
		t.Fatalf("expected empty warning when all keys are allowlisted, got %q", msg)
	}
	for _, w := range CollectWarnings(tk, fullOpts) {
		if strings.Contains(w, "--passthrough-label-prefixes") {
			t.Fatalf("unexpected passthrough warning when all prefixes allowed: %q", w)
		}
	}
}

func TestDeepReviewHardeningValidationRegressions(t *testing.T) {
	digitRole := baseTask()
	digitRole.Spec.Roles[0].Name = "0worker"
	if errs := ValidateTrainTaskCreate(digitRole, Options{}); len(errs) == 0 {
		t.Fatal("expected digit-leading role name 0worker to be rejected")
	}

	// 2. Port name RFC 6335 rules (reject all-digits or "--") and appProtocol without "+".
	badPort := baseTask()
	badPort.Spec.Roles[0].Ports = []trainingv1alpha1.ContainerPortSpec{
		{Name: "8080", ContainerPort: 8080},
		{Name: "a--b", ContainerPort: 8081, AppProtocol: "http+json"},
	}
	portErrs := ValidateTrainTaskCreate(badPort, Options{}).ToAggregate().Error()
	for _, want := range []string{"ports[0].name", "ports[1].name", "appProtocol"} {
		if !strings.Contains(portErrs, want) {
			t.Fatalf("expected port validation error %q, got: %s", want, portErrs)
		}
	}

	// 3. Duplicate Secret/ConfigMap items[].path, invalid ref names, env value+valueFrom, envFrom invalid prefix.
	badEnvVol := baseTask()
	badEnvVol.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "BAD_SECRET"}}
	badEnvVol.Spec.Env = []corev1.EnvVar{{
		Name:      "FOO",
		Value:     "val1",
		ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}},
	}}
	badEnvVol.Spec.EnvFrom = []corev1.EnvFromSource{{
		Prefix:       "123BAD_",
		ConfigMapRef: &corev1.ConfigMapEnvSource{Name: "BAD_CM"},
	}}
	badEnvVol.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name:      "sec",
		MountPath: "/etc/sec",
		Secret: &corev1.SecretVolumeSource{
			SecretName: "my-sec",
			Items: []corev1.KeyToPath{
				{Key: "k1", Path: "sub/dup.pem"},
				{Key: "k2", Path: "sub/dup.pem"},
			},
		},
	}}
	evErrs := ValidateTrainTaskCreate(badEnvVol, Options{}).ToAggregate().Error()
	for _, want := range []string{
		"imagePullSecrets",
		"may not specify both value and valueFrom",
		"prefix",
		"configMapRef.name",
		"Duplicate value",
	} {
		if !strings.Contains(evErrs, want) {
			t.Fatalf("expected env/volume validation error %q, got: %s", want, evErrs)
		}
	}

	// 4. Tolerations, ExcludedNodes, and ssh.port == masterPort collision.
	badSched := baseTask()
	badSched.Spec.MasterPort = new(int32(2222))
	badSched.Spec.SSH = &trainingv1alpha1.SSHSpec{
		Port:        2222,
		ServerRoles: []string{testRoleWorker},
	}
	badSched.Spec.ExcludedNodes = []string{"-invalid-node"}
	badSched.Spec.Tolerations = []corev1.Toleration{{
		Operator: corev1.TolerationOpExists,
		Value:    "must-be-empty",
	}}
	schedErrs := ValidateTrainTaskCreate(badSched, Options{}).ToAggregate().Error()
	for _, want := range []string{"collides with rendezvous masterPort", "excludedNodes", "tolerations"} {
		if !strings.Contains(schedErrs, want) {
			t.Fatalf("expected scheduling/SSH validation error %q, got: %s", want, schedErrs)
		}
	}

	// 5. Ascend NPU huawei.com/* blocked on sidecars; nil vs empty map immutability; suspend=true mutable validation.
	sidecarNPU := baseTask()
	sidecarNPU.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name:    "Bad_Name",
		Image:   testBusyboxImg,
		Command: []string{testCmdSleep, "10"},
		Resources: corev1.ResourceList{
			"huawei.com/Ascend910": resource.MustParse("1"),
		},
	}}
	scErrs := ValidateTrainTaskCreate(sidecarNPU, Options{}).ToAggregate().Error()
	if !strings.Contains(scErrs, "sidecars[0].name") || !strings.Contains(scErrs, "huawei.com/Ascend910") {
		t.Fatalf("expected sidecar name and huawei.com/* errors, got: %s", scErrs)
	}

	oldTk := baseTask()
	newEmptyMaps := oldTk.DeepCopy()
	newEmptyMaps.Spec.PodLabels = map[string]string{}
	newEmptyMaps.Spec.NodeSelector = map[string]string{}
	if errs := ValidateTrainTaskUpdate(oldTk, newEmptyMaps, Options{}); len(errs) != 0 {
		t.Fatalf("nil -> empty map should be treated as unchanged on update, got: %v", errs)
	}

	suspBadMutable := oldTk.DeepCopy()
	suspBadMutable.Spec.Suspend = true
	suspBadMutable.Spec.ExcludedNodes = []string{"bad node!"}
	if errs := ValidateTrainTaskUpdate(oldTk, suspBadMutable, Options{}); len(errs) == 0 {
		t.Fatal("suspend=true update must still validate mutable fields such as excludedNodes")
	}
}
