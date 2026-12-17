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
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func qtyPtr(s string) *resource.Quantity {
	q := resource.MustParse(s)
	return &q
}

const (
	testFeatureImage   = "pytorch:latest"
	testTopologyRack   = "cloud.provider.com/rack"
	testCheckpointRoot = "/data"
	testQueueGPU       = "gpu-q"
	testQueueReserved  = "reserved"
	testEchoOK         = "echo ok"
	testRoleHead       = "head"
	testRoleWorker     = "worker"
	testSSHKeyName     = "ssh-key"
)

func TestTopologyKueueAndFallback(t *testing.T) {
	task := &trainingv1alpha1.TrainTask{
		Name:      "topo-job",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureImage,
			Command: []string{testEchoOK},
			Workers: new(int32(2)),
			Topology: &trainingv1alpha1.TopologySpec{
				Required: testTopologyRack,
			},
		},
	}

	// With Kueue enabled, TAS annotation is injected and PodAffinity is omitted.
	jsKueue := JobSet(task, Round{RunID: 1, Round: 1}, Options{DefaultQueueName: testQueueGPU})
	podMeta := jsKueue.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	podSpec := jsKueue.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if got := podMeta.Annotations[KueueRequiredTopologyAnnotation]; got != testTopologyRack {
		t.Fatalf("expected required topology annotation, got %q", got)
	}
	if podSpec.Affinity != nil && podSpec.Affinity.PodAffinity != nil {
		t.Fatalf("expected no PodAffinity when Kueue TAS is active")
	}

	// Without Kueue, falls back to required PodAffinity.
	jsNoKueue := JobSet(task, Round{RunID: 1, Round: 1}, Options{})
	podSpecNoQ := jsNoKueue.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if podSpecNoQ.Affinity == nil || podSpecNoQ.Affinity.PodAffinity == nil ||
		len(podSpecNoQ.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 1 ||
		podSpecNoQ.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].TopologyKey != testTopologyRack {
		t.Fatalf("expected required PodAffinity fallback, got %+v", podSpecNoQ.Affinity)
	}
}

func TestCheckpointEnvPreStopAndGrace(t *testing.T) {
	task := &trainingv1alpha1.TrainTask{
		Name:      "ckpt-job",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureImage,
			Command: []string{"train.py"},
			Workers: new(int32(1)),
			Volumes: []trainingv1alpha1.TrainTaskVolume{
				{Name: testDataClaim, MountPath: testCheckpointRoot, PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testDataClaim}},
			},
			Checkpoint: &trainingv1alpha1.CheckpointSpec{
				Dir:            testCheckpointRoot + "/ckpt",
				PreStopCommand: "kill -USR1 1 && sleep 10",
			},
		},
	}
	spec := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{})
	if spec.TerminationGracePeriodSeconds == nil || *spec.TerminationGracePeriodSeconds != DefaultCheckpointGraceSeconds {
		t.Fatalf("expected grace %d, got %v", DefaultCheckpointGraceSeconds, spec.TerminationGracePeriodSeconds)
	}
	c := spec.Containers[0]
	foundEnv := false
	for _, e := range c.Env {
		if e.Name == "CHECKPOINT_DIR" && e.Value == "/data/ckpt" {
			foundEnv = true
		}
	}
	if !foundEnv {
		t.Fatalf("CHECKPOINT_DIR not injected into env: %+v", c.Env)
	}
	if c.Lifecycle == nil || c.Lifecycle.PreStop == nil || c.Lifecycle.PreStop.Exec == nil {
		t.Fatalf("expected preStop exec hook on worker container")
	}
}

func TestConfigScratchInitAndServiceAccount(t *testing.T) {
	limit := resource.MustParse("10Gi")
	task := &trainingv1alpha1.TrainTask{
		Name:      "ext-job",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureImage,
			Command: []string{"train.py"},
			Workers: new(int32(1)),
			Volumes: []trainingv1alpha1.TrainTaskVolume{
				{Name: "train-cfg", MountPath: "/etc/train", ConfigMap: &corev1.ConfigMapVolumeSource{Name: "train-cfg"}},
				{Name: testSSHKeyName, MountPath: "/etc/ssh-key", Secret: &corev1.SecretVolumeSource{SecretName: testSSHKeyName}},
				{Name: "scratch", MountPath: "/scratch", EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &limit}},
			},
			InitContainers: []trainingv1alpha1.InitContainerSpec{
				{Name: "fetch-code", Image: "alpine/git:latest", Command: []string{"git clone ..."}},
			},
			ServiceAccountName: "custom-sa",
			RuntimeClassName:   "nvidia",
		},
	}

	// Custom SA ignored when AllowCustomServiceAccount=false.
	specDisallowed := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{})
	if specDisallowed.ServiceAccountName != "" {
		t.Fatalf("expected empty SA when disallowed, got %q", specDisallowed.ServiceAccountName)
	}

	// Custom SA honored when AllowCustomServiceAccount=true.
	spec := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{
		AllowCustomServiceAccount: true,
		GPUResourceName:           "amd.com/gpu",
	})
	if spec.ServiceAccountName != "custom-sa" {
		t.Fatalf("expected custom-sa, got %q", spec.ServiceAccountName)
	}
	if spec.RuntimeClassName == nil || *spec.RuntimeClassName != "nvidia" {
		t.Fatalf("expected runtimeClassName=nvidia, got %v", spec.RuntimeClassName)
	}
	if len(spec.InitContainers) != 1 || spec.InitContainers[0].Name != "fetch-code" {
		t.Fatalf("expected 1 initContainer, got %+v", spec.InitContainers)
	}
	if spec.InitContainers[0].SecurityContext == nil || *spec.InitContainers[0].SecurityContext.AllowPrivilegeEscalation {
		t.Fatalf("expected strict security context on initContainer")
	}
	if len(spec.InitContainers[0].VolumeMounts) < 4 {
		t.Fatalf("expected initContainer to inherit mounts, got %d", len(spec.InitContainers[0].VolumeMounts))
	}

	// Verify Secret defaultMode=0400 and readOnly mount.
	var foundSecretVol bool
	for _, v := range spec.Volumes {
		if v.Secret != nil && v.Secret.SecretName == testSSHKeyName {
			foundSecretVol = true
			if v.Secret.DefaultMode == nil || *v.Secret.DefaultMode != 0o400 {
				t.Fatalf("expected secret defaultMode 0400, got %v", v.Secret.DefaultMode)
			}
		}
	}
	if !foundSecretVol {
		t.Fatalf("expected ssh-key secret volume")
	}

	// Verify parameterized GPU resource name.
	task.Spec.Resources.GPUsPerWorker = new(int32(2))
	specGPU := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{GPUResourceName: "amd.com/gpu"})
	if _, ok := specGPU.Containers[0].Resources.Limits[corev1.ResourceName("amd.com/gpu")]; !ok {
		t.Fatalf("expected amd.com/gpu limit, got %+v", specGPU.Containers[0].Resources.Limits)
	}
}

func TestMultiRoleLeaderAndEndpointsRendering(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			CompletionPolicy: trainingv1alpha1.CompletionPolicyLeader,
			Image:            "rayproject/ray:2.40.0",
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      testRoleHead,
					Replicas:  1,
					Command:   []string{"ray start --head"},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(0)), CPU: qtyPtr("4"), Memory: qtyPtr("16Gi")},
					Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: "dashboard", ContainerPort: 8265, Expose: true}},
				},
				{
					Name:      testRoleWorker,
					Replicas:  2,
					Command:   []string{"ray start --address=${PET_MASTER_ADDR}:6379"},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(4)), CPU: qtyPtr("32"), Memory: qtyPtr("128Gi")},
				},
			},
			Sidecars: []trainingv1alpha1.SidecarSpec{
				{
					Name:       "tensorboard",
					Image:      "tensorflow/tensorflow:2.16.1",
					Command:    []string{"tensorboard --logdir=/logs"},
					Ports:      []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
					LeaderOnly: true,
				},
			},
		},
	}
	tk.Name = "rlhf-ray"
	tk.Namespace = "ml"

	round := Round{RunID: 1, Round: 1}
	js := JobSet(tk, round, Options{})
	rjs := js.Spec.ReplicatedJobs
	if len(rjs) != 2 || rjs[0].Name != testRoleHead || rjs[1].Name != testRoleWorker {
		t.Fatalf("unexpected ReplicatedJobs: %+v", rjs)
	}
	if *rjs[0].Template.Spec.Parallelism != 1 || *rjs[1].Template.Spec.Parallelism != 2 {
		t.Fatalf("unexpected role parallelism: %d / %d", *rjs[0].Template.Spec.Parallelism, *rjs[1].Template.Spec.Parallelism)
	}
	sp := js.Spec.SuccessPolicy
	if sp == nil || len(sp.TargetReplicatedJobs) != 1 || sp.TargetReplicatedJobs[0] != testRoleHead {
		t.Fatalf("Leader completion policy should target [head], got %+v", sp)
	}

	// LeaderOnly sidecar appears only on head role as a native K8s sidecar (restartPolicy=Always).
	headPod := rjs[0].Template.Spec.Template.Spec
	workerPod := rjs[1].Template.Spec.Template.Spec
	if len(headPod.InitContainers) != 1 || headPod.InitContainers[0].Name != "tensorboard" ||
		headPod.InitContainers[0].RestartPolicy == nil || *headPod.InitContainers[0].RestartPolicy != corev1.ContainerRestartPolicyAlways {
		t.Fatalf("head pod missing native sidecar: %+v", headPod.InitContainers)
	}
	if len(workerPod.InitContainers) != 0 {
		t.Fatalf("worker pod must not receive LeaderOnly sidecar: %+v", workerPod.InitContainers)
	}

	// Verify per-role discovery env vars and JobSet DNS subdomain.
	envMap := map[string]string{}
	for _, e := range workerPod.Containers[0].Env {
		envMap[e.Name] = e.Value
	}
	if envMap["ROLE_NAME"] != testRoleWorker || envMap["TOTAL_WORKERS"] != "3" ||
		envMap["JOBSET_DNS_SUBDOMAIN"] != "rlhf-ray-r1-1" ||
		envMap["HEAD_REPLICAS"] != "1" || envMap["WORKER_REPLICAS"] != "2" {
		t.Fatalf("unexpected role topology env: %+v", envMap)
	}

	// Total GPUs across heterogeneous roles: 1*0 + 2*4 = 8.
	if gpus := TotalGPUsForRound(tk, round); gpus != 8 {
		t.Fatalf("TotalGPUsForRound = %d, want 8", gpus)
	}

	// Services & endpoints expose both head:8265 and tensorboard:6006.
	svcs, endpoints := TaskServices(tk, round)
	if len(svcs) != 1 || len(endpoints) != 2 {
		t.Fatalf("svcs=%d endpoints=%+v, want 1 svc / 2 endpoints", len(svcs), endpoints)
	}
}

func TestDebugSpotAndVolumes(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:        testFeatureImage,
			Command:      []string{"torchrun train.py"},
			Workers:      new(int32(3)),
			CapacityType: trainingv1alpha1.CapacitySpot,
			Resources:    trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(2)), CPU: qtyPtr("8"), Memory: qtyPtr("32Gi")},
			Debug: &trainingv1alpha1.DebugSpec{
				RetainOnFailureSeconds: 600,
			},
			Volumes: []trainingv1alpha1.TrainTaskVolume{
				{
					Name:                  "local-ds",
					MountPath:             "/data/local",
					ReadOnly:              true,
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "ds-pvc"},
				},
			},
		},
	}
	tk.Name = "spot-job"
	tk.Namespace = "ml"

	opts := Options{
		DefaultQueueName:   testQueueGPU,
		SpotPriorityClass:  "spot-low",
		SpotTolerationKeys: []string{"scclabs.dev/spot"},
	}
	round := Round{RunID: 1, Round: 2}
	pod := WorkerPodSpec(tk, round, opts)
	js := JobSet(tk, round, opts)

	// Spot priority class & toleration + workers=3.
	if js.Labels[KueueWorkloadPriorityClassLabel] != "spot-low" || js.Labels[LabelCapacityType] != "Spot" {
		t.Fatalf("JobSet spot labels = %+v", js.Labels)
	}
	if got := *js.Spec.ReplicatedJobs[0].Template.Spec.Parallelism; got != 3 {
		t.Fatalf("JobSet parallelism = %d, want 3", got)
	}
	var hasSpotTol bool
	for _, tol := range pod.Tolerations {
		if tol.Key == "scclabs.dev/spot" {
			hasSpotTol = true
		}
	}
	if !hasSpotTol {
		t.Fatalf("expected spot toleration in %+v", pod.Tolerations)
	}

	// Debug hold-on-failure readinessProbe & wrapper.
	if pod.Containers[0].ReadinessProbe == nil {
		t.Fatal("expected readinessProbe when debug.retainOnFailureSeconds > 0")
	}

	// PVC volume mounted read-only.
	var foundPVC bool
	for _, v := range pod.Volumes {
		if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == "ds-pvc" && v.PersistentVolumeClaim.ReadOnly {
			foundPVC = true
		}
	}
	if !foundPVC {
		t.Fatalf("PVC volume missing or not readOnly: volumes=%+v", pod.Volumes)
	}
}

func TestKueuePriorityClassStandardLabelAndSkipDefault(t *testing.T) {
	if KueueWorkloadPriorityClassLabel != "kueue.x-k8s.io/priority-class" {
		t.Fatalf("KueueWorkloadPriorityClassLabel = %q, want standard kueue.x-k8s.io/priority-class",
			KueueWorkloadPriorityClassLabel)
	}

	baseTask := func(capType trainingv1alpha1.CapacityType, labels map[string]string) *trainingv1alpha1.TrainTask {
		tk := &trainingv1alpha1.TrainTask{
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:        testFeatureImage,
				Command:      []string{testEchoOK},
				Workers:      new(int32(1)),
				CapacityType: capType,
			},
		}
		tk.Name = "prio-task"
		tk.Namespace = "ml"
		tk.Labels = labels
		return tk
	}

	opts := Options{
		DefaultQueueName:        testQueueGPU,
		GuaranteedPriorityClass: "ws-ondemand",
		SpotPriorityClass:       "ws-spot",
	}

	// Standalone Kueue gets the standard kueue.x-k8s.io/priority-class label.
	jsGuar := JobSet(baseTask(trainingv1alpha1.CapacityGuaranteed, nil), Round{RunID: 1, Round: 1}, opts)
	if jsGuar.Labels[KueueWorkloadPriorityClassLabel] != "ws-ondemand" {
		t.Fatalf("guaranteed priority label = %+v, want ws-ondemand", jsGuar.Labels)
	}

	// Managed-queue namespace skips default priority injection to avoid conflicting with per-queue policies.
	managedOpts := opts
	managedOpts.SkipDefaultPriorityClass = true
	jsManaged := JobSet(baseTask(trainingv1alpha1.CapacityGuaranteed, map[string]string{
		QueueNameLabel: testQueueReserved,
	}), Round{RunID: 1, Round: 1}, managedOpts)
	if _, exists := jsManaged.Labels[KueueWorkloadPriorityClassLabel]; exists {
		t.Fatalf("JobSet SkipDefaultPriorityClass must omit default priority label: %+v", jsManaged.Labels)
	}

	// Explicit user-supplied priority-class label is always preserved even when SkipDefaultPriorityClass is set.
	jsExplicit := JobSet(baseTask(trainingv1alpha1.CapacityGuaranteed, map[string]string{
		QueueNameLabel:                  testQueueReserved,
		KueueWorkloadPriorityClassLabel: "ws-reserved",
	}), Round{RunID: 1, Round: 1}, managedOpts)
	if jsExplicit.Labels[KueueWorkloadPriorityClassLabel] != "ws-reserved" {
		t.Fatalf("explicit priority label lost: %+v", jsExplicit.Labels)
	}

	// Legacy label on user TrainTask suppresses duplicate default injection.
	jsLegacy := JobSet(baseTask(trainingv1alpha1.CapacityGuaranteed, map[string]string{
		LegacyKueueWorkloadPriorityClassLabel: "legacy-prio",
	}), Round{RunID: 1, Round: 1}, opts)
	if _, exists := jsLegacy.Labels[KueueWorkloadPriorityClassLabel]; exists {
		t.Fatalf("legacy priority label should suppress default injection: %+v", jsLegacy.Labels)
	}
}
