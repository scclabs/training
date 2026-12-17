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

const (
	testFeatureImage   = "pytorch:latest"
	testTopologyRack   = "cloud.provider.com/rack"
	testCheckpointRoot = "/data"
	testQueueGPU       = "gpu-q"
	testQueueReserved  = "reserved"
	testEchoOK         = "echo ok"
	testRoleHead       = "head"
	testRoleWorker     = "worker"
)

func TestTopologyKueueAndFallback(t *testing.T) {
	task := &trainingv1alpha1.TrainTask{
		Name:      "topo-job",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureImage,
			Command: []string{testEchoOK},
			Workers: 2,
			Topology: &trainingv1alpha1.TopologySpec{
				Required: testTopologyRack,
			},
		},
	}

	// With Kueue enabled, TAS annotation is injected and PodAffinity is omitted.
	rtKueue := TrainingRuntime(task, Round{RunID: 1, Round: 1}, Options{DefaultQueueName: testQueueGPU})
	podMeta := rtKueue.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	podSpec := rtKueue.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if got := podMeta.Annotations[KueueRequiredTopologyAnnotation]; got != testTopologyRack {
		t.Fatalf("expected required topology annotation, got %q", got)
	}
	if podSpec.Affinity != nil && podSpec.Affinity.PodAffinity != nil {
		t.Fatalf("expected no PodAffinity when Kueue TAS is active")
	}

	// Without Kueue, falls back to required PodAffinity.
	rtNoKueue := TrainingRuntime(task, Round{RunID: 1, Round: 1}, Options{})
	podSpecNoQ := rtNoKueue.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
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
			Workers: 1,
			SharedStorage: []trainingv1alpha1.StorageMount{
				{ClaimName: "data", MountPath: testCheckpointRoot},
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
			Workers: 1,
			ConfigMounts: []trainingv1alpha1.ConfigMount{
				{ConfigMapName: "train-cfg", MountPath: "/etc/train"},
				{SecretName: "ssh-key", MountPath: "/etc/ssh-key"},
			},
			ScratchMounts: []trainingv1alpha1.ScratchMount{
				{MountPath: "/scratch", SizeLimit: &limit},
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
		if v.Secret != nil && v.Secret.SecretName == "ssh-key" {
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
	task.Spec.Resources.GPUsPerWorker = 2
	specGPU := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{GPUResourceName: "amd.com/gpu"})
	if _, ok := specGPU.Containers[0].Resources.Limits[corev1.ResourceName("amd.com/gpu")]; !ok {
		t.Fatalf("expected amd.com/gpu limit, got %+v", specGPU.Containers[0].Resources.Limits)
	}

	// Verify TaskNetworkPolicy.
	np := TaskNetworkPolicy(task)
	if np.Namespace != "ml" || np.Spec.PodSelector.MatchLabels[TaskLabel] != "ext-job" {
		t.Fatalf("unexpected network policy: %+v", np)
	}
}

func TestMultiRoleRayLeaderAndEndpointsRendering(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			Framework:        trainingv1alpha1.FrameworkRay,
			CompletionPolicy: trainingv1alpha1.CompletionPolicyLeader,
			Image:            "rayproject/ray:2.40.0",
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      testRoleHead,
					Replicas:  1,
					Command:   []string{"ray start --head"},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: 0, CPU: "4", Memory: "16Gi"},
					Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: "dashboard", ContainerPort: 8265, Expose: true}},
				},
				{
					Name:      testRoleWorker,
					Replicas:  2,
					Command:   []string{"ray start --address=${RAY_HEAD_ADDR}"},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: 4, CPU: "32", Memory: "128Gi"},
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
	rt := TrainingRuntime(tk, round, Options{})
	if rt.Spec.MLPolicy != nil {
		t.Fatalf("multi-role runtime must not set Torch MLPolicy, got %+v", rt.Spec.MLPolicy)
	}
	rjs := rt.Spec.Template.Spec.ReplicatedJobs
	if len(rjs) != 2 || rjs[0].Name != testRoleHead || rjs[1].Name != testRoleWorker {
		t.Fatalf("unexpected ReplicatedJobs: %+v", rjs)
	}
	if *rjs[0].Template.Spec.Parallelism != 1 || *rjs[1].Template.Spec.Parallelism != 2 {
		t.Fatalf("unexpected role parallelism: %d / %d", *rjs[0].Template.Spec.Parallelism, *rjs[1].Template.Spec.Parallelism)
	}
	sp := rt.Spec.Template.Spec.SuccessPolicy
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

	// Verify RAY_HEAD_ADDR and per-role discovery env vars.
	envMap := map[string]string{}
	for _, e := range workerPod.Containers[0].Env {
		envMap[e.Name] = e.Value
	}
	if envMap["ROLE_NAME"] != testRoleWorker || envMap["TOTAL_WORKERS"] != "3" || envMap["RAY_ROLE"] != testRoleWorker ||
		envMap["HEAD_REPLICAS"] != "1" || envMap["WORKER_REPLICAS"] != "2" {
		t.Fatalf("unexpected role topology env: %+v", envMap)
	}

	// Total GPUs across heterogeneous roles: 1*0 + 2*4 = 8.
	if gpus := TotalGPUsForRound(tk, round); gpus != 8 {
		t.Fatalf("TotalGPUsForRound = %d, want 8", gpus)
	}

	// Services & endpoints expose both head:8265 and tensorboard:6006, and NetworkPolicy allows those ports.
	svcs, endpoints := TaskServices(tk, round)
	if len(svcs) != 1 || len(endpoints) != 2 {
		t.Fatalf("svcs=%d endpoints=%+v, want 1 svc / 2 endpoints", len(svcs), endpoints)
	}
	np := TaskNetworkPolicy(tk)
	if len(np.Spec.Ingress) != 2 || len(np.Spec.Ingress[1].Ports) != 2 {
		t.Fatalf("NetworkPolicy must allow exposed ports on ingress: %+v", np.Spec.Ingress)
	}
}

func TestPreflightDebugElasticSpotAndDatasetMounts(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:        testFeatureImage,
			Command:      []string{"torchrun train.py"},
			CapacityType: trainingv1alpha1.CapacitySpot,
			Elastic:      &trainingv1alpha1.ElasticSpec{MinWorkers: 2, MaxWorkers: 4},
			Resources:    trainingv1alpha1.WorkerResources{GPUsPerWorker: 2, CPU: "8", Memory: "32Gi"},
			PreflightCheck: &trainingv1alpha1.PreflightCheckSpec{
				Enabled:        true,
				TimeoutSeconds: 90,
			},
			Debug: &trainingv1alpha1.DebugSpec{
				RetainOnFailureSeconds: 600,
			},
			DatasetMounts: []trainingv1alpha1.DatasetMountSpec{
				{Name: "imagenet", URI: "s3://ml-bucket/imagenet/v2", SecretRef: "s3-creds"},
				{Name: "local-ds", ClaimName: "ds-pvc", MountPath: "/data/local"},
			},
		},
	}
	tk.Name = "elastic-spot"
	tk.Namespace = "ml"

	opts := Options{
		DefaultQueueName:   testQueueGPU,
		SpotPriorityClass:  "spot-low",
		SpotTolerationKeys: []string{"scclabs.dev/spot"},
		DatasetCSIDriver:   "csi.s3.example.com",
	}
	round := Round{RunID: 1, Round: 2, EffectiveWorkers: 3}
	pod := WorkerPodSpec(tk, round, opts)
	tj := TrainJob(tk, round, opts)

	// Spot priority class & toleration + elastic shrunk workers=3.
	if tj.Labels[KueueWorkloadPriorityClassLabel] != "spot-low" || tj.Labels[LabelCapacityType] != "Spot" {
		t.Fatalf("TrainJob spot labels = %+v", tj.Labels)
	}
	if tj.Spec.Trainer == nil || *tj.Spec.Trainer.NumNodes != 3 {
		t.Fatalf("TrainJob elastic NumNodes = %+v, want 3", tj.Spec.Trainer)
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

	// Preflight initContainer created with GPU request.
	if len(pod.InitContainers) != 1 || pod.InitContainers[0].Name != PreflightContainerName {
		t.Fatalf("expected preflight initContainer, got %+v", pod.InitContainers)
	}
	if q := pod.InitContainers[0].Resources.Limits[GPUKey]; q.Value() != 2 {
		t.Fatalf("preflight GPU limit = %v, want 2", q)
	}

	// Debug hold-on-failure readinessProbe & wrapper.
	if pod.Containers[0].ReadinessProbe == nil {
		t.Fatal("expected readinessProbe when debug.retainOnFailureSeconds > 0")
	}

	// DatasetMounts: one CSI volume with s3 bucket/prefix + nodePublishSecretRef, one PVC volume.
	var foundCSI, foundPVC bool
	for _, v := range pod.Volumes {
		if v.CSI != nil && v.CSI.Driver == "csi.s3.example.com" &&
			v.CSI.VolumeAttributes["bucket"] == "ml-bucket" &&
			v.CSI.VolumeAttributes["prefix"] == "imagenet/v2" &&
			v.CSI.NodePublishSecretRef != nil && v.CSI.NodePublishSecretRef.Name == "s3-creds" {
			foundCSI = true
		}
		if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == "ds-pvc" {
			foundPVC = true
		}
	}
	if !foundCSI || !foundPVC {
		t.Fatalf("dataset volumes missing: foundCSI=%v foundPVC=%v volumes=%+v", foundCSI, foundPVC, pod.Volumes)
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
				Workers:      1,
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
	tjGuar := TrainJob(baseTask(trainingv1alpha1.CapacityGuaranteed, nil), Round{RunID: 1, Round: 1}, opts)
	if tjGuar.Labels[KueueWorkloadPriorityClassLabel] != "ws-ondemand" {
		t.Fatalf("guaranteed priority label = %+v, want ws-ondemand", tjGuar.Labels)
	}

	// Managed-queue namespace skips default priority injection to avoid conflicting with per-queue policies.
	managedOpts := opts
	managedOpts.SkipDefaultPriorityClass = true
	tjManaged := TrainJob(baseTask(trainingv1alpha1.CapacityGuaranteed, map[string]string{
		QueueNameLabel: testQueueReserved,
	}), Round{RunID: 1, Round: 1}, managedOpts)
	if _, exists := tjManaged.Labels[KueueWorkloadPriorityClassLabel]; exists {
		t.Fatalf("SkipDefaultPriorityClass must omit default priority label: %+v", tjManaged.Labels)
	}
	jsManaged := JobSet(baseTask(trainingv1alpha1.CapacityGuaranteed, map[string]string{
		QueueNameLabel: testQueueReserved,
	}), Round{RunID: 1, Round: 1}, managedOpts)
	if _, exists := jsManaged.Labels[KueueWorkloadPriorityClassLabel]; exists {
		t.Fatalf("JobSet SkipDefaultPriorityClass must omit default priority label: %+v", jsManaged.Labels)
	}

	// Explicit user-supplied priority-class label is always preserved even when SkipDefaultPriorityClass is set.
	tjExplicit := TrainJob(baseTask(trainingv1alpha1.CapacityGuaranteed, map[string]string{
		QueueNameLabel:                  testQueueReserved,
		KueueWorkloadPriorityClassLabel: "ws-reserved",
	}), Round{RunID: 1, Round: 1}, managedOpts)
	if tjExplicit.Labels[KueueWorkloadPriorityClassLabel] != "ws-reserved" {
		t.Fatalf("explicit priority label lost: %+v", tjExplicit.Labels)
	}

	// Legacy label on user TrainTask suppresses duplicate default injection.
	tjLegacy := TrainJob(baseTask(trainingv1alpha1.CapacityGuaranteed, map[string]string{
		LegacyKueueWorkloadPriorityClassLabel: "legacy-prio",
	}), Round{RunID: 1, Round: 1}, opts)
	if _, exists := tjLegacy.Labels[KueueWorkloadPriorityClassLabel]; exists {
		t.Fatalf("legacy priority label should suppress default injection: %+v", tjLegacy.Labels)
	}
}
