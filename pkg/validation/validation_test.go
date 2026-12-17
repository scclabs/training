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
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

const (
	testBusyboxImg   = "busybox:1.36"
	testSleepCmd     = "sleep 10"
	testDataMount    = "/data"
	testScratchMount = "/scratch"
	testCfgName      = "cfg"
	testCkptName     = "ckpt"
	testCkptMount    = "/ckpt"
	testCkptRunDir   = "/ckpt/run1"
	testEchoCmd      = "echo"
	testQwenCache    = "qwen"
)

func baseTask() *trainingv1alpha1.TrainTask {
	return &trainingv1alpha1.TrainTask{
		Name:      "t",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "pytorch/pytorch:2.4",
			Command: []string{"torchrun train.py"},
			Workers: new(int32(1)),
			RunID:   1,
		},
	}
}

func TestCrossContainerExposedPortCollisionsB05(t *testing.T) {
	tk := baseTask()
	tk.Spec.Ports = []trainingv1alpha1.ContainerPortSpec{{Name: "ui", ContainerPort: 6006, Expose: true}}
	tk.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "tb", Image: testBusyboxImg, Command: []string{testSleepCmd},
		Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
	}}
	if errs := ValidateTrainTaskCreate(tk, Options{}); len(errs) == 0 {
		t.Fatal("B05: exposed port number collision between main and sidecar must be rejected")
	}

	tk2 := baseTask()
	tk2.Spec.Ports = []trainingv1alpha1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9090, Expose: true}}
	tk2.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "exp", Image: testBusyboxImg, Command: []string{testSleepCmd},
		Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9091, Expose: true}},
	}}
	if errs := ValidateTrainTaskCreate(tk2, Options{}); len(errs) == 0 {
		t.Fatal("B05: exposed port name collision between main and sidecar must be rejected")
	}

	tk3 := baseTask()
	tk3.Spec.Workers = nil
	tk3.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{Name: "head", Replicas: 1, Command: []string{"ray start --head"},
			Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "dash", ContainerPort: 8265, Expose: true}}},
		{Name: "worker", Replicas: 2, Command: []string{"ray start"}},
	}
	tk3.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "tb", Image: testBusyboxImg, Command: []string{testSleepCmd},
		Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
	}}
	if errs := ValidateTrainTaskCreate(tk3, Options{}); len(errs) != 0 {
		t.Fatalf("distinct exposed ports rejected: %v", errs)
	}
}

func TestDevBoxAlignedVolumesValidation(t *testing.T) {
	// Valid mix of PVC, Secret, ConfigMap, EmptyDir (disk + Memory with sizeLimit).
	memLim := resource.MustParse("2Gi")
	okTask := baseTask()
	okTask.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
		{
			Name:                  "data",
			MountPath:             testDataMount,
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "team-data"},
		},
		{
			Name:      "creds",
			MountPath: "/etc/creds",
			Secret:    &corev1.SecretVolumeSource{SecretName: "hf-token"},
		},
		{
			Name:      testCfgName,
			MountPath: "/etc/cfg",
			ConfigMap: &corev1.ConfigMapVolumeSource{Name: "app-cfg"},
		},
		{
			Name:      "tmp-mem",
			MountPath: testScratchMount,
			EmptyDir:  &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory, SizeLimit: &memLim},
		},
	}
	if errs := ValidateTrainTaskCreate(okTask, Options{}); len(errs) != 0 {
		t.Fatalf("valid DevBox-aligned volumes rejected: %v", errs)
	}

	cases := []struct {
		name string
		vols []trainingv1alpha1.TrainTaskVolume
	}{
		{
			name: "reserved volume name dshm",
			vols: []trainingv1alpha1.TrainTaskVolume{{
				Name: "dshm", MountPath: testScratchMount, EmptyDir: &corev1.EmptyDirVolumeSource{},
			}},
		},
		{
			name: "multiple sources set",
			vols: []trainingv1alpha1.TrainTaskVolume{{
				Name:                  "both",
				MountPath:             testDataMount,
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "p1"},
				EmptyDir:              &corev1.EmptyDirVolumeSource{},
			}},
		},
		{
			name: "no source set",
			vols: []trainingv1alpha1.TrainTaskVolume{{
				Name: "empty", MountPath: testDataMount,
			}},
		},
		{
			name: "emptyDir Memory without sizeLimit",
			vols: []trainingv1alpha1.TrainTaskVolume{{
				Name:      "mem",
				MountPath: testScratchMount,
				EmptyDir:  &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
			}},
		},
		{
			name: "emptyDir HugePages forbidden",
			vols: []trainingv1alpha1.TrainTaskVolume{{
				Name:      "hp",
				MountPath: testScratchMount,
				EmptyDir:  &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumHugePages},
			}},
		},
		{
			name: "unnormalized trailing slash mountPath",
			vols: []trainingv1alpha1.TrainTaskVolume{{
				Name: "v1", MountPath: "/data/", EmptyDir: &corev1.EmptyDirVolumeSource{},
			}},
		},
		{
			name: "kernel pseudo-filesystem /proc",
			vols: []trainingv1alpha1.TrainTaskVolume{{
				Name: "v1", MountPath: "/proc/custom", EmptyDir: &corev1.EmptyDirVolumeSource{},
			}},
		},
		{
			name: "root mountPath",
			vols: []trainingv1alpha1.TrainTaskVolume{{
				Name: "v1", MountPath: "/", EmptyDir: &corev1.EmptyDirVolumeSource{},
			}},
		},
		{
			name: "configMap items path traversal",
			vols: []trainingv1alpha1.TrainTaskVolume{{
				Name:      testCfgName,
				MountPath: "/etc/cfg",
				ConfigMap: &corev1.ConfigMapVolumeSource{
					Name:  testCfgName,
					Items: []corev1.KeyToPath{{Key: "a", Path: "../escape"}},
				},
			}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk := baseTask()
			tk.Spec.Volumes = tc.vols
			if errs := ValidateTrainTaskCreate(tk, Options{}); len(errs) == 0 {
				t.Fatalf("%s must be rejected", tc.name)
			}
		})
	}
}

func TestDebugRetainValidationAndCheckpointRequiresWritablePVC(t *testing.T) {
	tkDbg := baseTask()
	tkDbg.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 30}
	if errs := ValidateTrainTaskCreate(tkDbg, Options{}); len(errs) == 0 {
		t.Fatal("debug.retainOnFailureSeconds < 60 must be rejected")
	}
	tkDbg.Spec.Debug.RetainOnFailureSeconds = 20000
	if errs := ValidateTrainTaskCreate(tkDbg, Options{}); len(errs) == 0 {
		t.Fatal("debug.retainOnFailureSeconds > 14400 must be rejected")
	}

	oldT := baseTask()
	oldT.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
	newT := oldT.DeepCopy()
	newT.Spec.Debug.RetainOnFailureSeconds = 600
	if errs := ValidateTrainTaskUpdate(oldT, newT, Options{}); len(errs) == 0 {
		t.Fatal("mutating debug.retainOnFailureSeconds within same runID must be rejected")
	}
	newT2 := oldT.DeepCopy()
	newT2.Spec.Debug.Release = true
	if errs := ValidateTrainTaskUpdate(oldT, newT2, Options{}); len(errs) != 0 {
		t.Fatalf("mutating debug.release within same runID rejected: %v", errs)
	}
	newT3 := oldT.DeepCopy()
	newT3.Spec.Debug.ReleaseToken = "rel-1"
	if errs := ValidateTrainTaskUpdate(oldT, newT3, Options{}); len(errs) != 0 {
		t.Fatalf("mutating debug.releaseToken within same runID rejected: %v", errs)
	}

	// Checkpoint under emptyDir or read-only PVC must be rejected.
	tkRO := baseTask()
	tkRO.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name:                  testCkptName,
		MountPath:             testCkptMount,
		ReadOnly:              true,
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "p1"},
	}}
	tkRO.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: testCkptRunDir}
	if errs := ValidateTrainTaskCreate(tkRO, Options{}); len(errs) == 0 {
		t.Fatal("checkpoint under read-only PVC must be rejected")
	}

	tkED := baseTask()
	tkED.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name: testCkptName, MountPath: testCkptMount, EmptyDir: &corev1.EmptyDirVolumeSource{},
	}}
	tkED.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: testCkptRunDir}
	if errs := ValidateTrainTaskCreate(tkED, Options{}); len(errs) == 0 {
		t.Fatal("checkpoint under emptyDir must be rejected")
	}

	tkOK := baseTask()
	tkOK.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name:                  testCkptName,
		MountPath:             testCkptMount,
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "p1"},
	}}
	tkOK.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: testCkptRunDir}
	if errs := ValidateTrainTaskCreate(tkOK, Options{}); len(errs) != 0 {
		t.Fatalf("checkpoint under writable PVC rejected: %v", errs)
	}
}

func TestValidationBoundsEnumsAndImageCommandHardening(t *testing.T) {
	modeInvalid := int32(0o1000)

	cases := []struct {
		name   string
		mutate func(*trainingv1alpha1.TrainTask)
	}{
		{
			name:   "image with whitespace/newline injection",
			mutate: func(tk *trainingv1alpha1.TrainTask) { tk.Spec.Image = "busybox:1.36\nmalicious" },
		},
		{
			name:   "command with NUL byte",
			mutate: func(tk *trainingv1alpha1.TrainTask) { tk.Spec.Command = []string{"echo\x00bad"} },
		},
		{
			name:   "workers exceeds 256",
			mutate: func(tk *trainingv1alpha1.TrainTask) { tk.Spec.Workers = new(int32(257)) },
		},
		{
			name:   "runID negative",
			mutate: func(tk *trainingv1alpha1.TrainTask) { tk.Spec.RunID = -1 },
		},
		{
			name:   "gpusPerWorker negative",
			mutate: func(tk *trainingv1alpha1.TrainTask) { tk.Spec.Resources.GPUsPerWorker = new(int32(-1)) },
		},
		{
			name:   "invalid capacityType enum",
			mutate: func(tk *trainingv1alpha1.TrainTask) { tk.Spec.CapacityType = "preemptible" },
		},
		{
			name:   "invalid completionPolicy enum",
			mutate: func(tk *trainingv1alpha1.TrainTask) { tk.Spec.CompletionPolicy = "LeaderOnly" },
		},
		{
			name: "invalid role DNS-1123 name",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.Workers = nil
				tk.Spec.Roles = []trainingv1alpha1.RoleSpec{{Name: "Bad_Role", Replicas: 1, Command: []string{testEchoCmd}}}
			},
		},
		{
			name: "reserved role name collides with ROLE_REPLICAS",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.Workers = nil
				tk.Spec.Roles = []trainingv1alpha1.RoleSpec{{Name: "role", Replicas: 1, Command: []string{testEchoCmd}}}
			},
		},
		{
			name: "reserved role name collides with PET_*",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.Workers = nil
				tk.Spec.Roles = []trainingv1alpha1.RoleSpec{{Name: "pet-worker", Replicas: 1, Command: []string{testEchoCmd}}}
			},
		},
		{
			name:   "maxRuntimeSeconds below 60",
			mutate: func(tk *trainingv1alpha1.TrainTask) { tk.Spec.FaultTolerance.MaxRuntimeSeconds = new(int64(30)) },
		},
		{
			name:   "queueTimeoutSeconds below 60",
			mutate: func(tk *trainingv1alpha1.TrainTask) { tk.Spec.FaultTolerance.QueueTimeoutSeconds = new(int64(10)) },
		},
		{
			name: "secret item invalid mode > 0777",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
					Name: "sec", MountPath: "/etc/sec",
					Secret: &corev1.SecretVolumeSource{
						SecretName: "s",
						Items:      []corev1.KeyToPath{{Key: "k", Path: "p", Mode: &modeInvalid}},
					},
				}}
			},
		},
		{
			name: "modelMount /proc forbidden",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: "m", MountPath: "/proc/models"}}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk := baseTask()
			tc.mutate(tk)
			if errs := ValidateTrainTaskCreate(tk, Options{}); len(errs) == 0 {
				t.Fatalf("case %q must be rejected", tc.name)
			}
		})
	}
}

func TestAPIImprovementsValidationAndWarnings(t *testing.T) {
	// Unlimited timeouts (0) are valid.
	unlim := baseTask()
	unlim.Spec.FaultTolerance.QueueTimeoutSeconds = new(int64(0))
	unlim.Spec.FaultTolerance.MaxRuntimeSeconds = new(int64(0))
	if errs := ValidateTrainTaskCreate(unlim, Options{}); len(errs) != 0 {
		t.Fatalf("unlimited 0 timeouts rejected: %v", errs)
	}

	// Nested sub-mounts (/workspace + /workspace/ds_config.json + /workspace/models/qwen) are valid;
	// exact duplicates are rejected.
	nested := baseTask()
	nested.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
		{
			Name:                  "ws",
			MountPath:             "/workspace",
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "ws"},
		},
		{
			Name:      "cfg",
			MountPath: "/workspace/ds_config.json",
			SubPath:   "ds_config.json",
			ConfigMap: &corev1.ConfigMapVolumeSource{Name: "ds"},
		},
	}
	nested.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{
		{ModelCache: testQwenCache, MountPath: "/workspace/models/qwen"},
	}
	if errs := ValidateTrainTaskCreate(nested, Options{}); len(errs) != 0 {
		t.Fatalf("nested sub-mounts rejected: %v", errs)
	}
	dupMount := nested.DeepCopy()
	dupMount.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testQwenCache, MountPath: "/workspace"}}
	if errs := ValidateTrainTaskCreate(dupMount, Options{}); len(errs) == 0 {
		t.Fatal("exact duplicate mountPath across volumes and modelMounts must be rejected")
	}

	// Semantic quantity equality allows "1000m" == "1" within same runID.
	oldQ := baseTask()
	oldQ.Spec.Resources.CPU = qty("4")
	oldQ.Spec.Resources.Memory = qty("16Gi")
	newQ := oldQ.DeepCopy()
	newQ.Spec.Resources.CPU = qty("4000m")
	newQ.Spec.Resources.Memory = qty("16384Mi")
	if errs := ValidateTrainTaskUpdate(oldQ, newQ, Options{}); len(errs) != 0 {
		t.Fatalf("semantically equal resources rejected: %v", errs)
	}

	// Disabled SPI integrations fail fast when Options disallow them.
	withFlavor := baseTask()
	withFlavor.Spec.InstanceTypeRef = "gpu-8x"
	if errs := ValidateTrainTaskCreate(withFlavor, Options{DisallowInstanceTypeRef: true}); len(errs) == 0 {
		t.Fatal("expected instanceTypeRef rejection when workspace integration is disabled")
	}
	withModel := baseTask()
	withModel.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testQwenCache}}
	if errs := ValidateTrainTaskCreate(withModel, Options{DisallowModelMounts: true}); len(errs) == 0 {
		t.Fatal("expected modelMounts rejection when modelhub integration is disabled")
	}

	// Warnings cover deprecated debug.release, argv-style command, and flavor-overridden resources.
	warnTask := baseTask()
	warnTask.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300, Release: true}
	warnTask.Spec.Command = []string{"python", "train.py", "--lr", "1e-4"}
	warnTask.Spec.InstanceTypeRef = "gpu-8x"
	warnTask.Spec.Resources.CPU = qty("8")
	warnings := CollectWarnings(warnTask)
	if len(warnings) != 3 {
		t.Fatalf("expected 3 warnings, got %d: %v", len(warnings), warnings)
	}
}
