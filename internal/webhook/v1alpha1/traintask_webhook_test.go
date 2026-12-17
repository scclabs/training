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

package v1alpha1

import (
	"context"
	"strings"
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
	testMount      = "/data"
	testPVCClaim   = "pvc"
	testFlavorH100 = "h100-8x"
	testQwen2Cache = "qwen2"
	testVolData    = "data"
)

func mkTask() *trainingv1alpha1.TrainTask {
	return &trainingv1alpha1.TrainTask{
		Name: "t", Namespace: "n",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "busybox:1.36",
			Command: []string{"echo hi"},
			Workers: new(int32(1)),
			RunID:   1,
		},
	}
}

func TestCreateAcceptsMinimalTask(t *testing.T) {
	w := &TrainTaskWebhook{}
	if _, err := w.ValidateCreate(context.Background(), mkTask()); err != nil {
		t.Fatalf("minimal task rejected: %v", err)
	}
}

func TestCreateRequiresImageAndCommand(t *testing.T) {
	w := &TrainTaskWebhook{}
	task := mkTask()
	task.Spec.Image = ""
	task.Spec.Command = []string{"   "}
	_, err := w.ValidateCreate(context.Background(), task)
	if err == nil {
		t.Fatal("empty image and command must be rejected")
	}
	for _, want := range []string{"spec.image", "spec.command"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error should mention %s: %v", want, err)
		}
	}
}

func TestCreateRejectsReservedEnv(t *testing.T) {
	w := &TrainTaskWebhook{}
	for _, name := range []string{"RUN_ID", "MASTER_ADDR", "PET_NNODES", "JOBSET_DNS_SUBDOMAIN"} {
		task := mkTask()
		task.Spec.Env = []corev1.EnvVar{{Name: name, Value: "x"}}
		if _, err := w.ValidateCreate(context.Background(), task); err == nil {
			t.Fatalf("env %s must be reserved", name)
		}
	}
	// A normal name is accepted.
	task := mkTask()
	task.Spec.Env = []corev1.EnvVar{{Name: "MY_LEARNING_RATE", Value: "0.1"}}
	if _, err := w.ValidateCreate(context.Background(), task); err != nil {
		t.Fatalf("user env rejected: %v", err)
	}
}

func TestCreateRejectsBadEnvNames(t *testing.T) {
	w := &TrainTaskWebhook{}
	for _, name := range []string{"1ABC", "A-B", "A B"} {
		task := mkTask()
		task.Spec.Env = []corev1.EnvVar{{Name: name, Value: "x"}}
		if _, err := w.ValidateCreate(context.Background(), task); err == nil {
			t.Fatalf("env name %q must be rejected", name)
		}
	}
	task := mkTask()
	task.Spec.Env = []corev1.EnvVar{{Name: "A", Value: "1"}, {Name: "A", Value: "2"}}
	if _, err := w.ValidateCreate(context.Background(), task); err == nil {
		t.Fatal("duplicate env names must be rejected")
	}
}

func TestCreateRejectsMountPathProblems(t *testing.T) {
	w := &TrainTaskWebhook{}
	cases := map[string]string{
		"relative":   testVolData,
		"root":       "/",
		"dotdot":     "/data/../etc",
		"whitespace": "/my data",
	}
	for name, p := range cases {
		task := mkTask()
		task.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
			Name:                  testVolData,
			MountPath:             p,
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testPVCClaim},
		}}
		if _, err := w.ValidateCreate(context.Background(), task); err == nil {
			t.Fatalf("%s mount path %q must be rejected", name, p)
		}
	}
}

func TestCreateRejectsDuplicateAndAllowsNestedMounts(t *testing.T) {
	w := &TrainTaskWebhook{}
	// Exact duplicate mountPath must be rejected.
	task := mkTask()
	task.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
		{Name: "a", MountPath: testMount, PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "a"}},
		{Name: "b", MountPath: testMount, PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "b"}},
	}
	if _, err := w.ValidateCreate(context.Background(), task); err == nil {
		t.Fatal("duplicate mountPaths must be rejected")
	}

	// Nested sub-mounts (e.g. ConfigMap subPath under a workspace PVC) and sibling paths are valid.
	task = mkTask()
	task.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
		{Name: "a", MountPath: testMount, PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "a"}},
		{Name: "b", MountPath: "/data/nested", SubPath: "cfg.yaml", ConfigMap: &corev1.ConfigMapVolumeSource{Name: "cm"}},
		{Name: "c", MountPath: "/data2", PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "c"}},
	}
	if _, err := w.ValidateCreate(context.Background(), task); err != nil {
		t.Fatalf("nested/sibling mounts rejected: %v", err)
	}
}

func TestUpdateFreezesImageAndCommandWithinARun(t *testing.T) {
	w := &TrainTaskWebhook{}
	oldTask := mkTask()

	newTask := mkTask()
	newTask.Spec.Image = "busybox:1.37"
	if _, err := w.ValidateUpdate(context.Background(), oldTask, newTask); err == nil {
		t.Fatal("image change within the same runID must be rejected")
	}

	newTask = mkTask()
	newTask.Spec.Command = []string{"echo bye"}
	if _, err := w.ValidateUpdate(context.Background(), oldTask, newTask); err == nil {
		t.Fatal("command change within the same runID must be rejected")
	}

	// Allowed: re-run with a new image (runID incremented).
	newTask = mkTask()
	newTask.Spec.RunID = 2
	newTask.Spec.Image = "busybox:1.37"
	newTask.Spec.Command = []string{"echo bye"}
	if _, err := w.ValidateUpdate(context.Background(), oldTask, newTask); err != nil {
		t.Fatalf("re-run with new image rejected: %v", err)
	}
}

func TestUpdateRejectsRunIDDecrease(t *testing.T) {
	w := &TrainTaskWebhook{}
	oldTask := mkTask()
	oldTask.Spec.RunID = 3
	newTask := mkTask()
	newTask.Spec.RunID = 2
	if _, err := w.ValidateUpdate(context.Background(), oldTask, newTask); err == nil {
		t.Fatal("runID must not decrease")
	}
}

func TestUpdateAllowsStopAndContinue(t *testing.T) {
	w := &TrainTaskWebhook{}
	oldTask := mkTask()
	newTask := mkTask()
	newTask.Spec.Suspend = true
	if _, err := w.ValidateUpdate(context.Background(), oldTask, newTask); err != nil {
		t.Fatalf("stop rejected: %v", err)
	}
}

func TestCreateRejectsInvalidQuantities(t *testing.T) {
	w := &TrainTaskWebhook{}
	for _, cpu := range []string{"0", "-1"} {
		tk := mkTask()
		tk.Spec.Resources.CPU = qtyPtr(cpu)
		if _, err := w.ValidateCreate(context.Background(), tk); err == nil {
			t.Fatalf("cpu %q must be rejected", cpu)
		}
	}
	for _, mem := range []string{"0", "-1Gi"} {
		tk := mkTask()
		tk.Spec.Resources.Memory = qtyPtr(mem)
		if _, err := w.ValidateCreate(context.Background(), tk); err == nil {
			t.Fatalf("memory %q must be rejected", mem)
		}
	}
	tk := mkTask()
	tk.Spec.Resources.CPU = qtyPtr("4")
	tk.Spec.Resources.Memory = qtyPtr("16Gi")
	if _, err := w.ValidateCreate(context.Background(), tk); err != nil {
		t.Fatalf("valid resources rejected: %v", err)
	}
}

func TestCreateRejectsDevShmOverlap(t *testing.T) {
	w := &TrainTaskWebhook{}
	for _, p := range []string{"/dev/shm", "/dev/shm/cache", "/dev"} {
		tk := mkTask()
		tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
			Name:                  "shm",
			MountPath:             p,
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testPVCClaim},
		}}
		if _, err := w.ValidateCreate(context.Background(), tk); err == nil {
			t.Fatalf("mount %q overlapping /dev/shm must be rejected", p)
		}
	}
}

func TestCreateValidatesEnvFrom(t *testing.T) {
	w := &TrainTaskWebhook{}
	bad := [][]corev1.EnvFromSource{
		{{}},
		{{
			ConfigMapRef: &corev1.ConfigMapEnvSource{Name: "cm"},
			SecretRef:    &corev1.SecretEnvSource{Name: "sec"},
		}},
		{{ConfigMapRef: &corev1.ConfigMapEnvSource{}}},
	}
	for i, src := range bad {
		tk := mkTask()
		tk.Spec.EnvFrom = src
		if _, err := w.ValidateCreate(context.Background(), tk); err == nil {
			t.Fatalf("case %d invalid envFrom must be rejected", i)
		}
	}
	tk := mkTask()
	tk.Spec.EnvFrom = []corev1.EnvFromSource{{
		SecretRef: &corev1.SecretEnvSource{Name: "hf-token"},
	}}
	if _, err := w.ValidateCreate(context.Background(), tk); err != nil {
		t.Fatalf("valid envFrom rejected: %v", err)
	}
}

func TestUpdateFreezesStructuralFieldsWithinARun(t *testing.T) {
	w := &TrainTaskWebhook{}
	oldTask := mkTask()

	mutators := map[string]func(*trainingv1alpha1.TrainTask){
		"workers":    func(tk *trainingv1alpha1.TrainTask) { tk.Spec.Workers = new(int32(4)) },
		"resources":  func(tk *trainingv1alpha1.TrainTask) { tk.Spec.Resources.GPUsPerWorker = new(int32(2)) },
		"gpuType":    func(tk *trainingv1alpha1.TrainTask) { tk.Spec.GPUType = "H100" },
		"workingDir": func(tk *trainingv1alpha1.TrainTask) { tk.Spec.WorkingDir = "/app" },
		"rdma":       func(tk *trainingv1alpha1.TrainTask) { tk.Spec.RDMA = new(true) },
		"instanceTypeRef": func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.InstanceTypeRef = testFlavorH100
		},
		"modelMounts": func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testQwen2Cache}}
		},
		"env": func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Env = []corev1.EnvVar{{Name: "FOO", Value: "bar"}}
		},
		"terminationGracePeriodSeconds": func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.TerminationGracePeriodSeconds = new(int64(120))
		},
		"debug.retainOnFailureSeconds": func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
		},
	}
	for name, fn := range mutators {
		newTask := mkTask()
		fn(newTask)
		if _, err := w.ValidateUpdate(context.Background(), oldTask, newTask); err == nil {
			t.Fatalf("%s change within same runID must be rejected", name)
		}
	}

	// Lifecycle and tolerance fields stay mutable within the same runID (including debug.release).
	oldWithDebug := mkTask()
	oldWithDebug.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
	newTask := oldWithDebug.DeepCopy()
	newTask.Spec.Description = "updated note"
	newTask.Spec.Suspend = true
	newTask.Spec.ResumeToken = "resume-1"
	newTask.Spec.ExcludedNodes = []string{"gn-01"}
	newTask.Spec.Debug.ReleaseToken = "rel-1"
	newTask.Spec.FaultTolerance.MaxRestarts = new(int32(5))
	ttl := int32(300)
	newTask.Spec.TTLSecondsAfterFinished = &ttl
	if _, err := w.ValidateUpdate(context.Background(), oldWithDebug, newTask); err != nil {
		t.Fatalf("mutable lifecycle/tolerance update rejected: %v", err)
	}
}

func TestValidateMultiRoleSidecarsPortsAndDebug(t *testing.T) {
	w := &TrainTaskWebhook{}

	// Valid multi-role + sidecar + volumes + debug.
	okTask := mkTask()
	okTask.Spec.Workers = nil
	okTask.Spec.CompletionPolicy = trainingv1alpha1.CompletionPolicyLeader
	okTask.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{Name: "head", Replicas: 1, Command: []string{"ray start --head"}, Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "dash", ContainerPort: 8265, Expose: true}}},
		{Name: "worker", Replicas: 2, Command: []string{"ray start --address=$PET_MASTER_ADDR:6379"}},
	}
	okTask.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{
		{Name: "tb", Image: testBusyboxImage, Command: []string{"sleep 10"}, Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}}},
	}
	okTask.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
		{Name: testVolData, MountPath: "/datasets", PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testPVCClaim}},
	}
	okTask.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
	if _, err := w.ValidateCreate(context.Background(), okTask); err != nil {
		t.Fatalf("valid multi-role task rejected: %v", err)
	}

	// Duplicate role names rejected.
	dupRole := okTask.DeepCopy()
	dupRole.Spec.Roles[1].Name = "head"
	if _, err := w.ValidateCreate(context.Background(), dupRole); err == nil {
		t.Fatal("duplicate role names must be rejected")
	}

	// Sidecar colliding with primary container name rejected.
	badSidecar := mkTask()
	badSidecar.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{
		{Name: "node", Image: testBusyboxImage, Command: []string{"sleep 10"}},
	}
	if _, err := w.ValidateCreate(context.Background(), badSidecar); err == nil {
		t.Fatal("sidecar colliding with primary container name must be rejected")
	}

	// Invalid debug hold window (< 60s) rejected.
	badDebug := mkTask()
	badDebug.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 10}
	if _, err := w.ValidateCreate(context.Background(), badDebug); err == nil {
		t.Fatal("retainOnFailureSeconds < 60 must be rejected")
	}

	// Volume with multiple sources rejected.
	badVol := mkTask()
	badVol.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
		{
			Name:                  "dual",
			MountPath:             "/dual",
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc"},
			EmptyDir:              &corev1.EmptyDirVolumeSource{},
		},
	}
	if _, err := w.ValidateCreate(context.Background(), badVol); err == nil {
		t.Fatal("volume with multiple sources must be rejected")
	}
}
