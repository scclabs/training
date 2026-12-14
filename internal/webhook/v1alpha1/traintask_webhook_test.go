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

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

const (
	testMount      = "/data"
	testPVCClaim   = "pvc"
	testFlavorH100 = "h100-8x"
	testQwen2Cache = "qwen2"
)

func mkTask() *trainjobv1alpha1.TrainTask {
	return &trainjobv1alpha1.TrainTask{
		Name: "t", Namespace: "n",
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:   "busybox:1.36",
			Command: []string{"echo hi"},
			Workers: 1,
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
	for _, name := range []string{"RUN_ID", "MASTER_ADDR", "PET_NNODES"} {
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
		"relative":   "data",
		"root":       "/",
		"dotdot":     "/data/../etc",
		"whitespace": "/my data",
	}
	for name, p := range cases {
		task := mkTask()
		task.Spec.SharedStorage = []trainjobv1alpha1.StorageMount{{ClaimName: testPVCClaim, MountPath: p}}
		if _, err := w.ValidateCreate(context.Background(), task); err == nil {
			t.Fatalf("%s mount path %q must be rejected", name, p)
		}
	}
}

func TestCreateRejectsOverlappingMounts(t *testing.T) {
	w := &TrainTaskWebhook{}
	task := mkTask()
	task.Spec.SharedStorage = []trainjobv1alpha1.StorageMount{
		{ClaimName: "a", MountPath: testMount},
		{ClaimName: "b", MountPath: "/data/nested"},
	}
	if _, err := w.ValidateCreate(context.Background(), task); err == nil {
		t.Fatal("nested mounts must be rejected")
	}

	// Sibling paths are fine.
	task = mkTask()
	task.Spec.SharedStorage = []trainjobv1alpha1.StorageMount{
		{ClaimName: "a", MountPath: testMount},
		{ClaimName: "b", MountPath: "/data2"},
	}
	if _, err := w.ValidateCreate(context.Background(), task); err != nil {
		t.Fatalf("sibling mounts rejected: %v", err)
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
	for _, cpu := range []string{"0", "-1", "not-a-qty"} {
		tk := mkTask()
		tk.Spec.Resources.CPU = cpu
		if _, err := w.ValidateCreate(context.Background(), tk); err == nil {
			t.Fatalf("cpu %q must be rejected", cpu)
		}
	}
	for _, mem := range []string{"0", "-1Gi", "64GB"} {
		tk := mkTask()
		tk.Spec.Resources.Memory = mem
		if _, err := w.ValidateCreate(context.Background(), tk); err == nil {
			t.Fatalf("memory %q must be rejected", mem)
		}
	}
	tk := mkTask()
	tk.Spec.Resources.CPU = "4"
	tk.Spec.Resources.Memory = "16Gi"
	if _, err := w.ValidateCreate(context.Background(), tk); err != nil {
		t.Fatalf("valid resources rejected: %v", err)
	}
}

func TestCreateRejectsDevShmOverlap(t *testing.T) {
	w := &TrainTaskWebhook{}
	for _, p := range []string{"/dev/shm", "/dev/shm/cache", "/dev"} {
		tk := mkTask()
		tk.Spec.SharedStorage = []trainjobv1alpha1.StorageMount{{ClaimName: testPVCClaim, MountPath: p}}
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

	mutators := map[string]func(*trainjobv1alpha1.TrainTask){
		"workers":    func(tk *trainjobv1alpha1.TrainTask) { tk.Spec.Workers = 4 },
		"resources":  func(tk *trainjobv1alpha1.TrainTask) { tk.Spec.Resources.GPUsPerWorker = 2 },
		"gpuType":    func(tk *trainjobv1alpha1.TrainTask) { tk.Spec.GPUType = "H100" },
		"workingDir": func(tk *trainjobv1alpha1.TrainTask) { tk.Spec.WorkingDir = "/app" },
		"rdma":       func(tk *trainjobv1alpha1.TrainTask) { tk.Spec.RDMA = new(true) },
		"instanceTypeRef": func(tk *trainjobv1alpha1.TrainTask) {
			tk.Spec.InstanceTypeRef = testFlavorH100
		},
		"modelMounts": func(tk *trainjobv1alpha1.TrainTask) {
			tk.Spec.ModelMounts = []trainjobv1alpha1.ModelMountSpec{{ModelCache: testQwen2Cache}}
		},
		"env": func(tk *trainjobv1alpha1.TrainTask) {
			tk.Spec.Env = []corev1.EnvVar{{Name: "FOO", Value: "bar"}}
		},
		"terminationGracePeriodSeconds": func(tk *trainjobv1alpha1.TrainTask) {
			tk.Spec.TerminationGracePeriodSeconds = new(int64(120))
		},
		"debug.retainOnFailureSeconds": func(tk *trainjobv1alpha1.TrainTask) {
			tk.Spec.Debug = &trainjobv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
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
	oldWithDebug.Spec.Debug = &trainjobv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
	newTask := oldWithDebug.DeepCopy()
	newTask.Spec.Description = "updated note"
	newTask.Spec.Suspend = true
	newTask.Spec.ResumeToken = "resume-1"
	newTask.Spec.ExcludedNodes = []string{"gn-01"}
	newTask.Spec.Debug.Release = true
	newTask.Spec.FaultTolerance.MaxRestarts = 5
	ttl := int32(300)
	newTask.Spec.TTLSecondsAfterFinished = &ttl
	if _, err := w.ValidateUpdate(context.Background(), oldWithDebug, newTask); err != nil {
		t.Fatalf("mutable lifecycle/tolerance update rejected: %v", err)
	}
}

func TestValidateMultiRoleElasticSidecarsPortsDatasetsAndDebug(t *testing.T) {
	w := &TrainTaskWebhook{}

	// Valid multi-role + sidecar + dataset + debug + preflight.
	okTask := mkTask()
	okTask.Spec.Framework = trainjobv1alpha1.FrameworkRay
	okTask.Spec.CompletionPolicy = trainjobv1alpha1.CompletionPolicyLeader
	okTask.Spec.Roles = []trainjobv1alpha1.RoleSpec{
		{Name: "head", Replicas: 1, Command: []string{"ray start --head"}, Ports: []trainjobv1alpha1.ContainerPortSpec{{Name: "dash", ContainerPort: 8265, Expose: true}}},
		{Name: "worker", Replicas: 2, Command: []string{"ray start --address=$RAY_HEAD_ADDR"}},
	}
	okTask.Spec.Sidecars = []trainjobv1alpha1.SidecarSpec{
		{Name: "tb", Image: testBusyboxImage, Command: []string{"sleep 10"}, Ports: []trainjobv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}}},
	}
	okTask.Spec.DatasetMounts = []trainjobv1alpha1.DatasetMountSpec{
		{Name: "ds1", URI: "s3://bucket/prefix"},
	}
	okTask.Spec.PreflightCheck = &trainjobv1alpha1.PreflightCheckSpec{Enabled: true, TimeoutSeconds: 60}
	okTask.Spec.Debug = &trainjobv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
	if _, err := w.ValidateCreate(context.Background(), okTask); err != nil {
		t.Fatalf("valid multi-role task rejected: %v", err)
	}

	// Roles + Elastic mutually exclusive.
	badCombo := okTask.DeepCopy()
	badCombo.Spec.Elastic = &trainjobv1alpha1.ElasticSpec{MinWorkers: 1, MaxWorkers: 2}
	if _, err := w.ValidateCreate(context.Background(), badCombo); err == nil {
		t.Fatal("roles+elastic must be rejected")
	}

	// Duplicate role names rejected.
	dupRole := okTask.DeepCopy()
	dupRole.Spec.Roles[1].Name = "head"
	if _, err := w.ValidateCreate(context.Background(), dupRole); err == nil {
		t.Fatal("duplicate role names must be rejected")
	}

	// Sidecar colliding with reserved preflight container name rejected.
	badSidecar := mkTask()
	badSidecar.Spec.Sidecars = []trainjobv1alpha1.SidecarSpec{
		{Name: "trainjob-preflight", Image: testBusyboxImage, Command: []string{"sleep 10"}},
	}
	if _, err := w.ValidateCreate(context.Background(), badSidecar); err == nil {
		t.Fatal("sidecar colliding with reserved preflight name must be rejected")
	}

	// Invalid debug hold window (< 60s) rejected.
	badDebug := mkTask()
	badDebug.Spec.Debug = &trainjobv1alpha1.DebugSpec{RetainOnFailureSeconds: 10}
	if _, err := w.ValidateCreate(context.Background(), badDebug); err == nil {
		t.Fatal("retainOnFailureSeconds < 60 must be rejected")
	}

	// Dataset URI overlap with sharedStorage rejected.
	overlapDS := mkTask()
	overlapDS.Spec.SharedStorage = []trainjobv1alpha1.StorageMount{{ClaimName: "pvc", MountPath: "/datasets"}}
	overlapDS.Spec.DatasetMounts = []trainjobv1alpha1.DatasetMountSpec{{Name: "ds1", URI: "s3://b/p"}}
	if _, err := w.ValidateCreate(context.Background(), overlapDS); err == nil {
		t.Fatal("overlapping dataset mountPath must be rejected")
	}
}
