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

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

const (
	testBusyboxImg = "busybox:1.36"
	testSleepCmd   = "sleep 10"
)

func baseTask() *trainingv1alpha1.TrainTask {
	return &trainingv1alpha1.TrainTask{
		Name:      "t",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "pytorch/pytorch:2.4",
			Command: []string{"torchrun train.py"},
			Workers: 1,
			RunID:   1,
		},
	}
}

func TestCrossContainerExposedPortCollisionsB05(t *testing.T) {
	// Main port + Sidecar exposed port sharing same port number must be rejected.
	tk := baseTask()
	tk.Spec.Ports = []trainingv1alpha1.ContainerPortSpec{{Name: "ui", ContainerPort: 6006, Expose: true}}
	tk.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "tb", Image: testBusyboxImg, Command: []string{testSleepCmd},
		Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
	}}
	if errs := ValidateTrainTaskCreate(tk, Options{}); len(errs) == 0 {
		t.Fatal("B05: exposed port number collision between main and sidecar must be rejected")
	}

	// Same exposed port name across main and sidecar must be rejected.
	tk2 := baseTask()
	tk2.Spec.Ports = []trainingv1alpha1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9090, Expose: true}}
	tk2.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name: "exp", Image: testBusyboxImg, Command: []string{testSleepCmd},
		Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9091, Expose: true}},
	}}
	if errs := ValidateTrainTaskCreate(tk2, Options{}); len(errs) == 0 {
		t.Fatal("B05: exposed port name collision between main and sidecar must be rejected")
	}

	// Distinct exposed ports across multi-role and sidecar succeed.
	tk3 := baseTask()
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

func TestDatasetURISchemeAllowlistAndCSIDriverCheck(t *testing.T) {
	badURIs := []string{
		"http://169.254.169.254/latest/meta-data",
		"file:///etc/passwd",
		"s3://ak:sk@bucket/path",
		"s3://bucket/path;rm -rf /",
	}
	for _, u := range badURIs {
		tk := baseTask()
		tk.Spec.DatasetMounts = []trainingv1alpha1.DatasetMountSpec{{Name: "ds", URI: u}}
		if errs := ValidateTrainTaskCreate(tk, Options{}); len(errs) == 0 {
			t.Fatalf("unsafe dataset URI %q must be rejected", u)
		}
	}

	// Valid s3:// URI rejected when RequireDatasetCSIDriver=true and DatasetCSIDriver=="".
	tk := baseTask()
	tk.Spec.DatasetMounts = []trainingv1alpha1.DatasetMountSpec{{Name: "ds", URI: "s3://bucket/prefix"}}
	if errs := ValidateTrainTaskCreate(tk, Options{RequireDatasetCSIDriver: true, DatasetCSIDriver: ""}); len(errs) == 0 {
		t.Fatal("CSI URI mount without configured DatasetCSIDriver must be rejected when required")
	}
	csiOpts := Options{RequireDatasetCSIDriver: true, DatasetCSIDriver: "s3.csi.aws.com"}
	if errs := ValidateTrainTaskCreate(tk, csiOpts); len(errs) != 0 {
		t.Fatalf("valid CSI URI mount rejected: %v", errs)
	}
}

func TestConfigMountItemPathAndDebugRetainValidation(t *testing.T) {
	tk := baseTask()
	tk.Spec.ConfigMounts = []trainingv1alpha1.ConfigMount{{
		ConfigMapName: "cfg",
		MountPath:     "/etc/cfg",
		Items:         []corev1.KeyToPath{{Key: "a", Path: "../escape"}},
	}}
	if errs := ValidateTrainTaskCreate(tk, Options{}); len(errs) == 0 {
		t.Fatal("configMount items[].path traversal must be rejected")
	}

	tkDbg := baseTask()
	tkDbg.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 30}
	if errs := ValidateTrainTaskCreate(tkDbg, Options{}); len(errs) == 0 {
		t.Fatal("debug.retainOnFailureSeconds < 60 must be rejected")
	}
	tkDbg.Spec.Debug.RetainOnFailureSeconds = 20000
	if errs := ValidateTrainTaskCreate(tkDbg, Options{}); len(errs) == 0 {
		t.Fatal("debug.retainOnFailureSeconds > 14400 must be rejected")
	}

	// Update immutability: retainOnFailureSeconds frozen, release mutable.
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
}

func TestMountRootPathOverlapAndPreflightNUL(t *testing.T) {
	tk := baseTask()
	tk.Spec.SharedStorage = []trainingv1alpha1.StorageMount{
		{ClaimName: "p1", MountPath: "/"},
		{ClaimName: "p2", MountPath: "/data"},
	}
	if errs := ValidateTrainTaskCreate(tk, Options{}); len(errs) == 0 {
		t.Fatal("root mount / must be rejected")
	}

	tk2 := baseTask()
	tk2.Spec.PreflightCheck = &trainingv1alpha1.PreflightCheckSpec{
		Enabled:       true,
		CustomCommand: "echo hi\x00evil",
	}
	if errs := ValidateTrainTaskCreate(tk2, Options{}); len(errs) == 0 {
		t.Fatal("preflight customCommand with NUL byte must be rejected")
	}
}
