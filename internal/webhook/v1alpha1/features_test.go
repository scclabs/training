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
	"testing"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

const testBusyboxImage = "busybox"

func baseValidTask() *trainingv1alpha1.TrainTask {
	return &trainingv1alpha1.TrainTask{
		Name:      "demo",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "busybox:1.36",
			Command: []string{"echo hi"},
			Workers: 1,
			RunID:   1,
		},
	}
}

func TestWebhookNewFeatureValidations(t *testing.T) {
	ctx := context.Background()
	w := &TrainTaskWebhook{}

	// 1. Topology mutual exclusion.
	t1 := baseValidTask()
	t1.Spec.Topology = &trainingv1alpha1.TopologySpec{Required: "a", Preferred: "b"}
	if _, err := w.ValidateCreate(ctx, t1); err == nil {
		t.Fatalf("expected error when both topology.required and preferred are set")
	}

	// 2. Checkpoint dir must sit under a writable sharedStorage mount.
	t2 := baseValidTask()
	t2.Spec.SharedStorage = []trainingv1alpha1.StorageMount{
		{ClaimName: "ro-data", MountPath: testMount, ReadOnly: true},
	}
	t2.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: testMount + "/ckpt"}
	if _, err := w.ValidateCreate(ctx, t2); err == nil {
		t.Fatalf("expected error when checkpoint.dir is under readOnly storage")
	}
	t2.Spec.SharedStorage[0].ReadOnly = false
	if _, err := w.ValidateCreate(ctx, t2); err != nil {
		t.Fatalf("expected valid writable checkpoint.dir, got %v", err)
	}

	// 3. Cross-type mount overlap rejected (configMounts vs scratchMounts).
	t3 := baseValidTask()
	t3.Spec.ConfigMounts = []trainingv1alpha1.ConfigMount{
		{ConfigMapName: "cm", MountPath: "/opt/cfg"},
	}
	t3.Spec.ScratchMounts = []trainingv1alpha1.ScratchMount{
		{MountPath: "/opt/cfg/sub"},
	}
	if _, err := w.ValidateCreate(ctx, t3); err == nil {
		t.Fatalf("expected overlap rejection between configMounts and scratchMounts")
	}

	// 4. Custom serviceAccountName blocked unless enabled.
	t4 := baseValidTask()
	t4.Spec.ServiceAccountName = "ml-sa"
	if _, err := w.ValidateCreate(ctx, t4); err == nil {
		t.Fatalf("expected serviceAccountName rejection when disabled")
	}
	wAllowSA := &TrainTaskWebhook{AllowCustomServiceAccount: true}
	if _, err := wAllowSA.ValidateCreate(ctx, t4); err != nil {
		t.Fatalf("expected serviceAccountName allowed when enabled, got %v", err)
	}

	// 5. CHECKPOINT_DIR env override rejected.
	t5 := baseValidTask()
	t5.Spec.Env = []corev1.EnvVar{{Name: "CHECKPOINT_DIR", Value: "/tmp"}}
	if _, err := w.ValidateCreate(ctx, t5); err == nil {
		t.Fatalf("expected CHECKPOINT_DIR env override to be rejected")
	}

	// 6. InitContainer named "node" rejected.
	t6 := baseValidTask()
	t6.Spec.InitContainers = []trainingv1alpha1.InitContainerSpec{
		{Name: "node", Image: testBusyboxImage, Command: []string{"true"}},
	}
	if _, err := w.ValidateCreate(ctx, t6); err == nil {
		t.Fatalf("expected initContainer named 'node' to be rejected")
	}

	// 7. New worker fields frozen within same runID, mutable on runID increment.
	oldT := baseValidTask()
	newT := baseValidTask()
	newT.Spec.RuntimeClassName = "nvidia"
	if _, err := w.ValidateUpdate(ctx, oldT, newT); err == nil {
		t.Fatalf("expected runtimeClassName mutation within same runID to be rejected")
	}
	newT.Spec.RunID = 2
	if _, err := w.ValidateUpdate(ctx, oldT, newT); err != nil {
		t.Fatalf("expected runtimeClassName mutation on runID++ to succeed, got %v", err)
	}
}
