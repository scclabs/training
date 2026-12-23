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

package validation_test

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/validation"
)

const (
	testPFRoleWorker   = "worker"
	testPFRoleLauncher = "launcher"
	testTrainArg       = "--train"
)

func basePreflightTask() *trainingv1alpha1.TrainTask {
	return &trainingv1alpha1.TrainTask{
		Name:      "pf-job",
		Namespace: "default",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: "pytorch/pytorch:2.5",
			RunID: 1,
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: testPFRoleWorker, Replicas: 2, Script: "torchrun train.py"},
				{Name: testPFRoleLauncher, Replicas: 1, Command: []string{"mpirun", "./run"}},
			},
		},
	}
}

func TestValidatePreflight(t *testing.T) {
	t.Run("valid builtin and custom script", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Preflight = &trainingv1alpha1.PreflightSpec{
			Roles:        []string{testPFRoleWorker},
			CommandRoles: []string{testPFRoleLauncher},
			Checks: &trainingv1alpha1.PreflightBuiltinChecks{
				GPU:             new(true),
				RDMA:            new(true),
				MinRDMAPorts:    8,
				MinRDMARateGbps: 200,
				Storage:         new(true),
			},
			Script:         "echo ok",
			TimeoutSeconds: 180,
			FailurePolicy:  trainingv1alpha1.PreflightFailurePolicyIsolateAndRetry,
		}
		if errs := validation.ValidateTrainTaskCreate(tk, validation.Options{}); len(errs) > 0 {
			t.Fatalf("unexpected validation errors: %v", errs)
		}
	})

	t.Run("valid disabled opt-out", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Preflight = &trainingv1alpha1.PreflightSpec{Disabled: true}
		if errs := validation.ValidateTrainTaskCreate(tk, validation.Options{RuntimeImageDisabled: true}); len(errs) > 0 {
			t.Fatalf("disabled=true should pass even when runtimeImage disabled, got: %v", errs)
		}
	})

	t.Run("rejects disabled combined with fields", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Preflight = &trainingv1alpha1.PreflightSpec{
			Disabled: true,
			Script:   "echo bad",
		}
		if errs := validation.ValidateTrainTaskCreate(tk, validation.Options{}); len(errs) == 0 {
			t.Fatal("expected error when disabled=true combined with script")
		}
	})

	t.Run("rejects runtime image disabled", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Preflight = &trainingv1alpha1.PreflightSpec{TimeoutSeconds: 60}
		errs := validation.ValidateTrainTaskCreate(tk, validation.Options{RuntimeImageDisabled: true})
		if len(errs) == 0 || !strings.Contains(errs.ToAggregate().Error(), "runtime-image") {
			t.Fatalf("expected runtime-image forbidden error, got: %v", errs)
		}
	})

	t.Run("rejects args without command", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Preflight = &trainingv1alpha1.PreflightSpec{Args: []string{"--check"}}
		if errs := validation.ValidateTrainTaskCreate(tk, validation.Options{}); len(errs) == 0 {
			t.Fatal("expected error for preflight.args without preflight.command")
		}
	})

	t.Run("rejects commandRoles without command or script", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Preflight = &trainingv1alpha1.PreflightSpec{CommandRoles: []string{testPFRoleLauncher}}
		if errs := validation.ValidateTrainTaskCreate(tk, validation.Options{}); len(errs) == 0 {
			t.Fatal("expected error for commandRoles without command or script")
		}
	})

	t.Run("rejects unknown roles and out-of-range bounds", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Preflight = &trainingv1alpha1.PreflightSpec{
			Roles:          []string{"ghost"},
			TimeoutSeconds: 5,
			FailurePolicy:  "InvalidPolicy",
			Checks: &trainingv1alpha1.PreflightBuiltinChecks{
				MinRDMAPorts:    99,
				MinRDMARateGbps: 9999,
			},
		}
		errs := validation.ValidateTrainTaskCreate(tk, validation.Options{})
		if len(errs) < 5 {
			t.Fatalf("expected >=5 errors, got %d: %v", len(errs), errs)
		}
	})

	t.Run("rejects args-only role when targeted by preflight", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Roles = []trainingv1alpha1.RoleSpec{
			{Name: testPFRoleWorker, Replicas: 2, Args: []string{testTrainArg}},
		}
		tk.Spec.Preflight = &trainingv1alpha1.PreflightSpec{TimeoutSeconds: 60}
		errs := validation.ValidateTrainTaskCreate(tk, validation.Options{})
		if len(errs) == 0 || !strings.Contains(errs.ToAggregate().Error(), "ENTRYPOINT") {
			t.Fatalf("expected ENTRYPOINT rejection for args-only role, got: %v", errs)
		}
	})

	t.Run("frozen within same runID and mutable on runID increment", func(t *testing.T) {
		oldTask := basePreflightTask()
		oldTask.Spec.Preflight = &trainingv1alpha1.PreflightSpec{TimeoutSeconds: 120}
		newTask := oldTask.DeepCopy()
		newTask.Spec.Preflight.TimeoutSeconds = 240
		if errs := validation.ValidateTrainTaskUpdate(oldTask, newTask, validation.Options{}); len(errs) == 0 {
			t.Fatal("expected immutability error when mutating preflight within same runID")
		}
		newTask.Spec.RunID = 2
		if errs := validation.ValidateTrainTaskUpdate(oldTask, newTask, validation.Options{}); len(errs) > 0 {
			t.Fatalf("expected preflight change allowed on runID increment, got: %v", errs)
		}
	})

	t.Run("rejects overriding reserved TRAINING_PREFLIGHT_RESULT_FILE env", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Env = []corev1.EnvVar{{Name: "TRAINING_PREFLIGHT_RESULT_FILE", Value: "/tmp/x"}}
		if errs := validation.ValidateTrainTaskCreate(tk, validation.Options{}); len(errs) == 0 {
			t.Fatal("expected reserved env rejection for TRAINING_PREFLIGHT_RESULT_FILE")
		}
	})

	t.Run("warns when cluster default preflight skips GPU args-only role", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Roles = []trainingv1alpha1.RoleSpec{
			{
				Name:      testPFRoleWorker,
				Replicas:  4,
				Args:      []string{testTrainArg},
				Resources: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
			},
		}
		warns := validation.CollectWarnings(tk, validation.Options{DefaultPreflightMinReplicas: 2})
		if !strings.Contains(strings.Join(warns, "\n"), "default preflight") {
			t.Fatalf("expected default preflight skip warning, got: %v", warns)
		}
	})

	t.Run("does not warn default preflight skip for CPU-only args-only role", func(t *testing.T) {
		tk := basePreflightTask()
		tk.Spec.Roles = []trainingv1alpha1.RoleSpec{
			{
				Name:      testPFRoleWorker,
				Replicas:  4,
				Args:      []string{testTrainArg},
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
			},
		}
		warns := validation.CollectWarnings(tk, validation.Options{DefaultPreflightMinReplicas: 2})
		if strings.Contains(strings.Join(warns, "\n"), "default preflight") {
			t.Fatalf("CPU-only role should not emit default preflight skip warning, got: %v", warns)
		}
	})
}
