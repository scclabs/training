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

func validTask() *trainingv1alpha1.TrainTask {
	return &trainingv1alpha1.TrainTask{
		Name: "train-demo", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "pytorch/pytorch:2.4",
			Command: []string{"python", "train.py"},
			RunID:   1,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     "worker",
				Replicas: 2,
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("8"),
					corev1.ResourceMemory: resource.MustParse("32Gi"),
				},
			}},
		},
	}
}

func TestWebhookCreateAndUpdateImmutability(t *testing.T) {
	ctx := context.Background()
	w := &TrainTaskWebhook{}

	base := validTask()
	if _, err := w.ValidateCreate(ctx, base); err != nil {
		t.Fatalf("expected valid task create, got %v", err)
	}

	// Mutable fields allowed within same runID.
	mut := base.DeepCopy()
	mut.Spec.Suspend = true
	mut.Spec.ExcludedNodes = []string{"node-bad"}
	mut.Spec.FaultTolerance.FastFailExitCodes = []int32{2, 127}
	mut.Spec.FaultTolerance.StartupTimeoutSeconds = new(int64(1800))
	if _, err := w.ValidateUpdate(ctx, base, mut); err != nil {
		t.Fatalf("expected mutable update allowed, got %v", err)
	}

	// Semantic resource equality allowed within same runID.
	semSame := base.DeepCopy()
	semSame.Spec.Roles[0].Resources[corev1.ResourceCPU] = resource.MustParse("8000m")
	if _, err := w.ValidateUpdate(ctx, base, semSame); err != nil {
		t.Fatalf("expected semantically equal resources allowed, got %v", err)
	}

	// Changing frozen field within same runID rejected; incrementing runID allowed.
	frozen := base.DeepCopy()
	frozen.Spec.Roles[0].Replicas = 4
	if _, err := w.ValidateUpdate(ctx, base, frozen); err == nil {
		t.Fatal("expected frozen field mutation rejected within same runID")
	}
	frozen.Spec.RunID = 2
	if _, err := w.ValidateUpdate(ctx, base, frozen); err != nil {
		t.Fatalf("expected frozen field change allowed with incremented runID, got %v", err)
	}

	// Decreasing runID rejected.
	dec := frozen.DeepCopy()
	dec.Spec.RunID = 1
	if _, err := w.ValidateUpdate(ctx, frozen, dec); err == nil {
		t.Fatal("expected decreasing runID rejected")
	}
}

func TestWebhookWarningsAndPolicyGuardrails(t *testing.T) {
	ctx := context.Background()
	w := &TrainTaskWebhook{
		RequireNonRoot:        true,
		DeniedPriorityClasses: []string{"system-cluster-critical", "system-node-critical"},
		AllowedRuntimeClasses: []string{"nvidia"},
		AllowedSchedulers:     []string{"volcano"},
	}

	tk := validTask()
	tk.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: "/checkpoints/run1"}
	tk.Spec.SecurityContext = &trainingv1alpha1.PodSecurityContextSpec{RunAsNonRoot: new(true)}
	tk.Spec.RuntimeClassName = "nvidia"
	tk.Spec.SchedulerName = "volcano"
	warnings, err := w.ValidateCreate(ctx, tk)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(warnings) < 1 {
		t.Fatalf("expected warning for local checkpoint without writable PVC, got %v", warnings)
	}

	// Denied PriorityClassName rejected.
	badPC := tk.DeepCopy()
	badPC.Spec.PriorityClassName = "system-node-critical"
	if _, err := w.ValidateCreate(ctx, badPC); err == nil {
		t.Fatal("expected denied priorityClassName to be rejected")
	}

	// Root user rejected under RequireNonRoot.
	badRoot := tk.DeepCopy()
	badRoot.Spec.SecurityContext = &trainingv1alpha1.PodSecurityContextSpec{RunAsUser: new(int64(0))}
	if _, err := w.ValidateCreate(ctx, badRoot); err == nil {
		t.Fatal("expected runAsUser=0 rejected under RequireNonRoot")
	}

	// Disallowed RuntimeClassName rejected.
	badRT := tk.DeepCopy()
	badRT.Spec.RuntimeClassName = "kata"
	if _, err := w.ValidateCreate(ctx, badRT); err == nil {
		t.Fatal("expected disallowed runtimeClassName rejected")
	}

	// Disallowed SchedulerName rejected.
	badSched := tk.DeepCopy()
	badSched.Spec.SchedulerName = "rogue-scheduler"
	if _, err := w.ValidateCreate(ctx, badSched); err == nil {
		t.Fatal("expected disallowed schedulerName rejected")
	}

	// DefaultQueueName forwards TAS spreadPolicy=Required warning on create and update.
	wQ := &TrainTaskWebhook{DefaultQueueName: "ondemand"}
	tasTask := validTask()
	tasTask.Spec.SpreadPolicy = trainingv1alpha1.SpreadPolicyRequired
	tasWarns, err := wQ.ValidateCreate(ctx, tasTask)
	if err != nil {
		t.Fatalf("unexpected error for queued spreadPolicy=Required: %v", err)
	}
	if len(tasWarns) == 0 {
		t.Fatal("expected TAS admission warning for queued multi-replica spreadPolicy=Required")
	}
	tasMut := tasTask.DeepCopy()
	tasMut.Spec.Suspend = true
	updWarns, err := wQ.ValidateUpdate(ctx, tasTask, tasMut)
	if err != nil {
		t.Fatalf("unexpected update error: %v", err)
	}
	if len(updWarns) == 0 {
		t.Fatal("expected TAS admission warning on update as well")
	}
}

func TestWebhookPassthroughFilteredWarnings(t *testing.T) {
	ctx := context.Background()
	tk := validTask()
	tk.Spec.Roles[0].PodLabels = map[string]string{
		"workspace.scclabs.dev/instance-type": "gpu-h100-8x",
	}
	tk.Spec.PodAnnotations = map[string]string{
		"modeldock.scclabs.dev/mounts": `[{"model":"qwen3","mountPath":"/models/qwen3"}]`,
		"datadock.scclabs.dev/mounts":  `[{"dataset":"alpaca","mountPath":"/datasets/alpaca"}]`,
	}

	// Only workspace.scclabs.dev/ allowed -> webhook accepts the task but warns on dropped annotations.
	wPartial := &TrainTaskWebhook{
		PassthroughLabelPrefixes: []string{"workspace.scclabs.dev/"},
	}
	warns, err := wPartial.ValidateCreate(ctx, tk)
	if err != nil {
		t.Fatalf("ValidateCreate should succeed with warning, got error: %v", err)
	}
	joined := strings.Join(warns, "\n")
	for _, want := range []string{
		"datadock.scclabs.dev/mounts",
		"modeldock.scclabs.dev/mounts",
		"--passthrough-label-prefixes",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("ValidateCreate warnings missing %q; got %v", want, warns)
		}
	}
	if strings.Contains(joined, "workspace.scclabs.dev/instance-type") {
		t.Fatalf("ValidateCreate warnings should not report allowlisted key: %v", warns)
	}

	mut := tk.DeepCopy()
	mut.Spec.Suspend = true
	updWarns, err := wPartial.ValidateUpdate(ctx, tk, mut)
	if err != nil {
		t.Fatalf("ValidateUpdate unexpected error: %v", err)
	}
	if !strings.Contains(strings.Join(updWarns, "\n"), "modeldock.scclabs.dev/mounts") {
		t.Fatalf("ValidateUpdate should also warn on dropped podAnnotations, got %v", updWarns)
	}

	// All three prefixes allowed -> zero passthrough warnings on create or update.
	wFull := &TrainTaskWebhook{
		PassthroughLabelPrefixes: []string{
			"workspace.scclabs.dev/",
			"modeldock.scclabs.dev/",
			"datadock.scclabs.dev/",
		},
	}
	fullWarns, err := wFull.ValidateCreate(ctx, tk)
	if err != nil {
		t.Fatalf("ValidateCreate with full allowlist failed: %v", err)
	}
	if strings.Contains(strings.Join(fullWarns, "\n"), "--passthrough-label-prefixes") {
		t.Fatalf("expected no passthrough warning when all prefixes allowed, got %v", fullWarns)
	}
}
