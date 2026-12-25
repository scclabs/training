//go:build e2e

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

package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/diagnosis"
	"github.com/scclabs/training/internal/enhancer"
	"github.com/scclabs/training/internal/inject"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
)

func registerEnhancerWebhooks(t *testing.T, ns string, port int, caPEM []byte) func() {
	t.Helper()
	seq := e2eNSSeq.Add(1)
	failPolicy := admissionregistrationv1.Fail
	sideEffects := admissionregistrationv1.SideEffectClassNone
	matchPolicy := admissionregistrationv1.Equivalent
	nsScope := admissionregistrationv1.NamespacedScope

	nsSel := &metav1.LabelSelector{
		MatchLabels: map[string]string{"kubernetes.io/metadata.name": ns},
	}
	podEnabledNSSel := &metav1.LabelSelector{
		MatchLabels: map[string]string{
			"kubernetes.io/metadata.name": ns,
			enhancer.LabelPodEnabled:      "true",
		},
	}
	labeledPodMutSel := &metav1.LabelSelector{
		MatchLabels: map[string]string{enhancer.AnnEnabled: "true"},
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{Key: jobsetv1alpha2.JobSetNameKey, Operator: metav1.LabelSelectorOpDoesNotExist},
			{Key: render.TaskLabel, Operator: metav1.LabelSelectorOpDoesNotExist},
		},
	}
	nsPodMutSel := &metav1.LabelSelector{
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{Key: jobsetv1alpha2.JobSetNameKey, Operator: metav1.LabelSelectorOpDoesNotExist},
			{Key: render.TaskLabel, Operator: metav1.LabelSelectorOpDoesNotExist},
		},
	}
	labeledPodValSel := &metav1.LabelSelector{
		MatchLabels: map[string]string{enhancer.AnnEnabled: "true"},
	}

	mJobSetURL := fmt.Sprintf("https://127.0.0.1:%d%s", port, enhancer.PathMutateJobSet)
	mPodURL := fmt.Sprintf("https://127.0.0.1:%d%s", port, enhancer.PathMutatePod)
	vJobSetURL := fmt.Sprintf("https://127.0.0.1:%d%s", port, enhancer.PathValidateJobSet)
	vPodURL := fmt.Sprintf("https://127.0.0.1:%d%s", port, enhancer.PathValidatePod)

	mutCfg := &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("e2e-enhancer-mut-%s-%d", ns, seq)},
		Webhooks: []admissionregistrationv1.MutatingWebhook{
			{
				Name:                    "mjobset.enhancer.training.scclabs.dev",
				AdmissionReviewVersions: []string{"v1"},
				SideEffects:             &sideEffects,
				FailurePolicy:           &failPolicy,
				MatchPolicy:             &matchPolicy,
				NamespaceSelector:       nsSel,
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					URL:      &mJobSetURL,
					CABundle: caPEM,
				},
				Rules: []admissionregistrationv1.RuleWithOperations{{
					Operations: []admissionregistrationv1.OperationType{
						admissionregistrationv1.Create,
						admissionregistrationv1.Update,
					},
					Rule: admissionregistrationv1.Rule{
						APIGroups:   []string{"jobset.x-k8s.io"},
						APIVersions: []string{"v1alpha2"},
						Resources:   []string{"jobsets"},
						Scope:       &nsScope,
					},
				}},
			},
			{
				Name:                    "mpod.enhancer.training.scclabs.dev",
				AdmissionReviewVersions: []string{"v1"},
				SideEffects:             &sideEffects,
				FailurePolicy:           &failPolicy,
				MatchPolicy:             &matchPolicy,
				NamespaceSelector:       nsSel,
				ObjectSelector:          labeledPodMutSel,
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					URL:      &mPodURL,
					CABundle: caPEM,
				},
				Rules: []admissionregistrationv1.RuleWithOperations{{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
					Rule: admissionregistrationv1.Rule{
						APIGroups:   []string{""},
						APIVersions: []string{"v1"},
						Resources:   []string{"pods"},
						Scope:       &nsScope,
					},
				}},
			},
			{
				Name:                    "mpod-ns.enhancer.training.scclabs.dev",
				AdmissionReviewVersions: []string{"v1"},
				SideEffects:             &sideEffects,
				FailurePolicy:           &failPolicy,
				MatchPolicy:             &matchPolicy,
				NamespaceSelector:       podEnabledNSSel,
				ObjectSelector:          nsPodMutSel,
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					URL:      &mPodURL,
					CABundle: caPEM,
				},
				Rules: []admissionregistrationv1.RuleWithOperations{{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
					Rule: admissionregistrationv1.Rule{
						APIGroups:   []string{""},
						APIVersions: []string{"v1"},
						Resources:   []string{"pods"},
						Scope:       &nsScope,
					},
				}},
			},
		},
	}

	valCfg := &admissionregistrationv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("e2e-enhancer-val-%s-%d", ns, seq)},
		Webhooks: []admissionregistrationv1.ValidatingWebhook{
			{
				Name:                    "vjobset.enhancer.training.scclabs.dev",
				AdmissionReviewVersions: []string{"v1"},
				SideEffects:             &sideEffects,
				FailurePolicy:           &failPolicy,
				MatchPolicy:             &matchPolicy,
				NamespaceSelector:       nsSel,
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					URL:      &vJobSetURL,
					CABundle: caPEM,
				},
				Rules: []admissionregistrationv1.RuleWithOperations{{
					Operations: []admissionregistrationv1.OperationType{
						admissionregistrationv1.Create,
						admissionregistrationv1.Update,
					},
					Rule: admissionregistrationv1.Rule{
						APIGroups:   []string{"jobset.x-k8s.io"},
						APIVersions: []string{"v1alpha2"},
						Resources:   []string{"jobsets"},
						Scope:       &nsScope,
					},
				}},
			},
			{
				Name:                    "vpod.enhancer.training.scclabs.dev",
				AdmissionReviewVersions: []string{"v1"},
				SideEffects:             &sideEffects,
				FailurePolicy:           &failPolicy,
				MatchPolicy:             &matchPolicy,
				NamespaceSelector:       nsSel,
				ObjectSelector:          labeledPodValSel,
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					URL:      &vPodURL,
					CABundle: caPEM,
				},
				Rules: []admissionregistrationv1.RuleWithOperations{{
					Operations: []admissionregistrationv1.OperationType{
						admissionregistrationv1.Create,
						admissionregistrationv1.Update,
					},
					Rule: admissionregistrationv1.Rule{
						APIGroups:   []string{""},
						APIVersions: []string{"v1"},
						Resources:   []string{"pods", "pods/ephemeralcontainers"},
						Scope:       &nsScope,
					},
				}},
			},
			{
				Name:                    "vpod-ns.enhancer.training.scclabs.dev",
				AdmissionReviewVersions: []string{"v1"},
				SideEffects:             &sideEffects,
				FailurePolicy:           &failPolicy,
				MatchPolicy:             &matchPolicy,
				NamespaceSelector:       podEnabledNSSel,
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					URL:      &vPodURL,
					CABundle: caPEM,
				},
				Rules: []admissionregistrationv1.RuleWithOperations{{
					Operations: []admissionregistrationv1.OperationType{
						admissionregistrationv1.Create,
						admissionregistrationv1.Update,
					},
					Rule: admissionregistrationv1.Rule{
						APIGroups:   []string{""},
						APIVersions: []string{"v1"},
						Resources:   []string{"pods", "pods/ephemeralcontainers"},
						Scope:       &nsScope,
					},
				}},
			},
		},
	}

	if err := e2eClient.Create(testCtx(t), mutCfg); err != nil {
		t.Fatalf("create enhancer MutatingWebhookConfiguration: %v", err)
	}
	if err := e2eClient.Create(testCtx(t), valCfg); err != nil {
		t.Fatalf("create enhancer ValidatingWebhookConfiguration: %v", err)
	}
	cleanup := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = e2eClient.Delete(ctx, mutCfg)
		_ = e2eClient.Delete(ctx, valCfg)
	}
	t.Cleanup(cleanup)
	return cleanup
}

func TestE2E_DualTrackEnhancerAndTrainTaskCoexistence(t *testing.T) {
	ctx := testCtx(t)
	ns := newTestNamespace(t, "enhancer")

	// Label namespace to opt external JobSets into enhancer + default preflight + guardrails.
	var nsObj corev1.Namespace
	if err := e2eClient.Get(ctx, types.NamespacedName{Name: ns}, &nsObj); err != nil {
		t.Fatal(err)
	}
	nsObj.Labels[enhancer.AnnEnabled] = "true"
	nsObj.Labels[enhancer.AnnPreflight] = "auto"
	nsObj.Labels[enhancer.AnnGuardrails] = "enforce"
	if err := e2eClient.Update(ctx, &nsObj); err != nil {
		t.Fatal(err)
	}

	proc := startManager(t, managerOpts{
		watchNamespaces:       []string{ns},
		enableWebhook:         true,
		webhookNamespace:      ns,
		runtimeImage:          "registry.local/training:test",
		deniedPriorityClasses: []string{"system-cluster-critical"},
		extraArgs: []string{
			"--enable-traintask=true",
			"--enable-enhancer=true",
			"--enhancer-default-preflight=true",
			"--enhancer-enforce-guardrails=true",
			"--preflight-settle-seconds=0",
		},
	})
	registerEnhancerWebhooks(t, ns, proc.webhookPort, proc.webhookCAPEM)

	// 1. Create an external JobSet (as Kubeflow Trainer v2 would create for a TrainJob).
	rawJS := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kf-pytorch-job",
			Namespace: ns,
			Annotations: map[string]string{
				enhancer.AnnHostfile:                 "OpenMPI",
				enhancer.AnnSSH:                      "builtin",
				enhancer.AnnDebugHoldSeconds:         "300",
				enhancer.AnnFastFailExitCodes:        "2,127",
				enhancer.AnnIgnorePreemptionRestarts: "true",
				enhancer.AnnExposePorts:              "node:8080:Leader:metrics:http",
			},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			Suspend: new(true),
			FailurePolicy: &jobsetv1alpha2.FailurePolicy{
				MaxRestarts: 3,
			},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name:     "node",
				Replicas: 1,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Completions: new(int32(2)),
						Parallelism: new(int32(2)),
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyNever,
								Containers: []corev1.Container{{
									Name:    "node",
									Image:   e2eTestImage,
									Command: []string{"torchrun", "--nnodes=2", "train.py"},
									Resources: corev1.ResourceRequirements{
										Limits: corev1.ResourceList{
											render.GPUKey: resource.MustParse("8"),
										},
									},
								}},
							},
						},
					},
				},
			}},
		},
	}
	if err := e2eClient.Create(ctx, rawJS); err != nil {
		t.Fatalf("create external JobSet: %v", err)
	}

	var persisted jobsetv1alpha2.JobSet
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: rawJS.Name}, &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted.Labels[render.ManagedByLabel] != enhancer.ManagedByValue ||
		persisted.Annotations[enhancer.EnhancerAppliedAnnotation] != "true" ||
		persisted.Annotations[enhancer.AutoSSHSecretAnnotation] == "" {
		t.Fatalf("JobSet missing enhancer metadata: labels=%v anns=%v", persisted.Labels, persisted.Annotations)
	}
	c0 := persisted.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0]
	if len(c0.Command) < 2 || c0.Command[0] != runtimehelper.RuntimeBinaryPath || c0.Command[1] != "preflight-run" {
		t.Fatalf("JobSet container not wrapped with preflight-run: %v", c0.Command)
	}
	if persisted.Spec.FailurePolicy == nil || len(persisted.Spec.FailurePolicy.Rules) != 2 {
		t.Fatalf("JobSet missing injected FailurePolicy rules: %+v", persisted.Spec.FailurePolicy)
	}

	// 2. Simulate Kubeflow Trainer v2 Server-Side Apply UPDATE (unmutated template) + Kueue suspend=false.
	ssaUpdate := persisted.DeepCopy()
	ssaUpdate.Spec.Suspend = new(false)
	ssaUpdate.Spec.ReplicatedJobs[0].Template = rawJS.Spec.ReplicatedJobs[0].Template
	ssaUpdate.Spec.FailurePolicy.Rules = nil
	if err := e2eClient.Update(ctx, ssaUpdate); err != nil {
		t.Fatalf("simulated Trainer SSA UPDATE failed: %v", err)
	}
	var afterSSA jobsetv1alpha2.JobSet
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: rawJS.Name}, &afterSSA); err != nil {
		t.Fatal(err)
	}
	if afterSSA.Spec.Suspend == nil || *afterSSA.Spec.Suspend {
		t.Fatal("expected Kueue spec.suspend=false to be preserved after SSA UPDATE")
	}
	if len(afterSSA.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.InitContainers) == 0 ||
		afterSSA.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.InitContainers[0].Name != naming.ReservedContainerBootstrap {
		t.Fatal("expected training-bootstrap initContainer preserved across SSA UPDATE")
	}
	if len(afterSSA.Spec.FailurePolicy.Rules) != 2 {
		t.Fatalf("expected FailurePolicy rules preserved across SSA UPDATE, got %+v", afterSSA.Spec.FailurePolicy.Rules)
	}

	// 3. Verify EnhancerReconciler creates auto SSH Secret and endpoint Service automatically.
	sshSecretName := persisted.Annotations[enhancer.AutoSSHSecretAnnotation]
	waitFor(t, "auto SSH Secret and enhancer endpoint Service created", func() (bool, error) {
		var sec corev1.Secret
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: sshSecretName}, &sec); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		if sec.Immutable == nil || !*sec.Immutable || len(sec.OwnerReferences) != 1 || sec.OwnerReferences[0].UID != persisted.UID {
			return false, fmt.Errorf("unexpected auto SSH secret metadata: %+v", sec)
		}
		var svc corev1.Service
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "kf-pytorch-job-node-svc"}, &svc); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		if len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != 8080 {
			return false, fmt.Errorf("unexpected enhancer Service ports: %+v", svc.Spec.Ports)
		}
		return true, nil
	})

	// 4. Simulate minority preflight hardware failure on one JobSet pod -> SuspectedNodeFault Event.
	failMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Check: "gpu", Class: runtimehelper.PreflightClassHardware, ExitCode: 10, Detail: "Xid 79 during preflight",
	})
	badPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kf-pytorch-job-node-0-0",
			Namespace: ns,
			Labels: map[string]string{
				render.ManagedByLabel:                enhancer.ManagedByValue,
				jobsetv1alpha2.JobSetNameKey:         rawJS.Name,
				jobsetv1alpha2.ReplicatedJobNameKey:  "node",
				batchv1.JobCompletionIndexAnnotation: "0",
			},
			Annotations: map[string]string{
				enhancer.TargetContainerAnnotation:  "node",
				enhancer.PreflightEnabledAnnotation: "true",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   e2eNode0,
			Containers: []corev1.Container{{Name: "node", Image: e2eTestImage}},
		},
	}
	if err := e2eClient.Create(ctx, badPod); err != nil {
		t.Fatal(err)
	}
	badPod.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: "node",
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   10,
					Message:    failMsg,
					FinishedAt: metav1.Now(),
				},
			},
		}},
	}
	if err := e2eClient.Status().Update(ctx, badPod); err != nil {
		t.Fatal(err)
	}

	waitFor(t, "SuspectedNodeFault Warning Event emitted for e2eNode0", func() (bool, error) {
		var evList corev1.EventList
		if err := e2eClient.List(ctx, &evList, client.InNamespace(ns)); err != nil {
			return false, err
		}
		for i := range evList.Items {
			ev := &evList.Items[i]
			if ev.Reason == diagnosis.SuspectedNodeFaultReason &&
				ev.Related != nil && ev.Related.Kind == "Node" && ev.Related.Name == e2eNode0 &&
				ev.Annotations[diagnosis.EvidenceSourceAnnotation] == diagnosis.EvidenceSourceTenantPod {
				return true, nil
			}
		}
		return false, nil
	})

	// 5. Verify standalone labeled Pod enhancement + guardrail rejection of privileged Pod.
	goodPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "volcano-worker-0",
			Namespace: ns,
			Labels: map[string]string{
				enhancer.AnnEnabled:   "true",
				"volcano.sh/job-name": "vc-demo",
			},
			Annotations: map[string]string{
				enhancer.AnnPreflightScript:  "echo ok",
				enhancer.AnnDebugHoldSeconds: "120",
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   e2eTestImage,
				Command: []string{"python3", "train.py"},
			}},
		},
	}
	if err := e2eClient.Create(ctx, goodPod); err != nil {
		t.Fatalf("create enhanced standalone Pod: %v", err)
	}
	var gotPod corev1.Pod
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: goodPod.Name}, &gotPod); err != nil {
		t.Fatal(err)
	}
	if gotPod.Labels[render.ManagedByLabel] != enhancer.ManagedByValue ||
		gotPod.Annotations[inject.DebugHoldAnnotation] != "true" ||
		len(gotPod.Spec.InitContainers) != 1 ||
		gotPod.Spec.InitContainers[0].Name != naming.ReservedContainerBootstrap {
		t.Fatalf("standalone Pod not mutated cleanly: labels=%v anns=%v inits=%+v",
			gotPod.Labels, gotPod.Annotations, gotPod.Spec.InitContainers)
	}

	privPod := goodPod.DeepCopy()
	privPod.Name = "evil-privileged-pod"
	privPod.ResourceVersion = ""
	privPod.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: new(true)}
	err := e2eClient.Create(ctx, privPod)
	if err == nil || (!apierrors.IsForbidden(err) && !strings.Contains(err.Error(), "privileged")) {
		t.Fatalf("expected guardrail webhook to deny privileged Pod, got err=%v", err)
	}

	// Attempt to bypass namespace guardrails via guardrails=off annotation must be DENIED.
	bypassPod := privPod.DeepCopy()
	bypassPod.Name = "evil-guardrail-off-pod"
	bypassPod.Annotations[enhancer.AnnGuardrails] = "off"
	if err := e2eClient.Create(ctx, bypassPod); err == nil {
		t.Fatal("expected guardrails=off bypass attempt to be denied")
	}

	// Attempt to bypass guardrails by spoofing training.scclabs.dev/task without Job OwnerReference must be DENIED.
	spoofPod := privPod.DeepCopy()
	spoofPod.Name = "evil-spoof-task-pod"
	spoofPod.Labels[render.TaskLabel] = "spoofed-task"
	if err := e2eClient.Create(ctx, spoofPod); err == nil {
		t.Fatal("expected task-label spoofed bare Pod to be denied")
	}

	// 6. Create a real TrainTask in the exact same enhanced namespace -> zero cross-talk / double-processing.
	tk := &trainingv1alpha1.TrainTask{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "coexist-task",
			Namespace: ns,
		},
		Spec: e2eSingleRoleSpec(1, "echo train", e2eRes("1", "1Gi", 0)),
	}
	if err := e2eClient.Create(ctx, tk); err != nil {
		t.Fatalf("create TrainTask in enhanced namespace: %v", err)
	}
	jsName := roundName(tk, 1, 1)
	waitFor(t, "TrainTask JobSet untouched by Enhancer", func() (bool, error) {
		var ttJS jobsetv1alpha2.JobSet
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: jsName}, &ttJS); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		if ttJS.Labels[render.ManagedByLabel] != render.ManagedByValue {
			return false, fmt.Errorf("TrainTask JobSet managed-by corrupted: %q", ttJS.Labels[render.ManagedByLabel])
		}
		if ttJS.Annotations[enhancer.EnhancerAppliedAnnotation] != "" {
			return false, fmt.Errorf("TrainTask JobSet must NEVER be mutated by Enhancer")
		}
		return true, nil
	})

	// 7. Verify Enhancer Prometheus metrics are exported.
	metricsBody := proc.scrapeMetrics(t)
	for _, wantMetric := range []string{
		`training_enhancer_mutations_total{feature="preflight",kind="JobSet"}`,
		`training_enhancer_mutations_total{feature="ssh",kind="JobSet"}`,
		`training_enhancer_mutations_total{feature="failure_policy",kind="JobSet"}`,
		`training_enhancer_suspected_faults_total{kind="JobSet",reason="PreflightHardwareFault"}`,
	} {
		if !strings.Contains(metricsBody, wantMetric) {
			t.Errorf("metrics output missing %q", wantMetric)
		}
	}

	// 8. Complete the external JobSet and confirm enhancer endpoint Service is cleaned up.
	var latestJS jobsetv1alpha2.JobSet
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: rawJS.Name}, &latestJS); err != nil {
		t.Fatal(err)
	}
	latestJS.Status.Conditions = []metav1.Condition{{
		Type:               string(jobsetv1alpha2.JobSetCompleted),
		Status:             metav1.ConditionTrue,
		Reason:             "AllJobsCompleted",
		LastTransitionTime: metav1.Now(),
	}}
	if err := e2eClient.Status().Update(ctx, &latestJS); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "enhancer endpoint Service deleted on JobSet completion", func() (bool, error) {
		var svc corev1.Service
		err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "kf-pytorch-job-node-svc"}, &svc)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
}

func TestE2E_PureEnhancerModeMetricsEndpointHealthy(t *testing.T) {
	ns := newTestNamespace(t, "pure-enhancer")
	proc := startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
		runtimeImage:     "registry.local/training:test",
		extraArgs: []string{
			"--enable-traintask=false",
			"--enable-enhancer=true",
		},
	})
	// Regression for C1: typed-nil *metrics.Store previously caused HTTP 500 on every /metrics scrape.
	body := proc.scrapeMetrics(t)
	if !strings.Contains(body, "go_goroutines") {
		t.Fatalf("expected valid Prometheus metrics in pure-enhancer mode, got len=%d", len(body))
	}
}
