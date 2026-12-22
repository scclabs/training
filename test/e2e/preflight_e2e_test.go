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
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
)

// TestE2E_InPlacePreflight_LifecycleAndAntiPoisoning verifies the full end-to-end
// in-place preflight lifecycle against a real envtest kube-apiserver, real manager
// process, real ValidatingWebhook, and real kubectl-training CLI:
//   - StartingStep transitions to PreflightCheck while Started=false
//   - Minority hardware preflight failure excludes the bad node under NodeFailure budget,
//     skips meteredSeconds & DebugHolding, emits redacted SuspectedNodeFault(PreflightHardwareFault)
//     with tenant-pod provenance, and reschedules round 2 excluding that node
//   - Round 2 passes preflight -> PhaseRunning, records training_preflight_results_total{result="passed"}
//   - FailFast failurePolicy transitions directly to terminal Failed(PreflightFailed) without retry.
func TestE2E_InPlacePreflight_LifecycleAndAntiPoisoning(t *testing.T) {
	ns := newTestNamespace(t, "preflight")
	mgr := startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
		runtimeImage:     "ghcr.io/scclabs/training:v0.11.2",
		extraArgs:        []string{"--preflight-settle-seconds=1"},
	})

	badNode := createTestNode(t, "pf-bad")
	goodNode1 := createTestNode(t, "pf-good1")
	goodNode2 := createTestNode(t, "pf-good2")
	goodNode3 := createTestNode(t, "pf-good3")
	goodNode4 := createTestNode(t, "pf-good4")

	// Webhook rejects args-only role when spec.preflight is explicitly enabled.
	badArgsTask := &trainingv1alpha1.TrainTask{
		ObjectMeta: metav1.ObjectMeta{Name: "pf-args-only", Namespace: ns},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:     e2eTestImage,
			Preflight: &trainingv1alpha1.PreflightSpec{TimeoutSeconds: 60},
			Roles:     []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Args: []string{"--train"}}},
		},
	}
	if err := e2eClient.Create(testCtx(t), badArgsTask); err == nil {
		t.Fatal("expected webhook to reject spec.preflight on args-only role")
	}

	// 4-replica task with built-in preflight + DebugHolding (must be skipped on preflight failure).
	task := &trainingv1alpha1.TrainTask{
		ObjectMeta: metav1.ObjectMeta{Name: "pf-lifecycle", Namespace: ns},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Debug: &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 600},
			Preflight: &trainingv1alpha1.PreflightSpec{
				TimeoutSeconds: 180,
				Checks:         &trainingv1alpha1.PreflightBuiltinChecks{GPU: new(true)},
			},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  4,
				Script:    e2eTestCmd,
				Resources: e2eRes("4", e2eMem16Gi, 8),
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), task); err != nil {
		t.Fatalf("create preflight TrainTask: %v", err)
	}

	r1 := roundName(task, 1, 1)
	js1 := waitJobSet(t, ns, r1)
	mainC := js1.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0]
	if len(mainC.Command) < 2 || mainC.Command[0] != runtimehelper.RuntimeBinaryPath || mainC.Command[1] != "preflight-run" {
		t.Fatalf("expected preflight-run wrapper on rendered JobSet, got: %v", mainC.Command)
	}

	// Simulate all 4 pods Running with Started=false (preflight in progress).
	startedFalse := false
	nodesR1 := []string{goodNode1, badNode, goodNode2, goodNode3}
	for i, n := range nodesR1 {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: task.Name, roundName: r1, runID: 1, round: 1,
			index: i, nodeName: n, jobSetUID: js1.UID,
			status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{{
					Type: corev1.PodReady, Status: corev1.ConditionFalse,
				}},
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:    render.NodeContainerName,
					Ready:   false,
					Started: &startedFalse,
					State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
				}},
			},
		})
	}

	waitFor(t, "StartingStep=PreflightCheck", func() (bool, error) {
		var cur trainingv1alpha1.TrainTask
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: task.Name}, &cur); err != nil {
			return false, err
		}
		if cur.Status.Phase != trainingv1alpha1.PhaseStarting || cur.Status.StartingStep != trainingv1alpha1.StepPreflightCheck {
			return false, fmt.Errorf("phase=%s step=%s", cur.Status.Phase, cur.Status.StartingStep)
		}
		return true, nil
	})

	statusOut, err := runCLI(t, "status", task.Name, "-n", ns)
	if err != nil || !strings.Contains(statusOut, "Starting (PreflightCheck)") {
		t.Fatalf("kubectl-training status should display Starting (PreflightCheck), err=%v out:\n%s", err, statusOut)
	}

	// Minority failure: pod 1 on badNode fails built-in GPU preflight with secret in detail.
	failEnv := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Class:    runtimehelper.PreflightClassHardware,
		Check:    "gpu",
		ExitCode: 1,
		Detail:   "expected >=8 GPUs, found 7 token=pf-secret-12345",
	})
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: task.Name, roundName: r1, runID: 1, round: 1,
		index: 1, nodeName: badNode, jobSetUID: js1.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   1,
					Message:    failEnv,
					FinishedAt: metav1.NewTime(time.Now().Add(-2 * time.Second)),
				}},
			}},
		},
	})

	// Expect SuspectedNodeFault(PreflightHardwareFault, tenant-pod, redacted) and Round 2 excluding badNode.
	assertRedactedSuspectedNodeEvent(t, ns, task.Name, badNode, "pf-secret-12345")
	r2 := roundName(task, 1, 2)
	js2 := waitJobSet(t, ns, r2)
	assertNodeExcludedInAffinity(t, js2, badNode)

	var afterR1 trainingv1alpha1.TrainTask
	if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: task.Name}, &afterR1); err != nil {
		t.Fatalf("get task after round 1: %v", err)
	}
	if afterR1.Status.NodeFailureCount != 1 || afterR1.Status.RestartCount != 0 || afterR1.Status.MeteredSeconds != 0 {
		t.Fatalf("expected NodeFailureCount=1 RestartCount=0 MeteredSeconds=0, got node=%d restart=%d metered=%d",
			afterR1.Status.NodeFailureCount, afterR1.Status.RestartCount, afterR1.Status.MeteredSeconds)
	}
	if !slices.Contains(afterR1.Status.ExcludedNodes, badNode) {
		t.Fatalf("expected %s in status.excludedNodes, got %v", badNode, afterR1.Status.ExcludedNodes)
	}

	// Verify event provenance annotation is explicitly tenant-pod.
	waitFor(t, "PreflightHardwareFault event provenance", func() (bool, error) {
		var evList eventsv1.EventList
		if err := e2eClient.List(testCtx(t), &evList, client.InNamespace(ns)); err != nil {
			return false, err
		}
		for i := range evList.Items {
			ev := &evList.Items[i]
			if ev.Reason == "SuspectedNodeFault" &&
				ev.Regarding.Name == task.Name &&
				ev.Annotations[controller.EvidenceSourceAnnotation] == controller.EvidenceSourceTenantPod &&
				strings.Contains(ev.Note, "reason=PreflightHardwareFault") {
				return true, nil
			}
		}
		return false, fmt.Errorf("PreflightHardwareFault event with tenant-pod annotation not found")
	})

	// Round 2 passes preflight on healthy nodes -> PhaseRunning & preflight metrics recorded.
	nodesR2 := []string{goodNode1, goodNode2, goodNode3, goodNode4}
	for i, n := range nodesR2 {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: task.Name, roundName: r2, runID: 1, round: 2,
			index: i, nodeName: n, jobSetUID: js2.UID,
			status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
		})
	}
	waitTaskPhase(t, ns, task.Name, trainingv1alpha1.PhaseRunning)

	waitFor(t, "preflight metrics exported", func() (bool, error) {
		body := mgr.scrapeMetrics(t)
		failedCnt, okF := extractMetricValue(body, `training_preflight_results_total{class="hardware",result="failed"}`)
		passedCnt, okP := extractMetricValue(body, `training_preflight_results_total{class="all",result="passed"}`)
		if !okF || failedCnt < 1 || !okP || passedCnt < 1 {
			return false, fmt.Errorf("failed=%v(%v) passed=%v(%v)", failedCnt, okF, passedCnt, okP)
		}
		return true, nil
	})
	completeJobSet(t, ns, r2, true)
	waitTaskPhase(t, ns, task.Name, trainingv1alpha1.PhaseSucceeded)

	// FailFast policy task terminates immediately as Failed(PreflightFailed) without retrying.
	ffTask := &trainingv1alpha1.TrainTask{
		ObjectMeta: metav1.ObjectMeta{Name: "pf-failfast", Namespace: ns},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Preflight: &trainingv1alpha1.PreflightSpec{
				FailurePolicy: trainingv1alpha1.PreflightFailurePolicyFailFast,
			},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  1,
				Script:    e2eTestCmd,
				Resources: e2eRes("4", e2eMem16Gi, 1),
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), ffTask); err != nil {
		t.Fatalf("create FailFast task: %v", err)
	}
	ffR1 := roundName(ffTask, 1, 1)
	ffJS := waitJobSet(t, ns, ffR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: ffTask.Name, roundName: ffR1, runID: 1, round: 1,
		index: 0, nodeName: badNode, jobSetUID: ffJS.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 1,
					Message: runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
						Class: runtimehelper.PreflightClassHardware, Check: "rdma", ExitCode: 1, Detail: "no active RDMA ports",
					}),
					FinishedAt: metav1.Now(),
				}},
			}},
		},
	})
	ffDone := waitTaskPhase(t, ns, ffTask.Name, trainingv1alpha1.PhaseFailed)
	if ffDone.Status.Reason != trainingv1alpha1.ReasonPreflightFailed || ffDone.Status.Round != 1 {
		t.Fatalf("expected FailFast terminal Failed(PreflightFailed) at round 1, got reason=%s round=%d",
			ffDone.Status.Reason, ffDone.Status.Round)
	}
}
