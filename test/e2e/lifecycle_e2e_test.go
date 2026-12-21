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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

// TestE2E_CoreLifecycle_Kueue_StartingSteps_Metering_Metrics covers:
//   - Removal of TrainTaskGroup CRD (verifies NoMatch on apiserver)
//   - Default Kueue queueing on native JobSet (suspend=true stays Queued, never Preempted)
//   - Allowed Kueue priority label + passthrough label forwarding
//   - All Starting sub-steps (AllocatingResources -> MountingStorage ->
//     PullingImage -> StartingContainers)
//   - Running -> Succeeded transition, O(1) MeteredSeconds tracking, WorkerSummary, status.roles[]
//   - Live Prometheus metrics scraping accuracy.
func TestE2E_CoreLifecycle_Kueue_StartingSteps_Metering_Metrics(t *testing.T) {
	ns := newTestNamespace(t, "core")
	mgr := startManager(t, managerOpts{
		watchNamespaces:          []string{ns},
		enableWebhook:            true,
		webhookNamespace:         ns,
		defaultQueueName:         e2eDefaultQueue,
		enforceDefaultQueue:      true,
		passthroughLabelPrefixes: []string{"team.example.com/", "workspace.scclabs.dev/"},
	})

	// 1. Confirm TrainTaskGroup CRD is completely gone.
	removedGrp := &unstructured.Unstructured{}
	removedGrp.SetGroupVersionKind(schema.GroupVersionKind{
		Group: trainingv1alpha1.GroupVersion.Group, Version: "v1alpha1", Kind: "TrainTaskGroup",
	})
	err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: "gone"}, removedGrp)
	if !meta.IsNoMatchError(err) {
		t.Fatalf("expected NoMatchError for removed TrainTaskGroup CRD, got %v", err)
	}

	// 2. Create 2-worker GPU TrainTask with allowed Kueue priority label + passthrough label.
	tk := &trainingv1alpha1.TrainTask{
		Name:      "core-job",
		Namespace: ns,
		Labels: map[string]string{
			render.KueueWorkloadPriorityClassLabel: "prio-guaranteed",
			"team.example.com/owner":               "ml-team",
		},
		Spec: e2eSingleRoleSpec(2, e2eTestCmd, e2eRes("4", e2eMem16Gi, 2)),
	}
	if err := e2eClient.Create(testCtx(t), tk); err != nil {
		t.Fatalf("create core TrainTask: %v", err)
	}

	// 3. Stays Queued while JobSet is created suspended with default queue & priority class.
	round1 := roundName(tk, 1, 1)
	js := waitJobSet(t, ns, round1)
	if js.Spec.Suspend == nil || !*js.Spec.Suspend {
		t.Fatalf("expected JobSet created suspended for Kueue, got %v", js.Spec.Suspend)
	}
	if js.Labels[render.QueueNameLabel] != e2eDefaultQueue {
		t.Fatalf("queue label = %q, want %q", js.Labels[render.QueueNameLabel], e2eDefaultQueue)
	}
	if js.Labels[render.KueueWorkloadPriorityClassLabel] != "prio-guaranteed" {
		t.Fatalf("priority label = %q, want prio-guaranteed", js.Labels[render.KueueWorkloadPriorityClassLabel])
	}
	if js.Labels["team.example.com/owner"] != "ml-team" {
		t.Fatalf("passthrough label missing on JobSet: %+v", js.Labels)
	}

	got := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseQueued)
	if got.Status.PreemptionCount != 0 {
		t.Fatalf("initial Kueue suspend miscounted as preemption: %d", got.Status.PreemptionCount)
	}

	// 4. Admit JobSet (Kueue unsuspend) and drive Starting substeps.
	js = setJobSetSuspend(t, ns, round1, false)
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseStarting)

	assertStep := func(podStatus corev1.PodStatus, wantStep string) {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: tk.Name, roundName: round1,
			runID: 1, round: 1, index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
			status: podStatus,
		})
		waitFor(t, "startingStep="+wantStep, func() (bool, error) {
			cur := getTask(t, ns, tk.Name)
			if cur.Status.StartingStep != wantStep {
				return false, fmt.Errorf("got step %q", cur.Status.StartingStep)
			}
			return true, nil
		})
	}

	assertStep(corev1.PodStatus{
		Phase: corev1.PodPending,
		Conditions: []corev1.PodCondition{{
			Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
		}},
	}, trainingv1alpha1.StepAllocatingResources)

	assertStep(corev1.PodStatus{
		Phase: corev1.PodPending,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  render.NodeContainerName,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
		}},
	}, trainingv1alpha1.StepMountingStorage)

	assertStep(corev1.PodStatus{
		Phase: corev1.PodPending,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  render.NodeContainerName,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePulling"}},
		}},
	}, trainingv1alpha1.StepPullingImage)

	assertStep(corev1.PodStatus{
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionFalse,
		}},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  render.NodeContainerName,
			Ready: false,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}},
	}, trainingv1alpha1.StepStartingContainers)

	// 5. Transition both workers to Running & Ready -> PhaseRunning.
	startTime := time.Now().Add(-3 * time.Second)
	for i, node := range []string{e2eNode0, e2eNode1} {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: tk.Name, roundName: round1,
			runID: 1, round: 1, index: i, nodeName: node, jobSetUID: js.UID,
			status: runningReadyPodStatus(startTime),
		})
	}
	running := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
	if running.Status.WorkerSummary == nil || running.Status.WorkerSummary.Ready != 2 || running.Status.ResolvedTotalGPUs != 4 {
		t.Fatalf("unexpected running status: workerSummary=%+v gpus=%d",
			running.Status.WorkerSummary, running.Status.ResolvedTotalGPUs)
	}
	if len(running.Status.Roles) != 1 || running.Status.Roles[0].Name != e2eRoleWorker || running.Status.Roles[0].GPUs != 2 {
		t.Fatalf("unexpected status.roles: %+v", running.Status.Roles)
	}
	if running.Status.SegmentStartedAt == nil {
		t.Fatal("expected segmentStartedAt to be open while Running")
	}

	// Verify live Prometheus metrics report 1 Running task and 4 active GPUs.
	waitFor(t, "Prometheus active metrics", func() (bool, error) {
		body := mgr.scrapeMetrics(t)
		v1, ok1 := extractMetricValue(body, `training_tasks{phase="Running"}`)
		v2, ok2 := extractMetricValue(body, `training_active_gpus `)
		if !ok1 || v1 < 1 || !ok2 || v2 < 4 {
			return false, fmt.Errorf("running=%v active_gpus=%v", v1, v2)
		}
		return true, nil
	})

	// 6. Let the round run >= 1s so MeteredSeconds records a positive window, then complete JobSet.
	time.Sleep(1100 * time.Millisecond)
	completeJobSet(t, ns, round1, true)
	done := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if done.Status.Reason != trainingv1alpha1.ReasonSucceeded {
		t.Fatalf("reason = %q, want Succeeded", done.Status.Reason)
	}
	if done.Status.SegmentStartedAt != nil || done.Status.MeteredSeconds < 1 {
		t.Fatalf("expected closed runtime window with meteredSeconds >= 1, got startedAt=%v metered=%d",
			done.Status.SegmentStartedAt, done.Status.MeteredSeconds)
	}
	assertNoTaskServices(t, ns, tk.Name)
}

// TestE2E_MultiRole_TargetRoleSuccessPolicy_Sidecar_Endpoints_Cleanup covers:
//   - Multi-role task (head + worker) with successPolicy.targetRoles=[head]
//   - Native sidecar (targetRoles=[head]) + exposed ports -> ClusterIP Service + status.endpoints[]
//   - Follower deletion after head exit 0 NOT misclassified as Preempted
//   - Automatic Service cleanup on Succeeded.
func TestE2E_MultiRole_TargetRoleSuccessPolicy_Sidecar_Endpoints_Cleanup(t *testing.T) {
	ns := newTestNamespace(t, "multirole")
	startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	tk := &trainingv1alpha1.TrainTask{
		Name: "ray-rlhf", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			SuccessPolicy: &trainingv1alpha1.SuccessPolicySpec{
				Operator:    trainingv1alpha1.SuccessPolicyOperatorAll,
				TargetRoles: []string{e2eRoleHead},
			},
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      e2eRoleHead,
					Replicas:  1,
					Script:    "ray start --head && python train.py",
					Resources: e2eRes("2", "4Gi", 0),
					Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: "dashboard", ContainerPort: 8265, Expose: true}},
				},
				{
					Name:      e2eRoleWorker,
					Replicas:  2,
					Script:    "ray start --address=${PET_MASTER_ADDR}:6379 --block",
					Resources: e2eRes("4", e2eMem16Gi, 1),
				},
			},
			Sidecars: []trainingv1alpha1.SidecarSpec{{
				Name:   "tensorboard",
				Image:  e2eTestImage,
				Script: "tensorboard --logdir=/logs",
				Roles:  []string{e2eRoleHead},
				Ports:  []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), tk); err != nil {
		t.Fatalf("create multi-role task: %v", err)
	}

	round1 := roundName(tk, 1, 1)
	js := waitJobSet(t, ns, round1)
	if len(js.Spec.ReplicatedJobs) != 2 {
		t.Fatalf("expected 2 ReplicatedJobs, got %d", len(js.Spec.ReplicatedJobs))
	}
	if sp := js.Spec.SuccessPolicy; sp == nil || len(sp.TargetReplicatedJobs) != 1 ||
		sp.TargetReplicatedJobs[0] != e2eRoleHead {
		t.Fatalf("unexpected target-role SuccessPolicy: %+v", sp)
	}

	// Verify ClusterIP Service exposes both 8265 and 6006 and status.endpoints[] is populated.
	var svcs corev1.ServiceList
	waitFor(t, "exposed Service created", func() (bool, error) {
		if err := e2eClient.List(testCtx(t), &svcs,
			client.InNamespace(ns), client.MatchingLabels{render.TaskLabel: tk.Name}); err != nil {
			return false, err
		}
		return len(svcs.Items) == 1 && len(svcs.Items[0].Spec.Ports) == 2, nil
	})
	now := time.Now().Add(-2 * time.Second)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: round1, runID: 1, round: 1,
		role: e2eRoleHead, index: 0, nodeName: e2eNode0, jobSetUID: js.UID, status: runningReadyPodStatus(now),
	})
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: round1, runID: 1, round: 1,
		role: e2eRoleWorker, index: 0, nodeName: e2eNode1, jobSetUID: js.UID, status: runningReadyPodStatus(now),
	})
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: round1, runID: 1, round: 1,
		role: e2eRoleWorker, index: 1, nodeName: e2eNode2, jobSetUID: js.UID, status: runningReadyPodStatus(now),
	})
	running := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
	if len(running.Status.Endpoints) != 2 || running.Status.ResolvedTotalGPUs != 2 {
		t.Fatalf("unexpected multi-role running status: endpoints=%+v gpus=%d",
			running.Status.Endpoints, running.Status.ResolvedTotalGPUs)
	}

	// Leader exits 0; JobSet terminates follower pods -> must NOT trigger Preempted.
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: round1, runID: 1, round: 1,
		role: e2eRoleHead, index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  render.NodeContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
			}},
		},
	})
	completeJobSet(t, ns, round1, true)

	done := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if done.Status.PreemptionCount != 0 {
		t.Fatalf("leader completion miscounted as preemption: %d", done.Status.PreemptionCount)
	}
	assertNoTaskServices(t, ns, tk.Name)
}

// TestE2E_DeclarativeLifecycle_And_KubectlTrainingCLI verifies the real compiled
// kubectl-training CLI across list, stop, resume, continue, and rerun.
func TestE2E_DeclarativeLifecycle_And_KubectlTrainingCLI(t *testing.T) {
	ns := newTestNamespace(t, "cli")
	startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	tk := &trainingv1alpha1.TrainTask{
		Name:      "cli-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  1,
				Script:    e2eTestCmd,
				Resources: e2eRes("4", e2eMem8Gi, 0),
				Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), tk); err != nil {
		t.Fatalf("create cli TrainTask: %v", err)
	}

	r1Name := roundName(tk, 1, 1)
	js1 := waitJobSet(t, ns, r1Name)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r1Name, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js1.UID,
		status: runningReadyPodStatus(time.Now().Add(-3 * time.Second)),
	})
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)

	// 1. `kubectl-training list` shows QUEUE header and Running task.
	listOut, err := runCLI(t, "list", "-n", ns)
	if err != nil || !strings.Contains(listOut, "QUEUE") || !strings.Contains(listOut, "cli-job") || !strings.Contains(listOut, "Running") {
		t.Fatalf("kubectl-training list unexpected output (%v):\n%s", err, listOut)
	}

	// 2. `kubectl-training stop` -> Stopped and cleans up round 1 JobSet & Service.
	if out, err := runCLI(t, "stop", tk.Name, "-n", ns); err != nil {
		t.Fatalf("kubectl-training stop failed: %v\n%s", err, out)
	}
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseStopped)
	assertNoTaskJobSets(t, ns, tk.Name)
	assertNoTaskServices(t, ns, tk.Name)

	// 3. `kubectl-training continue` resumes under same runID=1, round=2 -> Succeeded.
	if out, err := runCLI(t, "continue", tk.Name, "-n", ns); err != nil {
		t.Fatalf("kubectl-training continue (resume) failed: %v\n%s", err, out)
	}
	r2Name := roundName(tk, 1, 2)
	js2 := waitJobSet(t, ns, r2Name)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r2Name, runID: 1, round: 2,
		index: 0, nodeName: e2eNode0, jobSetUID: js2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, r2Name, true)
	afterR2 := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if afterR2.Status.RunID != 1 || afterR2.Status.Round != 2 {
		t.Fatalf("unexpected run/round after resume: %d/%d", afterR2.Status.RunID, afterR2.Status.Round)
	}

	// 4. `kubectl-training continue` from terminal Succeeded triggers resumeToken -> runID=1, round=3.
	if out, err := runCLI(t, "continue", tk.Name, "-n", ns); err != nil {
		t.Fatalf("kubectl-training continue (terminal) failed: %v\n%s", err, out)
	}
	r3Name := roundName(tk, 1, 3)
	js3 := waitJobSet(t, ns, r3Name)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r3Name, runID: 1, round: 3,
		index: 0, nodeName: e2eNode0, jobSetUID: js3.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, r3Name, true)
	afterR3 := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if afterR3.Status.RunID != 1 || afterR3.Status.Round != 3 || afterR3.Status.ObservedResumeToken == "" {
		t.Fatalf("unexpected status after terminal continue: run=%d round=%d token=%q",
			afterR3.Status.RunID, afterR3.Status.Round, afterR3.Status.ObservedResumeToken)
	}

	// 5. `kubectl-training rerun` increments runID=2, deletes old run 1 JobSets, resets metering.
	if out, err := runCLI(t, "rerun", tk.Name, "-n", ns); err != nil {
		t.Fatalf("kubectl-training rerun failed: %v\n%s", err, out)
	}
	r21Name := roundName(tk, 2, 1)
	js21 := waitJobSet(t, ns, r21Name)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r21Name, runID: 2, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js21.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, r21Name, true)
	afterRerun := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if afterRerun.Status.RunID != 2 || afterRerun.Status.Round != 1 ||
		afterRerun.Status.SegmentStartedAt != nil || afterRerun.Status.CompletionTime == nil {
		t.Fatalf("unexpected status after rerun: run=%d round=%d startedAt=%v completion=%v",
			afterRerun.Status.RunID, afterRerun.Status.Round, afterRerun.Status.SegmentStartedAt, afterRerun.Status.CompletionTime)
	}
	var remainingJS jobsetv1alpha2.JobSetList
	if err := e2eClient.List(testCtx(t), &remainingJS,
		client.InNamespace(ns), client.MatchingLabels{render.TaskLabel: tk.Name}); err != nil {
		t.Fatalf("list JobSets: %v", err)
	}
	for i := range remainingJS.Items {
		if remainingJS.Items[i].Labels[render.RunIDLabel] == "1" {
			t.Fatalf("orphan runID=1 JobSet %s remained after rerun", remainingJS.Items[i].Name)
		}
	}
}

// TestE2E_DebugHold_And_ReportWorker covers:
//   - DebugHolding entry & early release via kubectl-training release-debug
//   - User report-worker exclusion and standard SuspectedNodeFault K8s Event.
func TestE2E_DebugHold_And_ReportWorker(t *testing.T) {
	ns := newTestNamespace(t, "features")
	startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	// --- A. DebugHolding + declarative release ---
	debugTask := &trainingv1alpha1.TrainTask{
		Name: "debug-hold-job", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Roles:          []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: "exit 42"}},
			Debug:          &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))},
		},
	}
	if err := e2eClient.Create(testCtx(t), debugTask); err != nil {
		t.Fatalf("create debug task: %v", err)
	}
	dRound := roundName(debugTask, 1, 1)
	dJS := waitJobSet(t, ns, dRound)
	start := time.Now().Add(-10 * time.Second)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: debugTask.Name, roundName: dRound, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: dJS.UID, debugHold: true,
		status: runningReadyPodStatus(start),
	})
	waitTaskPhase(t, ns, debugTask.Name, trainingv1alpha1.PhaseRunning)

	// Container exits non-zero inside wrapper -> Ready becomes false while Running.
	mt := metav1.NewTime(start)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: debugTask.Name, roundName: dRound, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: dJS.UID, debugHold: true,
		status: corev1.PodStatus{
			Phase:     corev1.PodRunning,
			StartTime: &mt,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodReady, Status: corev1.ConditionFalse,
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:    render.NodeContainerName,
				Ready:   false,
				Started: new(true),
				State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: mt}},
			}},
		},
	})
	held := waitTaskPhase(t, ns, debugTask.Name, trainingv1alpha1.PhaseDebugHolding)
	if held.Status.DebugHoldUntil == nil {
		t.Fatal("expected status.debugHoldUntil to be set in DebugHolding")
	}

	if out, err := runCLI(t, "release-debug", debugTask.Name, "-n", ns); err != nil {
		t.Fatalf("release-debug failed: %v\n%s", err, out)
	}
	failed := waitTaskPhase(t, ns, debugTask.Name, trainingv1alpha1.PhaseFailed)
	if failed.Status.Reason != trainingv1alpha1.ReasonRestartsExhausted {
		t.Fatalf("reason = %q, want RestartsExhausted", failed.Status.Reason)
	}

	// --- B. User report-worker node exclusion + standard SuspectedNodeFault Event ---
	exclTask := &trainingv1alpha1.TrainTask{
		Name: "node-exclude-job", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Roles:          []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 2, Script: e2eTestCmd}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(2))},
		},
	}
	if err := e2eClient.Create(testCtx(t), exclTask); err != nil {
		t.Fatalf("create exclTask: %v", err)
	}
	eR1 := roundName(exclTask, 1, 1)
	eJS1 := waitJobSet(t, ns, eR1)
	now := time.Now().Add(-2 * time.Second)
	for i, node := range []string{e2eNode0, e2eNode2} {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: exclTask.Name, roundName: eR1, runID: 1, round: 1,
			index: i, nodeName: node, jobSetUID: eJS1.UID, status: runningReadyPodStatus(now),
		})
	}
	waitTaskPhase(t, ns, exclTask.Name, trainingv1alpha1.PhaseRunning)

	// User excludes worker 1's node via `kubectl-training report-worker`.
	if out, err := runCLI(t, "report-worker", exclTask.Name, "1", "-n", ns); err != nil {
		t.Fatalf("report-worker failed: %v\n%s", err, out)
	}
	eR2 := roundName(exclTask, 1, 2)
	eJS2 := waitJobSet(t, ns, eR2)
	assertNodeExcludedInAffinity(t, eJS2, e2eNode2)
	for i, node := range []string{e2eNode0, e2eNode1} {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: exclTask.Name, roundName: eR2, runID: 1, round: 2,
			index: i, nodeName: node, jobSetUID: eJS2.UID, status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
		})
	}
	waitTaskPhase(t, ns, exclTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, eR2, true)

	eDone := waitTaskPhase(t, ns, exclTask.Name, trainingv1alpha1.PhaseSucceeded)
	if !slices.Contains(eDone.Status.ExcludedNodes, e2eNode2) || eDone.Status.NodeFailureCount != 1 || eDone.Status.RestartCount != 0 {
		t.Fatalf("unexpected report-worker recovery: excluded=%v nf=%d restarts=%d",
			eDone.Status.ExcludedNodes, eDone.Status.NodeFailureCount, eDone.Status.RestartCount)
	}
	assertRedactedSuspectedNodeEvent(t, ns, exclTask.Name, e2eNode2, "")
}

// TestE2E_StandaloneConfig_ExternalWebhookReadback_And_ResourceDefaults covers:
//   - Zero-external-CRD YAML --config loading (tolerationByResource, defaultEnvByResource,
//     rdmaResourceName, defaultWorkerCPU/Memory)
//   - External Mutating Webhook (e.g. Workspace) mutating JobSet container resources & nodeSelector
//     via role.podLabels, with controller reading back effective resources into status.roles[]
//     and status.resolvedTotalGPUs without mutating user spec.
func TestE2E_StandaloneConfig_ExternalWebhookReadback_And_ResourceDefaults(t *testing.T) {
	ns := newTestNamespace(t, "cfg-readback")

	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	cfgYAML := fmt.Sprintf(`
rdmaResourceName: %s
rdmaPerWorker: 2
tolerationByResource: "nvidia.com/gpu=nvidia.com/gpu,amd.com/gpu=amd.com/gpu"
defaultEnvByResource:
  nvidia.com/gpu:
    TORCH_NCCL_ASYNC_ERROR_HANDLING: "1"
    NCCL_IB_DISABLE: "0"
defaultWorkerCPU: "2"
defaultWorkerMemory: "4Gi"
`, e2eRDMAResource)
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatalf("write config yaml: %v", err)
	}
	startManager(t, managerOpts{
		configFile:               cfgPath,
		watchNamespaces:          []string{ns},
		enableWebhook:            true,
		webhookNamespace:         ns,
		passthroughLabelPrefixes: []string{"workspace.scclabs.dev/"},
	})

	// 1. Standalone GPU task gets RDMA, tolerationByResource, and defaultEnvByResource automatically.
	gpuTask := &trainingv1alpha1.TrainTask{
		Name:      "standalone-gpu-defaults",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			RDMA:  new(true),
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  1,
				Script:    e2eTestCmd,
				Resources: e2eRes("8", "32Gi", 2),
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), gpuTask); err != nil {
		t.Fatalf("create gpuTask: %v", err)
	}
	gR1 := roundName(gpuTask, 1, 1)
	gJS := waitJobSet(t, ns, gR1)
	gPodSpec := gJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if gPodSpec.Containers[0].Resources.Limits[e2eRDMAResource] != resource.MustParse("2") {
		t.Fatalf("expected %s=2, got %+v", e2eRDMAResource, gPodSpec.Containers[0].Resources.Limits)
	}
	assertEnvEquals(t, gPodSpec.Containers[0].Env, "NCCL_IB_DISABLE", "0")
	assertEnvEquals(t, gPodSpec.Containers[0].Env, "TORCH_NCCL_ASYNC_ERROR_HANDLING", "1")
	if !slices.ContainsFunc(gPodSpec.Tolerations, func(tol corev1.Toleration) bool {
		return tol.Key == "nvidia.com/gpu" && tol.Operator == corev1.TolerationOpExists
	}) {
		t.Fatalf("expected nvidia.com/gpu toleration from tolerationByResource, got %+v", gPodSpec.Tolerations)
	}

	// 2. Role with podLabels for external webhook (e.g. Workspace) and empty user resources.
	extTask := &trainingv1alpha1.TrainTask{
		Name:      "external-webhook-readback",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  1,
				Script:    e2eTestCmd,
				PodLabels: map[string]string{"workspace.scclabs.dev/instance-type": "h100-4x"},
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), extTask); err != nil {
		t.Fatalf("create extTask: %v", err)
	}
	eR1 := roundName(extTask, 1, 1)
	eJS := waitJobSet(t, ns, eR1)
	podMeta := eJS.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	if podMeta.Labels["workspace.scclabs.dev/instance-type"] != "h100-4x" {
		t.Fatalf("role.podLabels missing on JobSet pod template: %+v", podMeta.Labels)
	}

	// Simulate an external Mutating Webhook injecting 4 GPUs + GPU product nodeSelector onto the JobSet.
	waitFor(t, "simulate external webhook mutation on JobSet", func() (bool, error) {
		var live jobsetv1alpha2.JobSet
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: eR1}, &live); err != nil {
			return false, err
		}
		orig := live.DeepCopy()
		ps := &live.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
		ps.NodeSelector = map[string]string{render.GPULabel: e2eGPUModel}
		mutRes := corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("16"),
			corev1.ResourceMemory: resource.MustParse("64Gi"),
			render.GPUKey:         resource.MustParse("4"),
		}
		ps.Containers[0].Resources.Requests = mutRes.DeepCopy()
		ps.Containers[0].Resources.Limits = mutRes.DeepCopy()
		return e2eClient.Patch(testCtx(t), &live, client.MergeFrom(orig)) == nil, nil
	})

	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: extTask.Name, roundName: eR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: eJS.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})

	// Controller must read back the mutated JobSet resources into status.resolvedTotalGPUs & status.roles[].
	waitFor(t, "status readback reflects external webhook resources", func() (bool, error) {
		cur := getTask(t, ns, extTask.Name)
		if cur.Status.Phase != trainingv1alpha1.PhaseRunning {
			return false, fmt.Errorf("phase=%s", cur.Status.Phase)
		}
		if cur.Status.ResolvedTotalGPUs != 4 {
			return false, fmt.Errorf("resolvedTotalGPUs=%d want 4", cur.Status.ResolvedTotalGPUs)
		}
		if len(cur.Status.Roles) != 1 || cur.Status.Roles[0].GPUs != 4 || cur.Status.Roles[0].GPUType != e2eGPUModel {
			return false, fmt.Errorf("status.roles=%+v", cur.Status.Roles)
		}
		if len(cur.Spec.Roles[0].Resources) != 0 {
			return false, fmt.Errorf("user spec.roles[0].resources was mutated: %+v", cur.Spec.Roles[0].Resources)
		}
		return true, nil
	})

	completeJobSet(t, ns, eR1, true)
	waitTaskPhase(t, ns, extTask.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskServices(t, ns, extTask.Name)
}
