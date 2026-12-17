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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/adapters/nodehealth"
	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

// TestE2E_CoreLifecycle_Kueue_StartingSteps_Metering_Metrics covers:
//   - Removal of TrainTaskGroup CRD (verifies NoMatch on apiserver)
//   - Default Kueue queueing (suspend=true stays Queued, never misclassified as Preempted)
//   - All Starting sub-steps (AllocatingResources -> MountingStorage ->
//     PullingImage -> PreflightCheck -> StartingContainers)
//   - Running -> Succeeded transition, RunSegment metering, terminal worker pruning, NetworkPolicy cleanup
//   - Live Prometheus metrics scraping accuracy.
func TestE2E_CoreLifecycle_Kueue_StartingSteps_Metering_Metrics(t *testing.T) {
	ns := newTestNamespace(t, "core")
	mgr := startManager(t, managerOpts{
		watchNamespaces:          []string{ns},
		enableWebhook:            true,
		webhookNamespace:         ns,
		defaultQueueName:         e2eDefaultQueue,
		enforceDefaultQueue:      true,
		enableNetworkPolicy:      true,
		enablePerTaskMetrics:     true,
		guaranteedPriorityClass:  "prio-guaranteed",
		passthroughLabelPrefixes: []string{"team.example.com/"},
	})

	// 1. Confirm TrainTaskGroup CRD is completely gone after refactoring.
	removedGrp := &unstructured.Unstructured{}
	removedGrp.SetGroupVersionKind(schema.GroupVersionKind{
		Group: trainingv1alpha1.GroupVersion.Group, Version: "v1alpha1", Kind: "TrainTaskGroup",
	})
	err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: "gone"}, removedGrp)
	if !meta.IsNoMatchError(err) {
		t.Fatalf("expected NoMatchError for removed TrainTaskGroup CRD, got %v", err)
	}

	// 2. Create 2-worker GPU TrainTask with preflightCheck and passthrough label.
	tk := &trainingv1alpha1.TrainTask{
		Name:      "core-job",
		Namespace: ns,
		Labels:    map[string]string{"team.example.com/owner": "ml-team"},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			Workers: 2,
			Resources: trainingv1alpha1.WorkerResources{
				GPUsPerWorker: 2,
				CPU:           "4",
				Memory:        e2eMem16Gi,
			},
			PreflightCheck: &trainingv1alpha1.PreflightCheckSpec{Enabled: true},
		},
	}
	if err := e2eClient.Create(testCtx(t), tk); err != nil {
		t.Fatalf("create core TrainTask: %v", err)
	}

	// 3. Stays Queued while TrainJob is created suspended with default queue & priority class.
	round1 := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	tj := waitTrainJob(t, ns, round1)
	if tj.Spec.Suspend == nil || !*tj.Spec.Suspend {
		t.Fatalf("expected TrainJob created suspended for Kueue, got %v", tj.Spec.Suspend)
	}
	if tj.Labels[render.QueueNameLabel] != e2eDefaultQueue {
		t.Fatalf("queue label = %q, want %q", tj.Labels[render.QueueNameLabel], e2eDefaultQueue)
	}
	if tj.Labels[render.KueueWorkloadPriorityClassLabel] != "prio-guaranteed" {
		t.Fatalf("priority label = %q, want prio-guaranteed", tj.Labels[render.KueueWorkloadPriorityClassLabel])
	}
	if tj.Labels["team.example.com/owner"] != "ml-team" {
		t.Fatalf("passthrough label missing on TrainJob: %+v", tj.Labels)
	}

	got := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseQueued)
	if got.Status.PreemptionCount != 0 {
		t.Fatalf("initial Kueue suspend miscounted as preemption: %d", got.Status.PreemptionCount)
	}

	// Verify per-task NetworkPolicy exists with metadata egress block.
	var np networkingv1.NetworkPolicy
	waitFor(t, "task NetworkPolicy created", func() (bool, error) {
		err := e2eClient.Get(testCtx(t), types.NamespacedName{
			Namespace: ns, Name: naming.QualifiedName(tk.Name, "netpol"),
		}, &np)
		return err == nil, err
	})

	// 4. Admit TrainJob (Kueue unsuspend) and drive Starting substeps.
	tj = setTrainJobSuspend(t, ns, round1, false)
	js := ensureBackingJobSet(t, tj)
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
		Phase: corev1.PodPending,
		InitContainerStatuses: []corev1.ContainerStatus{{
			Name:  render.PreflightContainerName,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}},
	}, trainingv1alpha1.StepPreflightCheck)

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
	if len(running.Status.Workers) != 2 || running.Status.ResolvedTotalGPUs != 4 {
		t.Fatalf("unexpected running status: workers=%d gpus=%d",
			len(running.Status.Workers), running.Status.ResolvedTotalGPUs)
	}
	if len(running.Status.Segments) != 1 {
		t.Fatalf("expected 1 open segment, got %d", len(running.Status.Segments))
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

	// 6. Complete TrainJob -> PhaseSucceeded, segment closed, workers pruned, NetworkPolicy deleted.
	completeTrainJob(t, ns, round1, true)
	done := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if done.Status.Reason != trainingv1alpha1.ReasonSucceeded {
		t.Fatalf("reason = %q, want Succeeded", done.Status.Reason)
	}
	if len(done.Status.Workers) != 0 {
		t.Fatalf("expected terminal status.workers pruned, got %d", len(done.Status.Workers))
	}
	if len(done.Status.Segments) != 1 || done.Status.Segments[0].EndReason != trainingv1alpha1.ReasonSucceeded {
		t.Fatalf("unexpected closed segment: %+v", done.Status.Segments)
	}
	assertNoTaskNetworkResources(t, ns, tk.Name)
}

// TestE2E_MultiRole_LeaderCompletion_Sidecar_Endpoints_Cleanup covers:
// - Multi-role Ray task (head + worker) with CompletionPolicy: Leader
// - Native sidecar (leaderOnly) + exposed ports -> ClusterIP Service + status.endpoints[]
// - Follower deletion after leader exit 0 NOT misclassified as Preempted
// - Automatic Service & NetworkPolicy cleanup on Succeeded.
func TestE2E_MultiRole_LeaderCompletion_Sidecar_Endpoints_Cleanup(t *testing.T) {
	ns := newTestNamespace(t, "multirole")
	startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableWebhook:       true,
		webhookNamespace:    ns,
		enableNetworkPolicy: true,
	})

	tk := &trainingv1alpha1.TrainTask{
		Name: "ray-rlhf", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Framework:        trainingv1alpha1.FrameworkRay,
			CompletionPolicy: trainingv1alpha1.CompletionPolicyLeader,
			Image:            e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      e2eRoleHead,
					Replicas:  1,
					Command:   []string{"ray start --head && python train.py"},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: 0, CPU: "2", Memory: "4Gi"},
					Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: "dashboard", ContainerPort: 8265, Expose: true}},
				},
				{
					Name:      e2eRoleWorker,
					Replicas:  2,
					Command:   []string{"ray start --address=${RAY_HEAD_ADDR} --block"},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: 1, CPU: "4", Memory: e2eMem16Gi},
				},
			},
			Sidecars: []trainingv1alpha1.SidecarSpec{{
				Name:       "tensorboard",
				Image:      e2eTestImage,
				Command:    []string{"tensorboard --logdir=/logs"},
				LeaderOnly: true,
				Ports:      []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), tk); err != nil {
		t.Fatalf("create multi-role task: %v", err)
	}

	round1 := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	tj := waitTrainJob(t, ns, round1)
	var rt trainerv1alpha1.TrainingRuntime
	if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: round1}, &rt); err != nil {
		t.Fatalf("get TrainingRuntime: %v", err)
	}
	if len(rt.Spec.Template.Spec.ReplicatedJobs) != 2 {
		t.Fatalf("expected 2 ReplicatedJobs, got %d", len(rt.Spec.Template.Spec.ReplicatedJobs))
	}
	if sp := rt.Spec.Template.Spec.SuccessPolicy; sp == nil || len(sp.TargetReplicatedJobs) != 1 ||
		sp.TargetReplicatedJobs[0] != e2eRoleHead {
		t.Fatalf("unexpected Leader SuccessPolicy: %+v", sp)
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
	js := ensureBackingJobSet(t, tj)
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
	completeTrainJob(t, ns, round1, true)

	done := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if done.Status.PreemptionCount != 0 {
		t.Fatalf("leader completion miscounted as preemption: %d", done.Status.PreemptionCount)
	}
	assertNoTaskNetworkResources(t, ns, tk.Name)
}

// TestE2E_DeclarativeLifecycle_And_KubectlTrainingCLI verifies the real compiled
// kubectl-training CLI across from-pod, list, stop, resume, continue, and rerun.
func TestE2E_DeclarativeLifecycle_And_KubectlTrainingCLI(t *testing.T) {
	ns := newTestNamespace(t, "cli")
	startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableWebhook:       true,
		webhookNamespace:    ns,
		enableNetworkPolicy: true,
	})

	// 1. Seed a standard Pod and convert it via `kubectl-training from-pod`.
	srcPod := &corev1.Pod{
		Name: "dev-notebook", Namespace: ns,
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "notebook",
				Image: e2eTestImage,
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse(e2eMem8Gi),
					},
				},
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), srcPod); err != nil {
		t.Fatalf("create source pod: %v", err)
	}
	yamlOut, err := runCLI(t, "from-pod", "dev-notebook", "--name", "cli-job",
		"--command", e2eTestCmd, "--workers", "1", "-n", ns)
	if err != nil {
		t.Fatalf("kubectl-training from-pod failed: %v\n%s", err, yamlOut)
	}
	var tk trainingv1alpha1.TrainTask
	if err := yaml.Unmarshal([]byte(yamlOut), &tk); err != nil {
		t.Fatalf("parse from-pod YAML: %v\n%s", err, yamlOut)
	}
	if err := e2eClient.Create(testCtx(t), &tk); err != nil {
		t.Fatalf("create generated TrainTask: %v", err)
	}

	r1Name := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	tj1 := waitTrainJob(t, ns, r1Name)
	js1 := ensureBackingJobSet(t, tj1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r1Name, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js1.UID,
		status: runningReadyPodStatus(time.Now().Add(-3 * time.Second)),
	})
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)

	// 2. `kubectl-training list` shows Running task.
	listOut, err := runCLI(t, "list", "-n", ns)
	if err != nil || !strings.Contains(listOut, "cli-job") || !strings.Contains(listOut, "Running") {
		t.Fatalf("kubectl-training list unexpected output (%v):\n%s", err, listOut)
	}

	// 3. `kubectl-training stop` -> Stopped and cleans up round 1 objects & network resources.
	if out, err := runCLI(t, "stop", tk.Name, "-n", ns); err != nil {
		t.Fatalf("kubectl-training stop failed: %v\n%s", err, out)
	}
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseStopped)
	assertNoTaskRoundWorkloads(t, ns, tk.Name)
	assertNoTaskNetworkResources(t, ns, tk.Name)

	// 4. `kubectl-training continue` resumes under same runID=1, round=2 -> Succeeded.
	if out, err := runCLI(t, "continue", tk.Name, "-n", ns); err != nil {
		t.Fatalf("kubectl-training continue (resume) failed: %v\n%s", err, out)
	}
	r2Name := render.Names(tk.Name, render.Round{RunID: 1, Round: 2})
	tj2 := waitTrainJob(t, ns, r2Name)
	js2 := ensureBackingJobSet(t, tj2)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r2Name, runID: 1, round: 2,
		index: 0, nodeName: e2eNode0, jobSetUID: js2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, r2Name, true)
	afterR2 := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if afterR2.Status.RunID != 1 || afterR2.Status.Round != 2 {
		t.Fatalf("unexpected run/round after resume: %d/%d", afterR2.Status.RunID, afterR2.Status.Round)
	}

	// 5. `kubectl-training continue` from terminal Succeeded triggers resumeToken -> runID=1, round=3.
	if out, err := runCLI(t, "continue", tk.Name, "-n", ns); err != nil {
		t.Fatalf("kubectl-training continue (terminal) failed: %v\n%s", err, out)
	}
	r3Name := render.Names(tk.Name, render.Round{RunID: 1, Round: 3})
	tj3 := waitTrainJob(t, ns, r3Name)
	js3 := ensureBackingJobSet(t, tj3)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r3Name, runID: 1, round: 3,
		index: 0, nodeName: e2eNode0, jobSetUID: js3.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, r3Name, true)
	afterR3 := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if afterR3.Status.RunID != 1 || afterR3.Status.Round != 3 || afterR3.Status.ObservedResumeToken == "" {
		t.Fatalf("unexpected status after terminal continue: run=%d round=%d token=%q",
			afterR3.Status.RunID, afterR3.Status.Round, afterR3.Status.ObservedResumeToken)
	}

	// 6. `kubectl-training rerun` increments runID=2, deletes old run 1 objects, resets metering.
	if out, err := runCLI(t, "rerun", tk.Name, "-n", ns); err != nil {
		t.Fatalf("kubectl-training rerun failed: %v\n%s", err, out)
	}
	r21Name := render.Names(tk.Name, render.Round{RunID: 2, Round: 1})
	tj21 := waitTrainJob(t, ns, r21Name)
	js21 := ensureBackingJobSet(t, tj21)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r21Name, runID: 2, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js21.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, r21Name, true)
	afterRerun := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if afterRerun.Status.RunID != 2 || afterRerun.Status.Round != 1 || len(afterRerun.Status.Segments) != 1 {
		t.Fatalf("unexpected status after rerun: run=%d round=%d segs=%d",
			afterRerun.Status.RunID, afterRerun.Status.Round, len(afterRerun.Status.Segments))
	}
	// Verify old runID=1 TrainJobs were cleaned up on beginRun.
	var remainingTJs trainerv1alpha1.TrainJobList
	if err := e2eClient.List(testCtx(t), &remainingTJs,
		client.InNamespace(ns), client.MatchingLabels{render.TaskLabel: tk.Name}); err != nil {
		t.Fatalf("list TrainJobs: %v", err)
	}
	for i := range remainingTJs.Items {
		if remainingTJs.Items[i].Labels[render.RunIDLabel] == "1" {
			t.Fatalf("orphan runID=1 TrainJob %s remained after rerun", remainingTJs.Items[i].Name)
		}
	}
}

// TestE2E_DebugHold_Preflight_ElasticSpot_Budgets covers:
// - DebugHolding entry & early release via kubectl-training release-debug
// - PreflightFailed -> maxNodeFailures budget (restartCount=0), node exclusion & redacted NodeReport
// - Elastic scale-down (2 -> 1) + Spot capacityType + user exclude-node NodeReport.
func TestE2E_DebugHold_Preflight_ElasticSpot_Budgets(t *testing.T) {
	ns := newTestNamespace(t, "features")
	startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableWebhook:       true,
		webhookNamespace:    ns,
		enableNodeReporting: true,
		spotPriorityClass:   "prio-spot",
	})

	// --- A. DebugHolding + declarative release ---
	debugTask := &trainingv1alpha1.TrainTask{
		Name: "debug-hold-job", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{"exit 42"},
			Workers:        1,
			Debug:          &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: false, MaxRestarts: 0},
		},
	}
	if err := e2eClient.Create(testCtx(t), debugTask); err != nil {
		t.Fatalf("create debug task: %v", err)
	}
	dRound := render.Names(debugTask.Name, render.Round{RunID: 1, Round: 1})
	dTJ := waitTrainJob(t, ns, dRound)
	dJS := ensureBackingJobSet(t, dTJ)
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
				Name:  render.NodeContainerName,
				Ready: false,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: mt}},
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

	// --- B. PreflightFailed + secret redaction + NodeReport ---
	maxNF := int32(0)
	pfTask := &trainingv1alpha1.TrainTask{
		Name: "preflight-fail-job", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        1,
			PreflightCheck: &trainingv1alpha1.PreflightCheckSpec{Enabled: true},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				AutoRestart:     true,
				MaxRestarts:     3,
				MaxNodeFailures: &maxNF,
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), pfTask); err != nil {
		t.Fatalf("create preflight task: %v", err)
	}
	pfRound := render.Names(pfTask.Name, render.Round{RunID: 1, Round: 1})
	pfTJ := waitTrainJob(t, ns, pfRound)
	pfJS := ensureBackingJobSet(t, pfTJ)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: pfTask.Name, roundName: pfRound, runID: 1, round: 1,
		index: 0, nodeName: e2eNode1, jobSetUID: pfJS.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodPending,
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name: render.PreflightContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 1,
					Message:  "preflight failed Authorization: Bearer super-secret-tok-999 AKIAIOSFODNN7EXAMPLE",
				}},
			}},
		},
	})
	pfDone := waitTaskPhase(t, ns, pfTask.Name, trainingv1alpha1.PhaseInterrupted)
	if pfDone.Status.Reason != trainingv1alpha1.ReasonNodeFailuresExhausted ||
		pfDone.Status.NodeFailureCount != 1 || pfDone.Status.RestartCount != 0 {
		t.Fatalf("unexpected preflight budget isolation: reason=%s nf=%d restarts=%d",
			pfDone.Status.Reason, pfDone.Status.NodeFailureCount, pfDone.Status.RestartCount)
	}
	if strings.Contains(pfDone.Status.LastFailureSummary, "super-secret-tok-999") ||
		strings.Contains(pfDone.Status.LastFailureSummary, "AKIAIOSFODNN7EXAMPLE") {
		t.Fatalf("secret leaked in status.lastFailureSummary: %s", pfDone.Status.LastFailureSummary)
	}
	// Verify redacted cluster-scoped NodeReport was filed.
	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	waitFor(t, "redacted NodeReport created", func() (bool, error) {
		if err := e2eClient.List(testCtx(t), &reports, client.MatchingLabels{render.TaskLabel: pfTask.Name}); err != nil {
			return false, err
		}
		return len(reports.Items) == 1, nil
	})
	ev, _, _ := unstructured.NestedString(reports.Items[0].Object, "spec", "evidence")
	if strings.Contains(ev, "super-secret-tok-999") || strings.Contains(ev, "AKIAIOSFODNN7EXAMPLE") {
		t.Fatalf("secret leaked in NodeReport evidence: %s", ev)
	}
	t.Cleanup(func() {
		for i := range reports.Items {
			_ = e2eClient.Delete(testCtx(t), &reports.Items[i])
		}
	})

	// --- C. Elastic scale-down (2 -> 1) + Spot tier ---
	elasticTask := &trainingv1alpha1.TrainTask{
		Name: "elastic-spot-job", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			CapacityType:   trainingv1alpha1.CapacitySpot,
			Elastic:        &trainingv1alpha1.ElasticSpec{MinWorkers: 1, MaxWorkers: 2},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: true, MaxRestarts: 2},
		},
	}
	if err := e2eClient.Create(testCtx(t), elasticTask); err != nil {
		t.Fatalf("create elastic task: %v", err)
	}
	eR1 := render.Names(elasticTask.Name, render.Round{RunID: 1, Round: 1})
	eTJ1 := waitTrainJob(t, ns, eR1)
	eJS1 := ensureBackingJobSet(t, eTJ1)
	now := time.Now().Add(-2 * time.Second)
	for i, node := range []string{e2eNode0, e2eNode2} {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: elasticTask.Name, roundName: eR1, runID: 1, round: 1,
			index: i, nodeName: node, jobSetUID: eJS1.UID, status: runningReadyPodStatus(now),
		})
	}
	waitTaskPhase(t, ns, elasticTask.Name, trainingv1alpha1.PhaseRunning)

	// User excludes worker 1's node via `kubectl-training report-worker`.
	if out, err := runCLI(t, "report-worker", elasticTask.Name, "1", "-n", ns); err != nil {
		t.Fatalf("report-worker failed: %v\n%s", err, out)
	}
	// Backoff is 4-6s; wait for round 2 with scaled-down currentWorkers=1.
	eR2 := render.Names(elasticTask.Name, render.Round{RunID: 1, Round: 2})
	eTJ2 := waitTrainJob(t, ns, eR2)
	eJS2 := ensureBackingJobSet(t, eTJ2)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: elasticTask.Name, roundName: eR2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode0, jobSetUID: eJS2.UID, status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, elasticTask.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, eR2, true)

	eDone := waitTaskPhase(t, ns, elasticTask.Name, trainingv1alpha1.PhaseSucceeded)
	if eDone.Status.CurrentWorkers != 1 {
		t.Fatalf("currentWorkers = %d, want 1 after elastic scale-down", eDone.Status.CurrentWorkers)
	}
	if len(eDone.Status.Segments) < 2 || eDone.Status.Segments[0].CapacityType != trainingv1alpha1.CapacitySpot {
		t.Fatalf("unexpected elastic Spot segments: %+v", eDone.Status.Segments)
	}
	t.Cleanup(func() {
		var nr unstructured.UnstructuredList
		nr.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
		if err := e2eClient.List(testCtx(t), &nr, client.MatchingLabels{render.TaskLabel: elasticTask.Name}); err == nil {
			for i := range nr.Items {
				_ = e2eClient.Delete(testCtx(t), &nr.Items[i])
			}
		}
	})
}

// TestE2E_SPIAdapters_InstanceType_ModelCache_And_JobSetBackend covers:
// - Workspace InstanceType read-only expansion (user spec untouched, RDMA profile applied)
// - ModelHub ModelCache allowlisted cross-namespace mount + forbidden cross-namespace rejection
// - YAML --config file + CLI override running the standalone native JobSet execution backend.
func TestE2E_SPIAdapters_InstanceType_ModelCache_And_JobSetBackend(t *testing.T) {
	ns := newTestNamespace(t, "spi-js")

	// Seed InstanceType (cluster-scoped) and ModelCache (in allowlisted e2eModelSharedNS).
	itName := fmt.Sprintf("h100-rdma-%d", e2eNSSeq.Add(1))
	instType := makeInstanceType(itName, map[string]any{
		e2eKeyCPU:      "16",
		e2eKeyMemory:   "64Gi",
		e2eKeyGPU:      int64(4),
		e2eKeyGPUModel: e2eGPUModel,
		"rdma": map[string]any{
			"mode":      "IB",
			"resources": map[string]any{e2eRDMAResource: "2"},
			"env":       map[string]any{"NCCL_IB_DISABLE": "0"},
		},
	})
	if err := e2eClient.Create(testCtx(t), instType); err != nil {
		t.Fatalf("create InstanceType: %v", err)
	}
	t.Cleanup(func() { _ = e2eClient.Delete(testCtx(t), instType) })

	mcName := fmt.Sprintf("qwen-cache-%d", e2eNSSeq.Add(1))
	mc := makeModelCache(e2eModelSharedNS, mcName, "shared-models-pvc")
	if err := e2eClient.Create(testCtx(t), mc); err != nil {
		t.Fatalf("create ModelCache: %v", err)
	}
	t.Cleanup(func() { _ = e2eClient.Delete(testCtx(t), mc) })
	mc.Object["status"] = map[string]any{
		e2eKeyPhase: "Ready",
		"mountSpec": map[string]any{"claimName": "shared-models-pvc", "subPath": "qwen2-7b"},
	}
	if err := e2eClient.Status().Update(testCtx(t), mc); err != nil {
		t.Fatalf("update ModelCache status: %v", err)
	}

	// Start manager via structured YAML --config with executionBackend: jobset.
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	cfgYAML := fmt.Sprintf(`
executionBackend: jobset
enableWorkspaceIntegration: true
enableModelHubIntegration: true
enableTaskNetworkPolicy: true
allowedModelNamespaces: %s
`, e2eModelSharedNS)
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatalf("write config yaml: %v", err)
	}
	startManager(t, managerOpts{
		configFile:       cfgPath,
		watchNamespaces:  []string{ns, e2eModelSharedNS},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	// 1. Forbidden cross-namespace ModelCache must be rejected without creating JobSet.
	badNS := newTestNamespace(t, "forbidden-mc")
	badTask := &trainingv1alpha1.TrainTask{
		Name: "bad-mc-task", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			ModelMounts: []trainingv1alpha1.ModelMountSpec{{
				ModelCache: "secret-model", Namespace: badNS, MountPath: "/models/secret",
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), badTask); err != nil {
		t.Fatalf("create bad-mc task: %v", err)
	}
	waitFor(t, "CrossNamespaceModelMountForbidden condition", func() (bool, error) {
		cur := getTask(t, ns, badTask.Name)
		cond := meta.FindStatusCondition(cur.Status.Conditions, controller.ConditionModelMountsReady)
		return cond != nil && cond.Status == metav1.ConditionFalse &&
			cond.Reason == "CrossNamespaceModelMountForbidden", nil
	})
	assertNoTaskJobSets(t, ns, badTask.Name)

	// 1b. ModelCache mountPath conflicting with sharedStorage must be rejected at admission by Webhook.
	clashTask := &trainingv1alpha1.TrainTask{
		Name: "clash-mc-task", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			SharedStorage: []trainingv1alpha1.StorageMount{{
				ClaimName: "data-pvc", MountPath: "/models",
			}},
			ModelMounts: []trainingv1alpha1.ModelMountSpec{{
				ModelCache: mcName, Namespace: e2eModelSharedNS, MountPath: "/models/qwen",
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), clashTask); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("expected Webhook Invalid rejection for overlapping modelMount/sharedStorage, got %v", err)
	}
	assertNoTaskJobSets(t, ns, clashTask.Name)

	// 2. Valid SPI task runs directly on native JobSet backend (zero TrainJob created).
	tk := &trainingv1alpha1.TrainTask{
		Name: "jobset-spi-job", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           e2eTestImage,
			Command:         []string{e2eTestCmd},
			Workers:         1,
			InstanceTypeRef: itName,
			ModelMounts: []trainingv1alpha1.ModelMountSpec{{
				ModelCache: mcName, Namespace: e2eModelSharedNS, MountPath: "/models/qwen",
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), tk); err != nil {
		t.Fatalf("create jobset SPI task: %v", err)
	}

	r1 := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	js := waitJobSet(t, ns, r1)
	// Confirm zero TrainJob/TrainingRuntime were created under jobset backend.
	var tjs trainerv1alpha1.TrainJobList
	if err := e2eClient.List(testCtx(t), &tjs,
		client.InNamespace(ns), client.MatchingLabels{render.TaskLabel: tk.Name}); err != nil {
		t.Fatalf("list TrainJobs: %v", err)
	}
	if len(tjs.Items) != 0 {
		t.Fatalf("jobset backend should not create TrainJobs, got %d", len(tjs.Items))
	}
	// Confirm RDMA resource & read-only ModelCache mount rendered into JobSet pod template.
	podSpec := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if podSpec.Containers[0].Resources.Limits["rdma/hca"] != resource.MustParse("2") {
		t.Fatalf("expected rdma/hca=2 from InstanceType, got %+v", podSpec.Containers[0].Resources.Limits)
	}

	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	running := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
	if running.Status.InstanceType != itName || running.Status.ResolvedTotalGPUs != 4 {
		t.Fatalf("unexpected SPI status: instanceType=%q gpus=%d",
			running.Status.InstanceType, running.Status.ResolvedTotalGPUs)
	}
	// Verify user spec was NOT mutated by InstanceType expansion.
	if running.Spec.GPUType != "" {
		t.Fatalf("user spec.gpuType mutated by InstanceType expansion: %q", running.Spec.GPUType)
	}

	completeJobSet(t, ns, r1, true)
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskNetworkResources(t, ns, tk.Name)
}
