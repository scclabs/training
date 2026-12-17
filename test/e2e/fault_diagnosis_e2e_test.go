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
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/adapters/nodehealth"
	"github.com/scclabs/training/internal/render"
)

// TestE2E_GreyFaults_And_NodeHealthTransitions verifies:
//   - Grey-fault auto-isolation (Xid/NCCL) excludes the bad node and files redacted NodeReport,
//     while false-positive guard ignores ordinary Python errors mentioning nccl_utils.py
//   - Real Node watch transitions for custom --unhealthy-node-conditions and --unhealthy-node-taints
//     using the Pod spec.nodeName index (PodNodeNameIndexField).
func TestE2E_GreyFaults_And_NodeHealthTransitions(t *testing.T) {
	ns := newTestNamespace(t, "faultdiag")
	startManager(t, managerOpts{
		watchNamespaces:         []string{ns},
		enableWebhook:           true,
		webhookNamespace:        ns,
		enableNodeReporting:     true,
		unhealthyNodeConditions: []string{"GPUXidError=True"},
		unhealthyNodeTaints:     []string{"scclabs.dev/gpu-broken=true"},
	})

	// --- A. Grey-fault (Xid/NCCL) auto-isolation vs false-positive guard (ordinary Python error) ---
	xidNode := createTestNode(t, "xid-bad")
	greyTask := &trainingv1alpha1.TrainTask{
		Name:      "grey-fault-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(3))},
		},
	}
	if err := e2eClient.Create(testCtx(t), greyTask); err != nil {
		t.Fatalf("create greyTask: %v", err)
	}
	cleanupNodeReportsForTask(t, greyTask.Name)

	// Round 1: real Xid 79 hardware fault -> excludes xidNode & files redacted NodeReport.
	gR1 := render.Names(greyTask.Name, render.Round{RunID: 1, Round: 1})
	gJS1 := waitJobSet(t, ns, gR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: greyTask.Name, roundName: gR1, runID: 1, round: 1,
		index: 0, nodeName: xidNode, jobSetUID: gJS1.UID,
		status: runningReadyPodStatus(time.Now().Add(-3 * time.Second)),
	})
	waitTaskPhase(t, ns, greyTask.Name, trainingv1alpha1.PhaseRunning)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: greyTask.Name, roundName: gR1, runID: 1, round: 1,
		index: 0, nodeName: xidNode, jobSetUID: gJS1.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 134,
					Message:  "NVRM: Xid 79: GPU has fallen off the bus Authorization: Bearer secret-xid-tok",
				}},
			}},
		},
	})
	assertRedactedNodeReport(t, greyTask.Name, xidNode, "secret-xid-tok")

	// Round 2: ordinary Python KeyError mentioning "nccl_utils.py" on healthy e2eNode1 -> MUST NOT exclude e2eNode1.
	gR2 := render.Names(greyTask.Name, render.Round{RunID: 1, Round: 2})
	gJS2 := waitJobSet(t, ns, gR2)
	assertNodeExcludedInAffinity(t, gJS2, xidNode)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: greyTask.Name, roundName: gR2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode1, jobSetUID: gJS2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, greyTask.Name, trainingv1alpha1.PhaseRunning)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: greyTask.Name, roundName: gR2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode1, jobSetUID: gJS2.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 1,
					Message:  `File "/app/nccl_utils.py", line 42: KeyError: 'world_size'`,
				}},
			}},
		},
	})

	gR3 := render.Names(greyTask.Name, render.Round{RunID: 1, Round: 3})
	gJS3 := waitJobSet(t, ns, gR3)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: greyTask.Name, roundName: gR3, runID: 1, round: 3,
		index: 0, nodeName: e2eNode1, jobSetUID: gJS3.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, greyTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, gR3, true)
	gDone := waitTaskPhase(t, ns, greyTask.Name, trainingv1alpha1.PhaseSucceeded)
	if !slices.Contains(gDone.Status.ExcludedNodes, xidNode) || slices.Contains(gDone.Status.ExcludedNodes, e2eNode1) {
		t.Fatalf("expected only xidNode excluded (not e2eNode1), got %v", gDone.Status.ExcludedNodes)
	}
	if gDone.Status.RestartCount != 2 {
		t.Fatalf("expected restartCount=2 across two ExitCode rounds, got %d", gDone.Status.RestartCount)
	}

	// --- B. Node health Watch transitions: custom NodeCondition + custom Taint ---
	condNode := createTestNode(t, "cond-bad")
	taintNode := createTestNode(t, "taint-bad")
	nodeTask := &trainingv1alpha1.TrainTask{
		Name:      "node-health-watch",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(2))},
		},
	}
	if err := e2eClient.Create(testCtx(t), nodeTask); err != nil {
		t.Fatalf("create nodeTask: %v", err)
	}

	// Round 1 on condNode -> flip GPUXidError=True -> Node Watch immediately triggers NodeFailure.
	nR1 := render.Names(nodeTask.Name, render.Round{RunID: 1, Round: 1})
	nJS1 := waitJobSet(t, ns, nR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: nodeTask.Name, roundName: nR1, runID: 1, round: 1,
		index: 0, nodeName: condNode, jobSetUID: nJS1.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, nodeTask.Name, trainingv1alpha1.PhaseRunning)
	setNodeConditions(t, condNode, []corev1.NodeCondition{
		{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		{Type: corev1.NodeConditionType("GPUXidError"), Status: corev1.ConditionTrue},
	})
	waitTaskPhase(t, ns, nodeTask.Name, trainingv1alpha1.PhaseRecovering)

	// Round 2 on taintNode -> add custom unhealthy taint -> Node Watch immediately triggers NodeFailure.
	nR2 := render.Names(nodeTask.Name, render.Round{RunID: 1, Round: 2})
	nJS2 := waitJobSet(t, ns, nR2)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: nodeTask.Name, roundName: nR2, runID: 1, round: 2,
		index: 0, nodeName: taintNode, jobSetUID: nJS2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, nodeTask.Name, trainingv1alpha1.PhaseRunning)
	setNodeTaints(t, taintNode, []corev1.Taint{{
		Key: "scclabs.dev/gpu-broken", Value: e2eValTrue, Effect: corev1.TaintEffectNoSchedule,
	}})
	waitTaskPhase(t, ns, nodeTask.Name, trainingv1alpha1.PhaseRecovering)

	// Round 3 on healthy e2eNode0 -> Succeeded with nodeFailureCount=2, restartCount=0.
	nR3 := render.Names(nodeTask.Name, render.Round{RunID: 1, Round: 3})
	nJS3 := waitJobSet(t, ns, nR3)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: nodeTask.Name, roundName: nR3, runID: 1, round: 3,
		index: 0, nodeName: e2eNode0, jobSetUID: nJS3.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, nodeTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, nR3, true)
	nDone := waitTaskPhase(t, ns, nodeTask.Name, trainingv1alpha1.PhaseSucceeded)
	if nDone.Status.NodeFailureCount != 2 || nDone.Status.RestartCount != 0 {
		t.Fatalf("expected nodeFailureCount=2 restartCount=0, got nf=%d r=%d",
			nDone.Status.NodeFailureCount, nDone.Status.RestartCount)
	}
	if !slices.Contains(nDone.Status.ExcludedNodes, condNode) || !slices.Contains(nDone.Status.ExcludedNodes, taintNode) {
		t.Fatalf("expected both unhealthy nodes excluded, got %v", nDone.Status.ExcludedNodes)
	}
}

// TestE2E_StartupErrors_MaxRuntime_QueueTimeout_Eviction_And_Shutdown verifies:
//   - ImagePullBackOff fast-fail (StartupCheckFailed, node NOT excluded, RestartsExhausted)
//   - JobSet DeadlineExceeded -> terminal Failed (MaxRuntimeExceeded) without retries
//   - Pod Evicted -> Preempted budget isolation; Pod NodeShutdown -> NodeFailure + node exclusion
//   - QueueTimeoutSeconds expiry -> Interrupted (QueueTimeout) + suspended workload cleanup.
func TestE2E_StartupErrors_MaxRuntime_QueueTimeout_Eviction_And_Shutdown(t *testing.T) {
	ns := newTestNamespace(t, "outcomes")
	startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
		defaultQueueName: e2eDefaultQueue,
	})

	// --- A. ImagePullBackOff fast-fail without blacklisting node ---
	imgTask := &trainingv1alpha1.TrainTask{
		Name:      "img-pull-fail",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          "registry.local/missing:nope",
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))},
		},
	}
	if err := e2eClient.Create(testCtx(t), imgTask); err != nil {
		t.Fatalf("create imgTask: %v", err)
	}
	iR1 := render.Names(imgTask.Name, render.Round{RunID: 1, Round: 1})
	iJS := waitJobSet(t, ns, iR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: imgTask.Name, roundName: iR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: iJS.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodPending,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
					Reason:  "ImagePullBackOff",
					Message: "Back-off pulling image registry.local/missing:nope",
				}},
			}},
		},
	})
	iDone := waitTaskPhase(t, ns, imgTask.Name, trainingv1alpha1.PhaseFailed)
	if iDone.Status.Reason != trainingv1alpha1.ReasonRestartsExhausted ||
		iDone.Status.NodeFailureCount != 0 || len(iDone.Status.ExcludedNodes) != 0 {
		t.Fatalf("ImagePullBackOff must not exclude node: reason=%s nf=%d excluded=%v",
			iDone.Status.Reason, iDone.Status.NodeFailureCount, iDone.Status.ExcludedNodes)
	}
	assertNoTaskJobSets(t, ns, imgTask.Name)
	assertNoTaskServices(t, ns, imgTask.Name)

	// --- B. DeadlineExceeded -> immediate terminal MaxRuntimeExceeded (no retries) ---
	rtTask := &trainingv1alpha1.TrainTask{
		Name:      "deadline-job",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			Ports:          []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(5)), MaxRuntimeSeconds: new(int64(120))},
		},
	}
	if err := e2eClient.Create(testCtx(t), rtTask); err != nil {
		t.Fatalf("create rtTask: %v", err)
	}
	rtR1 := render.Names(rtTask.Name, render.Round{RunID: 1, Round: 1})
	rtJS := waitJobSet(t, ns, rtR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: rtTask.Name, roundName: rtR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: rtJS.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, rtTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSetWithCondition(t, ns, rtR1, string(jobsetv1alpha2.JobSetFailed), "DeadlineExceeded", "job exceeded active deadline")
	rtDone := waitTaskPhase(t, ns, rtTask.Name, trainingv1alpha1.PhaseFailed)
	if rtDone.Status.Reason != trainingv1alpha1.ReasonMaxRuntimeExceeded || rtDone.Status.RestartCount != 0 {
		t.Fatalf("expected MaxRuntimeExceeded with 0 restarts, got reason=%s restarts=%d",
			rtDone.Status.Reason, rtDone.Status.RestartCount)
	}
	assertNoTaskJobSets(t, ns, rtTask.Name)
	assertNoTaskServices(t, ns, rtTask.Name)

	// --- C. Pod Evicted (Preempted) + Pod NodeShutdown (NodeFailure) budget separation ---
	evictTask := &trainingv1alpha1.TrainTask{
		Name:      "evict-shutdown-job",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(0))},
		},
	}
	if err := e2eClient.Create(testCtx(t), evictTask); err != nil {
		t.Fatalf("create evictTask: %v", err)
	}
	// Round 1: Evicted -> Preempted (does not consume MaxRestarts=0!).
	eR1 := render.Names(evictTask.Name, render.Round{RunID: 1, Round: 1})
	eJS1 := waitJobSet(t, ns, eR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: evictTask.Name, roundName: eR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: eJS1.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, evictTask.Name, trainingv1alpha1.PhaseRunning)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: evictTask.Name, roundName: eR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: eJS1.UID,
		status: corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted"},
	})
	waitTaskPhase(t, ns, evictTask.Name, trainingv1alpha1.PhaseRecovering)

	// Round 2: NodeShutdown -> NodeFailure (excludes e2eNode2, does not consume MaxRestarts=0!).
	eR2 := render.Names(evictTask.Name, render.Round{RunID: 1, Round: 2})
	eJS2 := waitJobSet(t, ns, eR2)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: evictTask.Name, roundName: eR2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode2, jobSetUID: eJS2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, evictTask.Name, trainingv1alpha1.PhaseRunning)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: evictTask.Name, roundName: eR2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode2, jobSetUID: eJS2.UID,
		status: corev1.PodStatus{Phase: corev1.PodFailed, Reason: "NodeShutdown"},
	})
	waitTaskPhase(t, ns, evictTask.Name, trainingv1alpha1.PhaseRecovering)

	// Round 3: Succeeded with preemptionCount=1, nodeFailureCount=1, restartCount=0.
	eR3 := render.Names(evictTask.Name, render.Round{RunID: 1, Round: 3})
	eJS3 := waitJobSet(t, ns, eR3)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: evictTask.Name, roundName: eR3, runID: 1, round: 3,
		index: 0, nodeName: e2eNode0, jobSetUID: eJS3.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, evictTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, eR3, true)
	eDone := waitTaskPhase(t, ns, evictTask.Name, trainingv1alpha1.PhaseSucceeded)
	if eDone.Status.PreemptionCount != 1 || eDone.Status.NodeFailureCount != 1 || eDone.Status.RestartCount != 0 {
		t.Fatalf("unexpected budget separation: preempt=%d nf=%d restart=%d",
			eDone.Status.PreemptionCount, eDone.Status.NodeFailureCount, eDone.Status.RestartCount)
	}
	if !slices.Contains(eDone.Status.ExcludedNodes, e2eNode2) {
		t.Fatalf("NodeShutdown should exclude e2eNode2, got %v", eDone.Status.ExcludedNodes)
	}

	// --- D. QueueTimeout -> Interrupted (QueueTimeout) + cleanup of suspended JobSet ---
	qTask := &trainingv1alpha1.TrainTask{
		Name:      "queue-timeout-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			FaultTolerance: trainingv1alpha1.FaultTolerance{QueueTimeoutSeconds: new(int64(60))},
		},
	}
	if err := e2eClient.Create(testCtx(t), qTask); err != nil {
		t.Fatalf("create qTask: %v", err)
	}
	waitTaskPhase(t, ns, qTask.Name, trainingv1alpha1.PhaseQueued)
	// Backdate status.queuedSince past 60s and bump spec.description to trigger immediate reconcile.
	waitFor(t, "backdate queuedSince", func() (bool, error) {
		cur := getTask(t, ns, qTask.Name)
		orig := cur.DeepCopy()
		past := metav1.NewTime(time.Now().Add(-90 * time.Second))
		cur.Status.QueuedSince = &past
		return e2eClient.Status().Patch(testCtx(t), cur, client.MergeFrom(orig)) == nil, nil
	})
	waitFor(t, "wake queued task reconcile", func() (bool, error) {
		cur := getTask(t, ns, qTask.Name)
		orig := cur.DeepCopy()
		cur.Spec.Description = "check-queue-timeout"
		return e2eClient.Patch(testCtx(t), cur, client.MergeFrom(orig)) == nil, nil
	})
	qDone := waitTaskPhase(t, ns, qTask.Name, trainingv1alpha1.PhaseInterrupted)
	if qDone.Status.Reason != trainingv1alpha1.ReasonQueueTimeout {
		t.Fatalf("reason = %q, want QueueTimeout", qDone.Status.Reason)
	}
	assertNoTaskJobSets(t, ns, qTask.Name)
	assertNoTaskServices(t, ns, qTask.Name)
}

// TestE2E_StaleTerminatingPods_SameNameRecreate_And_JobSetLifecycleCleanup verifies:
//   - Recreating a same-name TrainTask while old Terminating pods (carrying old jobset-uid)
//     still exist does NOT misclassify the new task as Preempted
//   - Foreign JobSet cleanup, preemption recovery, suspend cleanup,
//     and terminal TTL + CR auto-GC with zero residual JobSets or Services.
func TestE2E_StaleTerminatingPods_SameNameRecreate_And_JobSetLifecycleCleanup(t *testing.T) {
	// --- A. Same-name recreate while old Terminating pod still exists ---
	nsA := newTestNamespace(t, "recreate")
	startManager(t, managerOpts{
		watchNamespaces: []string{nsA},
	})

	taskName := "recreate-same-name"
	mkTask := func() *trainingv1alpha1.TrainTask {
		return &trainingv1alpha1.TrainTask{
			Name:      taskName,
			Namespace: nsA,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:   e2eTestImage,
				Command: []string{e2eTestCmd},
				Workers: new(int32(1)),
			},
		}
	}
	first := mkTask()
	if err := e2eClient.Create(testCtx(t), first); err != nil {
		t.Fatalf("create first task: %v", err)
	}
	r1 := render.Names(taskName, render.Round{RunID: 1, Round: 1})
	js1 := waitJobSet(t, nsA, r1)
	holdFinalizer := "e2e.test/hold-terminating"
	stalePodName := upsertWorkerPod(t, podSpecInput{
		ns: nsA, taskName: taskName, roundName: r1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js1.UID,
		finalizers: []string{holdFinalizer},
		status:     runningReadyPodStatus(time.Now().Add(-3 * time.Second)),
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var p corev1.Pod
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: nsA, Name: stalePodName}, &p); err == nil {
			orig := p.DeepCopy()
			p.Finalizers = nil
			_ = e2eClient.Patch(ctx, &p, client.MergeFrom(orig))
			_ = e2eClient.Delete(ctx, &p, client.GracePeriodSeconds(0))
		}
	})
	waitTaskPhase(t, nsA, taskName, trainingv1alpha1.PhaseRunning)

	// Delete first task & its JobSet, while leaving stalePod stuck in Terminating!
	_ = e2eClient.Delete(testCtx(t), first)
	_ = e2eClient.Delete(testCtx(t), js1)
	_ = e2eClient.Delete(testCtx(t), &corev1.Pod{Name: stalePodName, Namespace: nsA})
	waitFor(t, "first task and old JobSet deleted while pod remains Terminating", func() (bool, error) {
		var tk trainingv1alpha1.TrainTask
		if !apierrors.IsNotFound(e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: nsA, Name: taskName}, &tk)) {
			return false, nil
		}
		var p corev1.Pod
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: nsA, Name: stalePodName}, &p); err != nil {
			return false, err
		}
		return !p.DeletionTimestamp.IsZero(), nil
	})

	// Immediately recreate same-name TrainTask while stalePod is STILL Terminating!
	second := mkTask()
	if err := e2eClient.Create(testCtx(t), second); err != nil {
		t.Fatalf("recreate same-name task: %v", err)
	}
	js2 := waitJobSet(t, nsA, r1)
	waitTaskPhase(t, nsA, taskName, trainingv1alpha1.PhaseStarting)
	if cur := getTask(t, nsA, taskName); cur.Status.PreemptionCount != 0 {
		t.Fatalf("recreated task misclassified stale Terminating pod as Preempted: preempt=%d",
			cur.Status.PreemptionCount)
	}
	// Release the stale pod finalizer and force-delete (envtest has no kubelet to expire 30s grace period).
	var stalePod corev1.Pod
	if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: nsA, Name: stalePodName}, &stalePod); err == nil {
		orig := stalePod.DeepCopy()
		stalePod.Finalizers = nil
		_ = e2eClient.Patch(testCtx(t), &stalePod, client.MergeFrom(orig))
		_ = e2eClient.Delete(testCtx(t), &stalePod, client.GracePeriodSeconds(0))
	}
	waitFor(t, "stale Terminating pod gone", func() (bool, error) {
		var p corev1.Pod
		err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: nsA, Name: stalePodName}, &p)
		return apierrors.IsNotFound(err), nil
	})
	upsertWorkerPod(t, podSpecInput{
		ns: nsA, taskName: taskName, roundName: r1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode1, jobSetUID: js2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, nsA, taskName, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, nsA, r1, true)
	doneSecond := waitTaskPhase(t, nsA, taskName, trainingv1alpha1.PhaseSucceeded)
	if doneSecond.Status.PreemptionCount != 0 {
		t.Fatalf("expected preemptionCount=0 on recreated task, got %d", doneSecond.Status.PreemptionCount)
	}

	// --- B. Foreign JobSet cleanup, preemption, & TTL/CR auto-GC ---
	nsB := newTestNamespace(t, "js-cleanup")
	zeroTTL := 0
	deleteCR := 2
	startManager(t, managerOpts{
		watchNamespaces:         []string{nsB},
		defaultTTLSeconds:       &zeroTTL,
		deleteFinishedAfterSecs: &deleteCR,
	})

	jsTaskName := "jobset-full-cycle"
	jsR1 := render.Names(jsTaskName, render.Round{RunID: 1, Round: 1})
	foreignJS := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jsR1,
			Namespace: nsB,
			Labels:    map[string]string{render.ManagedByLabel: render.ManagedByValue},
		},
	}
	if err := e2eClient.Create(testCtx(t), foreignJS); err != nil {
		t.Fatalf("create foreign JobSet: %v", err)
	}
	foreignJSUID := foreignJS.UID

	jsTask := &trainingv1alpha1.TrainTask{
		Name:      jsTaskName,
		Namespace: nsB,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			Ports:          []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(2))},
		},
	}
	if err := e2eClient.Create(testCtx(t), jsTask); err != nil {
		t.Fatalf("create jobset task: %v", err)
	}

	// 1. Foreign JobSet replaced by owned JobSet.
	var ownedJS jobsetv1alpha2.JobSet
	waitFor(t, "foreign JobSet replaced by owned JobSet", func() (bool, error) {
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: nsB, Name: jsR1}, &ownedJS); err != nil {
			return false, err
		}
		return ownedJS.UID != foreignJSUID && metav1.IsControlledBy(&ownedJS, jsTask), nil
	})
	upsertWorkerPod(t, podSpecInput{
		ns: nsB, taskName: jsTaskName, roundName: jsR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: ownedJS.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, nsB, jsTaskName, trainingv1alpha1.PhaseRunning)

	// 2. Preemption (Kueue re-suspends JobSet) -> round 2 created after backoff.
	setJobSetSuspend(t, nsB, jsR1, true)
	waitTaskPhase(t, nsB, jsTaskName, trainingv1alpha1.PhaseRecovering)
	jsR2 := render.Names(jsTaskName, render.Round{RunID: 1, Round: 2})
	ownedJS2 := waitJobSet(t, nsB, jsR2)
	upsertWorkerPod(t, podSpecInput{
		ns: nsB, taskName: jsTaskName, roundName: jsR2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode1, jobSetUID: ownedJS2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, nsB, jsTaskName, trainingv1alpha1.PhaseRunning)

	// 3. Complete JobSet -> Succeeded -> TTL=0 cleans JobSet/Svc, deleteFinished=2s GCs TrainTask CR!
	completeJobSet(t, nsB, jsR2, true)
	waitFor(t, "jobset TrainTask CR auto-GCed with zero orphans", func() (bool, error) {
		var cur trainingv1alpha1.TrainTask
		err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: nsB, Name: jsTaskName}, &cur)
		return apierrors.IsNotFound(err), nil
	})
	assertNoTaskJobSets(t, nsB, jsTaskName)
	assertNoTaskServices(t, nsB, jsTaskName)
}

// TestE2E_DownstreamJobCreationFailedSurfacing verifies against a real kube-apiserver
// and compiled manager binary that:
//   - Deterministic JobSet JobCreationFailed warning events (e.g. ValidatingAdmissionPolicy)
//     fast-fail within seconds into StartupCheckFailed/RestartsExhausted with zero orphan
//     JobSets/Services and without blacklisting nodes.
//   - Transient quota JobCreationFailed warning events surface in status.message without
//     killing the task, allowing smooth recovery once worker Pods appear.
func TestE2E_DownstreamJobCreationFailedSurfacing(t *testing.T) {
	ns := newTestNamespace(t, "jobcreate")
	startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	// A. Deterministic ValidatingAdmissionPolicy rejection -> fast-fail + cleanup.
	vapTask := &trainingv1alpha1.TrainTask{
		Name:      "vap-jobcreate-fail",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			Ports:          []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))},
		},
	}
	if err := e2eClient.Create(testCtx(t), vapTask); err != nil {
		t.Fatalf("create vapTask: %v", err)
	}
	vapR1 := render.Names(vapTask.Name, render.Round{RunID: 1, Round: 1})
	vapJS := waitJobSet(t, ns, vapR1)

	vapEv := &corev1.Event{
		Name:      "vap-job-creation-failed",
		Namespace: ns,
		Type:      corev1.EventTypeWarning,
		Reason:    "JobCreationFailed",
		Message: fmt.Sprintf(
			`job "%s-node-0" creation failed with error: jobs.batch "%s-node-0" is forbidden: `+
				`ValidatingAdmissionPolicy 'workspace-workload-image-policy' denied request`,
			vapR1, vapR1,
		),
		InvolvedObject: corev1.ObjectReference{
			APIVersion: jobsetv1alpha2.SchemeGroupVersion.String(),
			Kind:       "JobSet",
			Namespace:  ns,
			Name:       vapJS.Name,
			UID:        vapJS.UID,
		},
		LastTimestamp: metav1.Now(),
	}
	if err := e2eClient.Create(testCtx(t), vapEv); err != nil {
		t.Fatalf("create JobCreationFailed event: %v", err)
	}

	vapDone := waitTaskPhase(t, ns, vapTask.Name, trainingv1alpha1.PhaseFailed)
	if vapDone.Status.Reason != trainingv1alpha1.ReasonRestartsExhausted {
		t.Fatalf("reason = %s, want RestartsExhausted", vapDone.Status.Reason)
	}
	if !strings.Contains(vapDone.Status.LastFailureSummary, "ValidatingAdmissionPolicy") {
		t.Fatalf("LastFailureSummary = %q, want ValidatingAdmissionPolicy detail", vapDone.Status.LastFailureSummary)
	}
	if len(vapDone.Status.ExcludedNodes) != 0 || vapDone.Status.NodeFailureCount != 0 {
		t.Fatalf("policy rejection must not blacklist nodes: excluded=%v nf=%d",
			vapDone.Status.ExcludedNodes, vapDone.Status.NodeFailureCount)
	}
	assertNoTaskJobSets(t, ns, vapTask.Name)
	assertNoTaskServices(t, ns, vapTask.Name)

	// B. Transient quota rejection -> surfaced in Starting, recovers once Pod runs.
	quotaTask := &trainingv1alpha1.TrainTask{
		Name:      "quota-jobcreate-wait",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))},
		},
	}
	if err := e2eClient.Create(testCtx(t), quotaTask); err != nil {
		t.Fatalf("create quotaTask: %v", err)
	}
	qR1 := render.Names(quotaTask.Name, render.Round{RunID: 1, Round: 1})
	qJS := waitJobSet(t, ns, qR1)

	quotaEv := &corev1.Event{
		Name:      "quota-job-creation-failed",
		Namespace: ns,
		Type:      corev1.EventTypeWarning,
		Reason:    "JobCreationFailed",
		Message: fmt.Sprintf(
			`job "%s-node-0" creation failed with error: jobs.batch "%s-node-0" is forbidden: `+
				`exceeded quota: namespace-quota`,
			qR1, qR1,
		),
		InvolvedObject: corev1.ObjectReference{
			APIVersion: jobsetv1alpha2.SchemeGroupVersion.String(),
			Kind:       "JobSet",
			Namespace:  ns,
			Name:       qJS.Name,
			UID:        qJS.UID,
		},
		LastTimestamp: metav1.Now(),
	}
	if err := e2eClient.Create(testCtx(t), quotaEv); err != nil {
		t.Fatalf("create quota event: %v", err)
	}

	waitFor(t, "quota JobCreationFailed surfaced in Starting", func() (bool, error) {
		cur := getTask(t, ns, quotaTask.Name)
		if cur.Status.Phase != trainingv1alpha1.PhaseStarting {
			return false, fmt.Errorf("phase=%s msg=%q", cur.Status.Phase, cur.Status.Message)
		}
		if !strings.Contains(cur.Status.Message, "exceeded quota") {
			return false, fmt.Errorf("waiting for quota message, got %q", cur.Status.Message)
		}
		return true, nil
	})

	// Once quota frees up and worker Pod starts, task transitions smoothly to Running -> Succeeded.
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: quotaTask.Name, roundName: qR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: qJS.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, quotaTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, qR1, true)
	waitTaskPhase(t, ns, quotaTask.Name, trainingv1alpha1.PhaseSucceeded)
}

func assertNodeExcludedInAffinity(t *testing.T, js *jobsetv1alpha2.JobSet, nodeName string) {
	t.Helper()
	aff := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Affinity
	if aff == nil || aff.NodeAffinity == nil ||
		aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatalf("JobSet %s missing NodeAffinity excluding %s", js.Name, nodeName)
	}
	for _, term := range aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == render.HostnameLabel && expr.Operator == corev1.NodeSelectorOpNotIn &&
				slices.Contains(expr.Values, nodeName) {
				return
			}
		}
	}
	t.Fatalf("JobSet %s NodeAffinity did not exclude %s: %+v", js.Name, nodeName, aff.NodeAffinity)
}

func assertRedactedNodeReport(t *testing.T, taskName, wantNode, forbiddenSubstr string) {
	t.Helper()
	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	waitFor(t, fmt.Sprintf("redacted NodeReport for %s on %s", taskName, wantNode), func() (bool, error) {
		if err := e2eClient.List(testCtx(t), &reports, client.MatchingLabels{render.TaskLabel: taskName}); err != nil {
			return false, err
		}
		for i := range reports.Items {
			node, _, _ := unstructured.NestedString(reports.Items[i].Object, "spec", "nodeName")
			if node == wantNode {
				ev, _, _ := unstructured.NestedString(reports.Items[i].Object, "spec", "evidence")
				if forbiddenSubstr != "" && strings.Contains(ev, forbiddenSubstr) {
					return false, fmt.Errorf("secret %q leaked into NodeReport evidence: %s", forbiddenSubstr, ev)
				}
				return true, nil
			}
		}
		return false, fmt.Errorf("no NodeReport yet for %s on %s", taskName, wantNode)
	})
}
