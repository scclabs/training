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
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/event"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/adapters/nodehealth"
	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/render"
)

// TestE2E_MainPreflight_GreyFaults_And_NodeHealthTransitions verifies:
//   - Main-container preflight gate failure ([training-preflight-failed]) under
//     --allow-preflight-init-devices=false charges nodeFailureCount (restartCount=0),
//     excludes the bad node on round 2, files a redacted NodeReport, and recovers
//   - Grey-fault auto-isolation (Xid/NCCL) vs false-positive guard (ordinary Python error)
//   - Real Node watch transitions for custom --unhealthy-node-conditions and --unhealthy-node-taints.
func TestE2E_MainPreflight_GreyFaults_And_NodeHealthTransitions(t *testing.T) {
	ns := newTestNamespace(t, "faultdiag")
	f := false
	startManager(t, managerOpts{
		watchNamespaces:           []string{ns},
		enableWebhook:             true,
		webhookNamespace:          ns,
		enableNodeReporting:       true,
		allowPreflightInitDevices: &f,
		unhealthyNodeConditions:   []string{"GPUXidError=True"},
		unhealthyNodeTaints:       []string{"scclabs.dev/gpu-broken=true"},
	})

	// --- A. Main-container preflight gate failure -> NodeFailure recovery + redacted NodeReport ---
	pfNode := createTestNode(t, "pf-bad")
	pfTask := &trainingv1alpha1.TrainTask{
		Name:      "main-preflight-recover",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        1,
			PreflightCheck: &trainingv1alpha1.PreflightCheckSpec{Enabled: true},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: true, MaxRestarts: 2},
		},
	}
	if err := e2eClient.Create(testCtx(t), pfTask); err != nil {
		t.Fatalf("create pfTask: %v", err)
	}
	cleanupNodeReportsForTask(t, pfTask.Name)

	pfR1 := render.Names(pfTask.Name, render.Round{RunID: 1, Round: 1})
	pfTJ1 := waitTrainJob(t, ns, pfR1)
	pfJS1 := ensureBackingJobSet(t, pfTJ1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: pfTask.Name, roundName: pfR1, runID: 1, round: 1,
		index: 0, nodeName: pfNode, jobSetUID: pfJS1.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 1,
					Message:  render.PreflightFailureMarker + "nvidia-smi found 0 GPUs token=ghp_1234567890abcdef1234567890abcdef1234",
				}},
			}},
		},
	})
	// Round 2 must be created after backoff (~4-6s) with pfNode excluded in NodeAffinity.
	pfR2 := render.Names(pfTask.Name, render.Round{RunID: 1, Round: 2})
	pfTJ2 := waitTrainJob(t, ns, pfR2)
	pfRT2 := waitTrainingRuntime(t, ns, pfR2)
	assertNodeExcludedInAffinity(t, pfRT2, pfNode)
	pfJS2 := ensureBackingJobSet(t, pfTJ2)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: pfTask.Name, roundName: pfR2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode0, jobSetUID: pfJS2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, pfTask.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, pfR2, true)
	pfDone := waitTaskPhase(t, ns, pfTask.Name, trainingv1alpha1.PhaseSucceeded)
	if pfDone.Status.NodeFailureCount != 1 || pfDone.Status.RestartCount != 0 {
		t.Fatalf("main-container preflight must charge nodeFailureCount=1 restartCount=0, got nf=%d r=%d",
			pfDone.Status.NodeFailureCount, pfDone.Status.RestartCount)
	}
	if strings.Contains(pfDone.Status.LastFailureSummary, "ghp_") {
		t.Fatalf("secret leaked in lastFailureSummary: %s", pfDone.Status.LastFailureSummary)
	}
	assertRedactedNodeReport(t, pfTask.Name, pfNode, "ghp_")

	// --- B. Grey-fault (Xid/NCCL) auto-isolation vs false-positive guard (ordinary Python error) ---
	xidNode := createTestNode(t, "xid-bad")
	greyTask := &trainingv1alpha1.TrainTask{
		Name:      "grey-fault-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: true, MaxRestarts: 3},
		},
	}
	if err := e2eClient.Create(testCtx(t), greyTask); err != nil {
		t.Fatalf("create greyTask: %v", err)
	}
	cleanupNodeReportsForTask(t, greyTask.Name)

	// Round 1: real Xid 79 hardware fault -> excludes xidNode & files redacted NodeReport.
	gR1 := render.Names(greyTask.Name, render.Round{RunID: 1, Round: 1})
	gTJ1 := waitTrainJob(t, ns, gR1)
	gJS1 := ensureBackingJobSet(t, gTJ1)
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
	gTJ2 := waitTrainJob(t, ns, gR2)
	gJS2 := ensureBackingJobSet(t, gTJ2)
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
	gTJ3 := waitTrainJob(t, ns, gR3)
	gJS3 := ensureBackingJobSet(t, gTJ3)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: greyTask.Name, roundName: gR3, runID: 1, round: 3,
		index: 0, nodeName: e2eNode1, jobSetUID: gJS3.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, greyTask.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, gR3, true)
	gDone := waitTaskPhase(t, ns, greyTask.Name, trainingv1alpha1.PhaseSucceeded)
	if !slices.Contains(gDone.Status.ExcludedNodes, xidNode) || slices.Contains(gDone.Status.ExcludedNodes, e2eNode1) {
		t.Fatalf("expected only xidNode excluded (not e2eNode1), got %v", gDone.Status.ExcludedNodes)
	}
	if gDone.Status.RestartCount != 2 {
		t.Fatalf("expected restartCount=2 across two ExitCode rounds, got %d", gDone.Status.RestartCount)
	}

	// --- C. Node health Watch transitions: custom NodeCondition + custom Taint ---
	condNode := createTestNode(t, "cond-bad")
	taintNode := createTestNode(t, "taint-bad")
	nodeTask := &trainingv1alpha1.TrainTask{
		Name:      "node-health-watch",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: true, MaxRestarts: 2},
		},
	}
	if err := e2eClient.Create(testCtx(t), nodeTask); err != nil {
		t.Fatalf("create nodeTask: %v", err)
	}

	// Round 1 on condNode -> flip GPUXidError=True -> Node Watch immediately triggers NodeFailure.
	nR1 := render.Names(nodeTask.Name, render.Round{RunID: 1, Round: 1})
	nTJ1 := waitTrainJob(t, ns, nR1)
	nJS1 := ensureBackingJobSet(t, nTJ1)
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
	nTJ2 := waitTrainJob(t, ns, nR2)
	nJS2 := ensureBackingJobSet(t, nTJ2)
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
	nTJ3 := waitTrainJob(t, ns, nR3)
	nJS3 := ensureBackingJobSet(t, nTJ3)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: nodeTask.Name, roundName: nR3, runID: 1, round: 3,
		index: 0, nodeName: e2eNode0, jobSetUID: nJS3.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, nodeTask.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, nR3, true)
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
//   - TrainJob DeadlineExceeded -> terminal Failed (MaxRuntimeExceeded) without retries
//   - Pod Evicted -> Preempted budget isolation; Pod NodeShutdown -> NodeFailure + node exclusion
//   - QueueTimeoutSeconds expiry -> Interrupted (QueueTimeout) + suspended workload & NetworkPolicy cleanup.
func TestE2E_StartupErrors_MaxRuntime_QueueTimeout_Eviction_And_Shutdown(t *testing.T) {
	ns := newTestNamespace(t, "outcomes")
	startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableWebhook:       true,
		webhookNamespace:    ns,
		defaultQueueName:    e2eDefaultQueue,
		enableNetworkPolicy: true,
	})

	// --- A. ImagePullBackOff fast-fail without blacklisting node ---
	imgTask := &trainingv1alpha1.TrainTask{
		Name:      "img-pull-fail",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          "registry.local/missing:nope",
			Command:        []string{e2eTestCmd},
			Workers:        1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: false, MaxRestarts: 0},
		},
	}
	if err := e2eClient.Create(testCtx(t), imgTask); err != nil {
		t.Fatalf("create imgTask: %v", err)
	}
	iR1 := render.Names(imgTask.Name, render.Round{RunID: 1, Round: 1})
	iTJ := waitTrainJob(t, ns, iR1)
	iJS := ensureBackingJobSet(t, iTJ)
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
	assertNoTaskRoundWorkloads(t, ns, imgTask.Name)
	assertNoTaskNetworkResources(t, ns, imgTask.Name)

	// --- B. DeadlineExceeded -> immediate terminal MaxRuntimeExceeded (no retries) ---
	rtTask := &trainingv1alpha1.TrainTask{
		Name:      "deadline-job",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        1,
			Ports:          []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: true, MaxRestarts: 5, MaxRuntimeSeconds: 120},
		},
	}
	if err := e2eClient.Create(testCtx(t), rtTask); err != nil {
		t.Fatalf("create rtTask: %v", err)
	}
	rtR1 := render.Names(rtTask.Name, render.Round{RunID: 1, Round: 1})
	rtTJ := waitTrainJob(t, ns, rtR1)
	rtJS := ensureBackingJobSet(t, rtTJ)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: rtTask.Name, roundName: rtR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: rtJS.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, rtTask.Name, trainingv1alpha1.PhaseRunning)
	// Signal TrainJobFailed with DeadlineExceeded reason.
	waitFor(t, "patch TrainJob DeadlineExceeded", func() (bool, error) {
		var tj trainerv1alpha1.TrainJob
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: rtR1}, &tj); err != nil {
			return false, err
		}
		orig := tj.DeepCopy()
		tj.Status.Conditions = []metav1.Condition{{
			Type:               trainerv1alpha1.TrainJobFailed,
			Status:             metav1.ConditionTrue,
			Reason:             trainerv1alpha1.TrainJobDeadlineExceededReason,
			Message:            "job exceeded active deadline",
			LastTransitionTime: metav1.Now(),
		}}
		return e2eClient.Status().Patch(testCtx(t), &tj, client.MergeFrom(orig)) == nil, nil
	})
	rtDone := waitTaskPhase(t, ns, rtTask.Name, trainingv1alpha1.PhaseFailed)
	if rtDone.Status.Reason != trainingv1alpha1.ReasonMaxRuntimeExceeded || rtDone.Status.RestartCount != 0 {
		t.Fatalf("expected MaxRuntimeExceeded with 0 restarts, got reason=%s restarts=%d",
			rtDone.Status.Reason, rtDone.Status.RestartCount)
	}
	assertNoTaskRoundWorkloads(t, ns, rtTask.Name)
	assertNoTaskNetworkResources(t, ns, rtTask.Name)

	// --- C. Pod Evicted (Preempted) + Pod NodeShutdown (NodeFailure) budget separation ---
	evictTask := &trainingv1alpha1.TrainTask{
		Name:      "evict-shutdown-job",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: true, MaxRestarts: 0},
		},
	}
	if err := e2eClient.Create(testCtx(t), evictTask); err != nil {
		t.Fatalf("create evictTask: %v", err)
	}
	// Round 1: Evicted -> Preempted (does not consume MaxRestarts=0!).
	eR1 := render.Names(evictTask.Name, render.Round{RunID: 1, Round: 1})
	eTJ1 := waitTrainJob(t, ns, eR1)
	eJS1 := ensureBackingJobSet(t, eTJ1)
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
	eTJ2 := waitTrainJob(t, ns, eR2)
	eJS2 := ensureBackingJobSet(t, eTJ2)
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
	eTJ3 := waitTrainJob(t, ns, eR3)
	eJS3 := ensureBackingJobSet(t, eTJ3)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: evictTask.Name, roundName: eR3, runID: 1, round: 3,
		index: 0, nodeName: e2eNode0, jobSetUID: eJS3.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, evictTask.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, eR3, true)
	eDone := waitTaskPhase(t, ns, evictTask.Name, trainingv1alpha1.PhaseSucceeded)
	if eDone.Status.PreemptionCount != 1 || eDone.Status.NodeFailureCount != 1 || eDone.Status.RestartCount != 0 {
		t.Fatalf("unexpected budget separation: preempt=%d nf=%d restart=%d",
			eDone.Status.PreemptionCount, eDone.Status.NodeFailureCount, eDone.Status.RestartCount)
	}
	if !slices.Contains(eDone.Status.ExcludedNodes, e2eNode2) {
		t.Fatalf("NodeShutdown should exclude e2eNode2, got %v", eDone.Status.ExcludedNodes)
	}

	// --- D. QueueTimeout -> Interrupted (QueueTimeout) + cleanup of suspended TrainJob & NetworkPolicy ---
	qTask := &trainingv1alpha1.TrainTask{
		Name:      "queue-timeout-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{QueueTimeoutSeconds: 60},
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
	assertNoTaskRoundWorkloads(t, ns, qTask.Name)
	assertNoTaskNetworkResources(t, ns, qTask.Name)
}

// TestE2E_StaleTerminatingPods_SameNameRecreate_And_JobSetLifecycleCleanup verifies:
//   - Recreating a same-name TrainTask while old Terminating pods (carrying old jobset-uid)
//     still exist does NOT misclassify the new task as Preempted
//   - Native jobset backend: foreign JobSet cleanup, preemption recovery, suspend cleanup,
//     and terminal TTL + CR auto-GC with zero residual JobSets, Services, or NetworkPolicies.
func TestE2E_StaleTerminatingPods_SameNameRecreate_And_JobSetLifecycleCleanup(t *testing.T) {
	// --- A. Same-name recreate while old Terminating pod still exists ---
	nsA := newTestNamespace(t, "recreate")
	startManager(t, managerOpts{
		watchNamespaces:     []string{nsA},
		enableNetworkPolicy: true,
	})

	taskName := "recreate-same-name"
	mkTask := func() *trainingv1alpha1.TrainTask {
		return &trainingv1alpha1.TrainTask{
			Name:      taskName,
			Namespace: nsA,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:   e2eTestImage,
				Command: []string{e2eTestCmd},
				Workers: 1,
			},
		}
	}
	first := mkTask()
	if err := e2eClient.Create(testCtx(t), first); err != nil {
		t.Fatalf("create first task: %v", err)
	}
	r1 := render.Names(taskName, render.Round{RunID: 1, Round: 1})
	tj1 := waitTrainJob(t, nsA, r1)
	js1 := ensureBackingJobSet(t, tj1)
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

	// Delete first task & its backing round objects, while leaving stalePod stuck in Terminating!
	_ = e2eClient.Delete(testCtx(t), first)
	_ = e2eClient.Delete(testCtx(t), tj1)
	_ = e2eClient.Delete(testCtx(t), &trainerv1alpha1.TrainingRuntime{Name: r1, Namespace: nsA})
	_ = e2eClient.Delete(testCtx(t), js1)
	_ = e2eClient.Delete(testCtx(t), &corev1.Pod{Name: stalePodName, Namespace: nsA})
	waitFor(t, "first task and old round objects deleted while pod remains Terminating", func() (bool, error) {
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
	tj2 := waitTrainJob(t, nsA, r1)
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
	js2 := ensureBackingJobSet(t, tj2)
	upsertWorkerPod(t, podSpecInput{
		ns: nsA, taskName: taskName, roundName: r1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode1, jobSetUID: js2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, nsA, taskName, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, nsA, r1, true)
	doneSecond := waitTaskPhase(t, nsA, taskName, trainingv1alpha1.PhaseSucceeded)
	if doneSecond.Status.PreemptionCount != 0 {
		t.Fatalf("expected preemptionCount=0 on recreated task, got %d", doneSecond.Status.PreemptionCount)
	}

	// --- B. Native jobset backend: foreign JobSet cleanup, preemption, suspend & TTL/CR auto-GC ---
	nsB := newTestNamespace(t, "js-cleanup")
	zeroTTL := 0
	deleteCR := 2
	startManager(t, managerOpts{
		watchNamespaces:         []string{nsB},
		executionBackend:        controller.ExecutionBackendJobSet,
		enableNetworkPolicy:     true,
		defaultTTLSeconds:       &zeroTTL,
		deleteFinishedAfterSecs: &deleteCR,
	})

	jsTaskName := "jobset-full-cycle"
	jsR1 := render.Names(jsTaskName, render.Round{RunID: 1, Round: 1})
	foreignJS := &jobsetv1alpha2.JobSet{
		Name:      jsR1,
		Namespace: nsB,
		Labels:    map[string]string{render.ManagedByLabel: render.ManagedByValue},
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
			Workers:        1,
			Ports:          []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: true, MaxRestarts: 2},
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

	// 3. Complete JobSet -> Succeeded -> TTL=0 cleans JobSet/Svc/NP, deleteFinished=2s GCs TrainTask CR!
	completeJobSet(t, nsB, jsR2, true)
	waitFor(t, "jobset TrainTask CR auto-GCed with zero orphans", func() (bool, error) {
		var cur trainingv1alpha1.TrainTask
		err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: nsB, Name: jsTaskName}, &cur)
		return apierrors.IsNotFound(err), nil
	})
	assertNoTaskJobSets(t, nsB, jsTaskName)
	assertNoTaskNetworkResources(t, nsB, jsTaskName)
}

// TestE2E_Prometheus_ExportedLabels_GPUIdle_WarnRecovery_And_OutageGuard exercises the real
// TelemetryProber + PrometheusGPUReader + TrainTaskReconciler against the real envtest apiserver
// and a mock Prometheus/VictoriaMetrics server emitting exported_namespace/exported_pod series:
//   - Multi-GPU max aggregation across exported_* series (0% + 82% => healthy)
//   - Action: Warn -> GPUUtilizationLow=True -> GPU rebound -> GPUUtilizationLow=False
//   - Prometheus outage after 0% sample -> stale-snapshot guard prevents false GPUIdleDetected
//   - Prometheus recovery -> Action: Fail -> PhaseFailed (GPUIdleDetected) + zero orphans.
func TestE2E_Prometheus_ExportedLabels_GPUIdle_WarnRecovery_And_OutageGuard(t *testing.T) {
	ns := newTestNamespace(t, "prom-idle")
	prom := newMockPromServer(t, "")

	baseTime := time.Now().UTC().Truncate(time.Second)
	var simNowUnix atomic.Int64
	simNowUnix.Store(baseTime.Unix())
	nowFn := func() time.Time { return time.Unix(simNowUnix.Load(), 0).UTC() }

	mgr, err := ctrl.NewManager(e2eRestCfg, ctrl.Options{
		Scheme:                 e2eScheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
		Controller:             config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatalf("create in-process manager: %v", err)
	}
	telemetryCh := make(chan event.GenericEvent, 64)
	prober := &controller.TelemetryProber{
		Client:       mgr.GetClient(),
		GPUReader:    &controller.PrometheusGPUReader{BaseURL: prom.URL()},
		Events:       telemetryCh,
		TickInterval: 100 * time.Millisecond,
		Now:          nowFn,
	}
	if err := mgr.Add(prober); err != nil {
		t.Fatalf("add telemetry prober: %v", err)
	}
	rec := &controller.TrainTaskReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		EnableTaskNetworkPolicy: true,
		TelemetryProber:         prober,
		TelemetryEvents:         telemetryCh,
		Now:                     nowFn,
	}
	if err := rec.SetupWithManager(mgr); err != nil {
		t.Fatalf("setup reconciler: %v", err)
	}

	mgrCtx, cancelMgr := context.WithCancel(context.Background())
	mgrDone := make(chan error, 1)
	go func() { mgrDone <- mgr.Start(mgrCtx) }()
	t.Cleanup(func() {
		cancelMgr()
		<-mgrDone
	})
	if !mgr.GetCache().WaitForCacheSync(testCtx(t)) {
		t.Fatal("in-process manager cache failed to sync")
	}

	// --- A. Multi-GPU exported_* max + Warn -> Recovery ---
	warnTask := &trainingv1alpha1.TrainTask{
		Name:      "gpu-warn-recover",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			Workers: 1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				StallDetection: &trainingv1alpha1.StallDetectionSpec{
					Enabled:                  true,
					LogInactivitySeconds:     3600,
					MinGPUUtilizationPercent: new(int32(10)),
					GPUIdleDurationSeconds:   60,
					Action:                   "Warn",
				},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), warnTask); err != nil {
		t.Fatalf("create warnTask: %v", err)
	}
	wR1 := render.Names(warnTask.Name, render.Round{RunID: 1, Round: 1})
	wTJ := waitTrainJob(t, ns, wR1)
	wJS := ensureBackingJobSet(t, wTJ)
	wPod := upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: warnTask.Name, roundName: wR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: wJS.UID,
		status: runningReadyPodStatus(baseTime.Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, warnTask.Name, trainingv1alpha1.PhaseRunning)

	// 1. Multi-GPU series [0.0, 82.0] via exported_* labels -> max is 82% -> never triggers idle.
	prom.SetExportedPodUtils(ns, wPod, []float64{0.0, 82.0})
	simNowUnix.Store(baseTime.Add(30 * time.Second).Unix())
	waitFor(t, "Prometheus scraped exported_* series", func() (bool, error) {
		return prom.Hits() >= 2, nil
	})
	condLow := meta.FindStatusCondition(
		getTask(t, ns, warnTask.Name).Status.Conditions, controller.ConditionGPUUtilizationLow,
	)
	if condLow != nil {
		t.Fatalf("multi-GPU pod with [0%%, 82%%] must not trigger GPUUtilizationLow: %+v", condLow)
	}

	// 2. Both GPUs drop to [0.5, 1.0] -> advance clock past 60s -> GPUUtilizationLow=True.
	prom.SetExportedPodUtils(ns, wPod, []float64{0.5, 1.0})
	simNowUnix.Store(baseTime.Add(60 * time.Second).Unix())
	hitsBefore := prom.Hits()
	waitFor(t, "initial idle sample observed", func() (bool, error) { return prom.Hits() >= hitsBefore+2, nil })
	simNowUnix.Store(baseTime.Add(140 * time.Second).Unix())
	waitFor(t, "GPUUtilizationLow=True via exported_* labels", func() (bool, error) {
		cur := getTask(t, ns, warnTask.Name)
		cond := meta.FindStatusCondition(cur.Status.Conditions, controller.ConditionGPUUtilizationLow)
		return cond != nil && cond.Status == metav1.ConditionTrue &&
			cond.Reason == trainingv1alpha1.ReasonGPUIdleDetected, nil
	})

	// 3. GPUs rebound to [75.0, 80.0] -> GPUUtilizationLow recovers to False!
	prom.SetExportedPodUtils(ns, wPod, []float64{75.0, 80.0})
	simNowUnix.Store(baseTime.Add(170 * time.Second).Unix())
	waitFor(t, "GPUUtilizationLow recovers to False", func() (bool, error) {
		cur := getTask(t, ns, warnTask.Name)
		cond := meta.FindStatusCondition(cur.Status.Conditions, controller.ConditionGPUUtilizationLow)
		return cond != nil && cond.Status == metav1.ConditionFalse &&
			cond.Reason == "GPUUtilizationRecovered", nil
	})

	// --- B. Outage stale-snapshot guard + Action: Fail -> PhaseFailed (GPUIdleDetected) ---
	failTask := &trainingv1alpha1.TrainTask{
		Name:      "gpu-idle-fail",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			Workers: 1,
			Ports:   []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				StallDetection: &trainingv1alpha1.StallDetectionSpec{
					Enabled:                  true,
					LogInactivitySeconds:     3600,
					MinGPUUtilizationPercent: new(int32(10)),
					GPUIdleDurationSeconds:   60,
					Action:                   "Fail",
				},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), failTask); err != nil {
		t.Fatalf("create failTask: %v", err)
	}
	fR1 := render.Names(failTask.Name, render.Round{RunID: 1, Round: 1})
	fTJ := waitTrainJob(t, ns, fR1)
	fJS := ensureBackingJobSet(t, fTJ)
	fPod := upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: failTask.Name, roundName: fR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode1, jobSetUID: fJS.UID,
		status: runningReadyPodStatus(nowFn().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, failTask.Name, trainingv1alpha1.PhaseRunning)

	// Sample 1: 0.5% idle observed.
	prom.SetExportedPodUtils(ns, fPod, []float64{0.5})
	simNowUnix.Store(baseTime.Add(200 * time.Second).Unix())
	hitsBefore = prom.Hits()
	waitFor(t, "failTask initial idle sample", func() (bool, error) { return prom.Hits() >= hitsBefore+2, nil })

	// Prometheus fails with HTTP 500 across the 60s window -> stale-snapshot guard keeps task Running!
	prom.SetMode(promModeError500)
	simNowUnix.Store(baseTime.Add(280 * time.Second).Unix())
	hitsBefore = prom.Hits()
	waitFor(t, "Prometheus 500 tripped circuit", func() (bool, error) { return prom.Hits() >= hitsBefore+1, nil })
	time.Sleep(350 * time.Millisecond)
	if cur := getTask(t, ns, failTask.Name); cur.Status.Phase != trainingv1alpha1.PhaseRunning {
		t.Fatalf("stale snapshot during Prometheus 500 must NOT fail task, got phase=%s reason=%s",
			cur.Status.Phase, cur.Status.Reason)
	}

	// Prometheus recovers past circuit-breaker window (30s) -> confirmed idle -> Failed (GPUIdleDetected) + cleanup!
	prom.SetMode(promModeOK)
	simNowUnix.Store(baseTime.Add(340 * time.Second).Unix())
	fDone := waitTaskPhase(t, ns, failTask.Name, trainingv1alpha1.PhaseFailed)
	if fDone.Status.Reason != trainingv1alpha1.ReasonGPUIdleDetected {
		t.Fatalf("reason = %q, want GPUIdleDetected", fDone.Status.Reason)
	}
	assertNoTaskRoundWorkloads(t, ns, failTask.Name)
	assertNoTaskNetworkResources(t, ns, failTask.Name)
}

func assertNodeExcludedInAffinity(t *testing.T, rt *trainerv1alpha1.TrainingRuntime, nodeName string) {
	t.Helper()
	aff := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Affinity
	if aff == nil || aff.NodeAffinity == nil ||
		aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatalf("TrainingRuntime %s missing NodeAffinity excluding %s", rt.Name, nodeName)
	}
	for _, term := range aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == render.HostnameLabel && expr.Operator == corev1.NodeSelectorOpNotIn &&
				slices.Contains(expr.Values, nodeName) {
				return
			}
		}
	}
	t.Fatalf("TrainingRuntime %s NodeAffinity did not exclude %s: %+v", rt.Name, nodeName, aff.NodeAffinity)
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
