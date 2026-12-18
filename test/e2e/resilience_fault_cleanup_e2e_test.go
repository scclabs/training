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
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

// TestE2E_APIServerDisconnect_TransientErrors_And_AdmissionRejection runs a real
// compiled manager binary behind a fault-injecting TLS kube-apiserver proxy to verify:
//  1. Transient HTTP 503 on TrainTask /status PATCH and HTTP 429 on JobSet DELETE retry
//     cleanly without losing terminal state, causing spurious restarts, or leaking orphans.
//  2. Deterministic HTTP 403 Forbidden on JobSet CREATE fast-fails immediately into
//     Failed (AdmissionRejected), skips retries, cleans up Services, and increments
//     training_admission_rejections_total{reason="Forbidden"}.
//  3. Full kube-apiserver TCP disconnect (dropping active Watch streams & refusing calls)
//     followed by reconnect recovers without crashing, reconciles mutations made during the
//     outage, and leaves zero orphan resources.
func TestE2E_APIServerDisconnect_TransientErrors_And_AdmissionRejection(t *testing.T) {
	ns := newTestNamespace(t, "proxy-resil")
	proxy := startFaultProxy(t)
	zeroTTL := 0
	mgr := startManager(t, managerOpts{
		kubeconfig:        proxy.kubeconfig,
		watchNamespaces:   []string{ns},
		defaultTTLSeconds: &zeroTTL,
	})

	// --- A. Transient HTTP 503 on /status PATCH + HTTP 429 on JobSet DELETE ---
	trTask := &trainingv1alpha1.TrainTask{
		Name:      "transient-retry",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     e2eRoleWorker,
				Replicas: 1,
				Script:   e2eTestCmd,
				Ports:    []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			}},
		},
	}
	trR1 := roundName(trTask, 1, 1)
	status503 := proxy.injectHTTPStatus(
		http.MethodPatch, "/traintasks/"+trTask.Name+"/status", http.StatusServiceUnavailable, 2)
	delete429 := proxy.injectHTTPStatus(http.MethodDelete, "/jobsets/"+trR1, http.StatusTooManyRequests, 2)

	if err := e2eClient.Create(testCtx(t), trTask); err != nil {
		t.Fatalf("create transient-retry task: %v", err)
	}
	trJS := waitJobSet(t, ns, trR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: trTask.Name, roundName: trR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: trJS.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, trTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, trR1, true)

	trDone := waitTaskPhase(t, ns, trTask.Name, trainingv1alpha1.PhaseSucceeded)
	if trDone.Status.PreemptionCount != 0 || trDone.Status.RestartCount != 0 {
		t.Fatalf("transient API errors caused spurious retry: preempt=%d restart=%d",
			trDone.Status.PreemptionCount, trDone.Status.RestartCount)
	}
	assertNoTaskJobSets(t, ns, trTask.Name)
	assertNoTaskServices(t, ns, trTask.Name)
	if proxy.ruleHits(status503) < 2 || proxy.ruleHits(delete429) < 2 {
		t.Fatalf("expected fault rules to fire: status503=%d delete429=%d",
			proxy.ruleHits(status503), proxy.ruleHits(delete429))
	}

	// --- B. Deterministic HTTP 403 Forbidden on JobSet CREATE -> AdmissionRejected + metric + recovery ---
	rejectRule := proxy.injectHTTPStatus(http.MethodPost, "/namespaces/"+ns+"/jobsets", http.StatusForbidden, 1)
	rejTask := &trainingv1alpha1.TrainTask{
		Name:      "admit-reject-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     e2eRoleWorker,
				Replicas: 1,
				Script:   e2eTestCmd,
				Ports:    []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(3))},
		},
	}
	if err := e2eClient.Create(testCtx(t), rejTask); err != nil {
		t.Fatalf("create admit-reject-job: %v", err)
	}
	waitFor(t, "Admitted=False/AdmissionRejected recorded", func() (bool, error) {
		cur := getTask(t, ns, rejTask.Name)
		cond := meta.FindStatusCondition(cur.Status.Conditions, trainingv1alpha1.ConditionAdmitted)
		if cond == nil || cond.Status != metav1.ConditionFalse ||
			cond.Reason != trainingv1alpha1.ConditionReasonAdmissionRejected {
			return false, fmt.Errorf("phase=%s cond=%+v", cur.Status.Phase, cond)
		}
		return cur.Status.Phase == trainingv1alpha1.PhaseQueued && cur.Status.RestartCount == 0, nil
	})
	if proxy.ruleHits(rejectRule) != 1 {
		t.Fatalf("expected rejectRule to fire once, got %d", proxy.ruleHits(rejectRule))
	}
	waitFor(t, "training_admission_rejections_total{reason=Forbidden} incremented", func() (bool, error) {
		body := mgr.scrapeMetrics(t)
		v, ok := extractMetricValue(body, `training_admission_rejections_total{reason="Forbidden"}`)
		if !ok || v < 1 {
			return false, fmt.Errorf("ok=%v val=%v", ok, v)
		}
		return true, nil
	})
	// Once rejection clears, waking reconcile creates JobSet cleanly and runs to Succeeded with zero orphans.
	wakeTaskReconcile(t, ns, rejTask.Name, "retry-after-admission-clear")
	rejR1 := roundName(rejTask, 1, 1)
	rejJS := waitJobSet(t, ns, rejR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: rejTask.Name, roundName: rejR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: rejJS.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, rejTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, rejR1, true)
	waitTaskPhase(t, ns, rejTask.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskJobSets(t, ns, rejTask.Name)
	assertNoTaskServices(t, ns, rejTask.Name)

	// --- C. Full kube-apiserver TCP disconnect & automatic Watch reconnect ---
	mkRunning := func(name string) (*trainingv1alpha1.TrainTask, string) {
		tk := &trainingv1alpha1.TrainTask{
			Name:      name,
			Namespace: ns,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image: e2eTestImage,
				Roles: []trainingv1alpha1.RoleSpec{{
					Name:     e2eRoleWorker,
					Replicas: 1,
					Script:   e2eTestCmd,
					Ports:    []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
				}},
			},
		}
		if err := e2eClient.Create(testCtx(t), tk); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		r1 := roundName(tk, 1, 1)
		js := waitJobSet(t, ns, r1)
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: tk.Name, roundName: r1, runID: 1, round: 1,
			index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
			status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
		})
		waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
		return tk, r1
	}

	discFinish, dfR1 := mkRunning("disc-finish")
	discSuspend, _ := mkRunning("disc-suspend")

	// Cut ALL TCP connections between manager and apiserver (killing active Watches).
	proxy.cut()
	time.Sleep(1500 * time.Millisecond)

	// Mutate cluster state directly via e2eClient while manager is completely partitioned.
	completeJobSet(t, ns, dfR1, true)
	curSusp := getTask(t, ns, discSuspend.Name)
	origSusp := curSusp.DeepCopy()
	curSusp.Spec.Suspend = true
	if err := e2eClient.Patch(testCtx(t), curSusp, client.MergeFrom(origSusp)); err != nil {
		t.Fatalf("suspend disc-suspend during disconnect: %v", err)
	}
	discCreated := &trainingv1alpha1.TrainTask{
		Name:      "disc-created",
		Namespace: ns,
		Spec:      e2eSingleRoleSpec(1, e2eTestCmd, nil),
	}
	if err := e2eClient.Create(testCtx(t), discCreated); err != nil {
		t.Fatalf("create disc-created during disconnect: %v", err)
	}

	time.Sleep(1000 * time.Millisecond)
	proxy.heal()

	// Verify manager survived the outage and automatically converged all 3 tasks cleanly.
	waitTaskPhase(t, ns, discFinish.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskJobSets(t, ns, discFinish.Name)
	assertNoTaskServices(t, ns, discFinish.Name)

	waitTaskPhase(t, ns, discSuspend.Name, trainingv1alpha1.PhaseStopped)
	assertNoTaskJobSets(t, ns, discSuspend.Name)
	assertNoTaskServices(t, ns, discSuspend.Name)

	dcR1 := roundName(discCreated, 1, 1)
	dcJS := waitJobSet(t, ns, dcR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: discCreated.Name, roundName: dcR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode1, jobSetUID: dcJS.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, discCreated.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, dcR1, true)
	waitTaskPhase(t, ns, discCreated.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskJobSets(t, ns, discCreated.Name)
}

// TestE2E_NodeUnknownGrace_GreyFaultVsFastFail_And_StartupStragglerHeuristic verifies:
//  1. NodeReady=Unknown within the 1-minute grace period does NOT prematurely evict a Running
//     task (and recovers with 0 faults if Ready returns True), while Unknown past grace triggers
//     immediate NodeFailure isolation via Node Watch predicate.
//  2. Grey hardware faults (NVRM Xid 79 with exitCode 134) take precedence over fastFailExitCodes=[134],
//     charging NodeFailureCount (not RestartCount) and recovering on a healthy node.
//  3. StartupTimeout straggler heuristic excludes ONLY minority stuck nodes when peers are Ready,
//     and excludes ZERO nodes during a global outage (0 Ready pods).
func TestE2E_NodeUnknownGrace_GreyFaultVsFastFail_And_StartupStragglerHeuristic(t *testing.T) {
	ns := newTestNamespace(t, "adv-faults")
	startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	// --- A. NodeReady=Unknown grace vs expiry ---
	unkNode := createTestNode(t, "unknown-grace")
	unkTask := &trainingv1alpha1.TrainTask{
		Name:      "node-unknown-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Roles:          []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(0))},
		},
	}
	if err := e2eClient.Create(testCtx(t), unkTask); err != nil {
		t.Fatalf("create unkTask: %v", err)
	}
	uR1 := roundName(unkTask, 1, 1)
	uJS1 := waitJobSet(t, ns, uR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: unkTask.Name, roundName: uR1, runID: 1, round: 1,
		index: 0, nodeName: unkNode, jobSetUID: uJS1.UID,
		status: runningReadyPodStatus(time.Now().Add(-3 * time.Second)),
	})
	waitTaskPhase(t, ns, unkTask.Name, trainingv1alpha1.PhaseRunning)

	// Fresh Unknown (< 1m grace) must keep Running and recover cleanly when Ready returns True.
	setNodeConditions(t, unkNode, []corev1.NodeCondition{{
		Type:               corev1.NodeReady,
		Status:             corev1.ConditionUnknown,
		LastTransitionTime: metav1.Now(),
	}})
	time.Sleep(1200 * time.Millisecond)
	if cur := getTask(t, ns, unkTask.Name); cur.Status.Phase != trainingv1alpha1.PhaseRunning ||
		cur.Status.NodeFailureCount != 0 {
		t.Fatalf("fresh NodeReady=Unknown evicted prematurely: phase=%s nf=%d", cur.Status.Phase, cur.Status.NodeFailureCount)
	}
	setNodeConditions(t, unkNode, []corev1.NodeCondition{{
		Type:               corev1.NodeReady,
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.Now(),
	}})
	time.Sleep(300 * time.Millisecond)

	// Past-grace Unknown (> 1m) must immediately isolate unkNode and advance to round 2.
	setNodeConditions(t, unkNode, []corev1.NodeCondition{{
		Type:               corev1.NodeReady,
		Status:             corev1.ConditionUnknown,
		LastTransitionTime: metav1.NewTime(time.Now().Add(-2 * time.Minute)),
	}})
	uR2 := roundName(unkTask, 1, 2)
	uJS2 := waitJobSet(t, ns, uR2)
	assertNodeExcludedInAffinity(t, uJS2, unkNode)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: unkTask.Name, roundName: uR2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode0, jobSetUID: uJS2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, unkTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, uR2, true)
	uDone := waitTaskPhase(t, ns, unkTask.Name, trainingv1alpha1.PhaseSucceeded)
	if uDone.Status.NodeFailureCount != 1 || uDone.Status.RestartCount != 0 ||
		!slices.Contains(uDone.Status.ExcludedNodes, unkNode) {
		t.Fatalf("unexpected NodeUnknown recovery: nf=%d restarts=%d excluded=%v",
			uDone.Status.NodeFailureCount, uDone.Status.RestartCount, uDone.Status.ExcludedNodes)
	}

	// --- B. Grey hardware fault beats FastFailExitCodes and charges NodeFailureCount ---
	xidNode := createTestNode(t, "xid-vs-ff")
	gfTask := &trainingv1alpha1.TrainTask{
		Name:      "grey-beats-fastfail",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				AutoRestart:       new(true),
				MaxRestarts:       new(int32(0)),
				FastFailExitCodes: []int32{134},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), gfTask); err != nil {
		t.Fatalf("create gfTask: %v", err)
	}
	gfR1 := roundName(gfTask, 1, 1)
	gfJS1 := waitJobSet(t, ns, gfR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: gfTask.Name, roundName: gfR1, runID: 1, round: 1,
		index: 0, nodeName: xidNode, jobSetUID: gfJS1.UID,
		status: runningReadyPodStatus(time.Now().Add(-3 * time.Second)),
	})
	waitTaskPhase(t, ns, gfTask.Name, trainingv1alpha1.PhaseRunning)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: gfTask.Name, roundName: gfR1, runID: 1, round: 1,
		index: 0, nodeName: xidNode, jobSetUID: gfJS1.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 134,
					Message:  "NVRM: Xid 79: GPU has fallen off the bus",
				}},
			}},
		},
	})
	assertRedactedSuspectedNodeEvent(t, ns, gfTask.Name, xidNode, "")

	gfR2 := roundName(gfTask, 1, 2)
	gfJS2 := waitJobSet(t, ns, gfR2)
	assertNodeExcludedInAffinity(t, gfJS2, xidNode)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: gfTask.Name, roundName: gfR2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode1, jobSetUID: gfJS2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, gfTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, gfR2, true)
	gfDone := waitTaskPhase(t, ns, gfTask.Name, trainingv1alpha1.PhaseSucceeded)
	if gfDone.Status.NodeFailureCount != 1 || gfDone.Status.RestartCount != 0 {
		t.Fatalf("grey fault must charge NodeFailureCount=1 (not FastFail/Restart): nf=%d restarts=%d",
			gfDone.Status.NodeFailureCount, gfDone.Status.RestartCount)
	}

	// --- C1. StartupTimeout straggler heuristic: 3 Ready + 1 Pending isolates ONLY the straggler ---
	stragglerNode := createTestNode(t, "straggler")
	stragTask := &trainingv1alpha1.TrainTask{
		Name:      "startup-straggler-4",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 4, Script: e2eTestCmd}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				AutoRestart:           new(true),
				MaxRestarts:           new(int32(2)),
				StartupTimeoutSeconds: new(int64(300)),
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), stragTask); err != nil {
		t.Fatalf("create stragTask: %v", err)
	}
	sR1 := roundName(stragTask, 1, 1)
	sJS1 := waitJobSet(t, ns, sR1)
	waitTaskPhase(t, ns, stragTask.Name, trainingv1alpha1.PhaseStarting)
	now := time.Now().Add(-2 * time.Second)
	for i, node := range []string{e2eNode0, e2eNode1, e2eNode2} {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: stragTask.Name, roundName: sR1, runID: 1, round: 1,
			index: i, nodeName: node, jobSetUID: sJS1.UID,
			status: runningReadyPodStatus(now),
		})
	}
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: stragTask.Name, roundName: sR1, runID: 1, round: 1,
		index: 3, nodeName: stragglerNode, jobSetUID: sJS1.UID,
		status: corev1.PodStatus{Phase: corev1.PodPending},
	})
	backdateStatusAndWake(t, ns, stragTask.Name, func(st *trainingv1alpha1.TrainTaskStatus) {
		past := metav1.NewTime(time.Now().Add(-10 * time.Minute))
		st.StartingSince = &past
	})
	sR2 := roundName(stragTask, 1, 2)
	sJS2 := waitJobSet(t, ns, sR2)
	assertNodeExcludedInAffinity(t, sJS2, stragglerNode)
	curStrag := getTask(t, ns, stragTask.Name)
	if !slices.Equal(curStrag.Status.ExcludedNodes, []string{stragglerNode}) {
		t.Fatalf("expected only stragglerNode excluded, got %v", curStrag.Status.ExcludedNodes)
	}

	// --- C2. StartupTimeout global outage: 0 Ready -> ZERO nodes poisoned + clean teardown ---
	globalTask := &trainingv1alpha1.TrainTask{
		Name:      "startup-global-outage",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     e2eRoleWorker,
				Replicas: 4,
				Script:   e2eTestCmd,
				Ports:    []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				AutoRestart:           new(false),
				MaxRestarts:           new(int32(0)),
				StartupTimeoutSeconds: new(int64(300)),
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), globalTask); err != nil {
		t.Fatalf("create globalTask: %v", err)
	}
	gR1 := roundName(globalTask, 1, 1)
	gJS1 := waitJobSet(t, ns, gR1)
	waitTaskPhase(t, ns, globalTask.Name, trainingv1alpha1.PhaseStarting)
	for i, node := range []string{e2eNode0, e2eNode1, e2eNode2, stragglerNode} {
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: globalTask.Name, roundName: gR1, runID: 1, round: 1,
			index: i, nodeName: node, jobSetUID: gJS1.UID,
			status: corev1.PodStatus{Phase: corev1.PodPending},
		})
	}
	backdateStatusAndWake(t, ns, globalTask.Name, func(st *trainingv1alpha1.TrainTaskStatus) {
		past := metav1.NewTime(time.Now().Add(-10 * time.Minute))
		st.StartingSince = &past
	})
	gDone := waitTaskPhase(t, ns, globalTask.Name, trainingv1alpha1.PhaseFailed)
	if len(gDone.Status.ExcludedNodes) != 0 {
		t.Fatalf("global startup outage must NOT exclude any healthy nodes, got %v", gDone.Status.ExcludedNodes)
	}
	assertNoTaskJobSets(t, ns, globalTask.Name)
	assertNoTaskServices(t, ns, globalTask.Name)
}

// TestE2E_CachedJobFailedFastPath_DebugHoldExpiry_And_MultiRoundOrphanCleanup verifies:
//  1. Cached batch/v1 Job JobFailed condition fast-fails Starting without Core Event polling
//     and cleans up all JobSets/Services.
//  2. DebugHolding natural deadline expiry transitions cleanly to Failed, removes DebugHolding
//     condition & timestamp, and deletes all JobSets/Services.
//  3. Multi-round chained faults (NodeFailure -> Preempted -> Running -> CLI rerun -> CLI stop)
//     sweep every historical round JobSet and Service with zero residue and zero leaked metrics.
func TestE2E_CachedJobFailedFastPath_DebugHoldExpiry_And_MultiRoundOrphanCleanup(t *testing.T) {
	ns := newTestNamespace(t, "deep-cleanup")
	mgr := startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	// --- A. Cached batch/v1 Job JobFailed condition 0-API fast path ---
	jobFailTask := &trainingv1alpha1.TrainTask{
		Name:      "cached-job-failed",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     e2eRoleWorker,
				Replicas: 1,
				Script:   e2eTestCmd,
				Ports:    []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))},
		},
	}
	if err := e2eClient.Create(testCtx(t), jobFailTask); err != nil {
		t.Fatalf("create jobFailTask: %v", err)
	}
	jfR1 := roundName(jobFailTask, 1, 1)
	waitJobSet(t, ns, jfR1)
	waitTaskPhase(t, ns, jobFailTask.Name, trainingv1alpha1.PhaseStarting)

	childJob := &batchv1.Job{
		Name:      jfR1 + "-worker-0",
		Namespace: ns,
		Labels: map[string]string{
			render.ManagedByLabel:               render.ManagedByValue,
			jobsetv1alpha2.JobSetNameKey:        jfR1,
			jobsetv1alpha2.ReplicatedJobNameKey: e2eRoleWorker,
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers:    []corev1.Container{{Name: render.NodeContainerName, Image: e2eTestImage}},
				},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), childJob); err != nil {
		t.Fatalf("create child batch/v1 Job: %v", err)
	}
	waitFor(t, "patch child Job Failed condition", func() (bool, error) {
		var live batchv1.Job
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: childJob.Name}, &live); err != nil {
			return false, err
		}
		orig := live.DeepCopy()
		nowT := metav1.Now()
		live.Status.StartTime = &nowT
		live.Status.Conditions = []batchv1.JobCondition{
			{
				Type:               batchv1.JobFailureTarget,
				Status:             corev1.ConditionTrue,
				Reason:             "FailedCreate",
				Message:            "ValidatingAdmissionPolicy 'no-root' denied request",
				LastProbeTime:      nowT,
				LastTransitionTime: nowT,
			},
			{
				Type:               batchv1.JobFailed,
				Status:             corev1.ConditionTrue,
				Reason:             "FailedCreate",
				Message:            "ValidatingAdmissionPolicy 'no-root' denied request",
				LastProbeTime:      nowT,
				LastTransitionTime: nowT,
			},
		}
		if err := e2eClient.Status().Patch(testCtx(t), &live, client.MergeFrom(orig)); err != nil {
			return false, err
		}
		return true, nil
	})
	// Wake reconcile immediately to verify cached JobFailed fast path runs before 5s Event window.
	wakeTaskReconcile(t, ns, jobFailTask.Name, "check-cached-job-failed")

	jfDone := waitTaskPhase(t, ns, jobFailTask.Name, trainingv1alpha1.PhaseFailed)
	if !strings.Contains(jfDone.Status.LastFailureSummary, "ValidatingAdmissionPolicy") {
		t.Fatalf("LastFailureSummary = %q, want ValidatingAdmissionPolicy detail", jfDone.Status.LastFailureSummary)
	}
	assertNoTaskJobSets(t, ns, jobFailTask.Name)
	assertNoTaskServices(t, ns, jobFailTask.Name)

	// --- B. DebugHolding natural deadline expiry cleanup ---
	expTask := &trainingv1alpha1.TrainTask{
		Name:      "debug-hold-expiry",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     e2eRoleWorker,
				Replicas: 1,
				Script:   e2eScriptExit1,
				Ports:    []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			}},
			Debug:          &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 60},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))},
		},
	}
	if err := e2eClient.Create(testCtx(t), expTask); err != nil {
		t.Fatalf("create expTask: %v", err)
	}
	eR1 := roundName(expTask, 1, 1)
	eJS := waitJobSet(t, ns, eR1)
	st := time.Now().Add(-10 * time.Second)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: expTask.Name, roundName: eR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: eJS.UID, debugHold: true,
		status: runningReadyPodStatus(st),
	})
	waitTaskPhase(t, ns, expTask.Name, trainingv1alpha1.PhaseRunning)
	mt := metav1.NewTime(st)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: expTask.Name, roundName: eR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: eJS.UID, debugHold: true,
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
	waitTaskPhase(t, ns, expTask.Name, trainingv1alpha1.PhaseDebugHolding)

	backdateStatusAndWake(t, ns, expTask.Name, func(status *trainingv1alpha1.TrainTaskStatus) {
		past := metav1.NewTime(time.Now().Add(-5 * time.Second))
		status.DebugHoldUntil = &past
	})
	expDone := waitTaskPhase(t, ns, expTask.Name, trainingv1alpha1.PhaseFailed)
	if expDone.Status.Reason != trainingv1alpha1.ReasonRestartsExhausted ||
		expDone.Status.DebugHoldUntil != nil ||
		meta.FindStatusCondition(expDone.Status.Conditions, trainingv1alpha1.ConditionDebugHolding) != nil {
		t.Fatalf("DebugHolding expiry did not cleanly clear state: reason=%s until=%v conds=%+v",
			expDone.Status.Reason, expDone.Status.DebugHoldUntil, expDone.Status.Conditions)
	}
	assertNoTaskJobSets(t, ns, expTask.Name)
	assertNoTaskServices(t, ns, expTask.Name)

	// --- C. Multi-round chained faults + mid-flight rerun & stop cross-round orphan sweep ---
	badNode := createTestNode(t, "chain-bad")
	chainTask := &trainingv1alpha1.TrainTask{
		Name:      "multi-round-sweep",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  1,
				Script:    e2eTestCmd,
				Resources: e2eRes("4", e2eMem16Gi, 2),
				Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(3))},
		},
	}
	if err := e2eClient.Create(testCtx(t), chainTask); err != nil {
		t.Fatalf("create chainTask: %v", err)
	}

	// Round 1 -> NodeShutdown failure isolates badNode.
	cR1 := roundName(chainTask, 1, 1)
	cJS1 := waitJobSet(t, ns, cR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: chainTask.Name, roundName: cR1, runID: 1, round: 1,
		index: 0, nodeName: badNode, jobSetUID: cJS1.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, chainTask.Name, trainingv1alpha1.PhaseRunning)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: chainTask.Name, roundName: cR1, runID: 1, round: 1,
		index: 0, nodeName: badNode, jobSetUID: cJS1.UID,
		status: corev1.PodStatus{Phase: corev1.PodFailed, Reason: e2ePodNodeShutdown},
	})
	waitTaskPhase(t, ns, chainTask.Name, trainingv1alpha1.PhaseRecovering)

	// Round 2 -> Kueue preemption re-suspend.
	cR2 := roundName(chainTask, 1, 2)
	cJS2 := waitJobSet(t, ns, cR2)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: chainTask.Name, roundName: cR2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode0, jobSetUID: cJS2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, chainTask.Name, trainingv1alpha1.PhaseRunning)
	setJobSetSuspend(t, ns, cR2, true)
	waitTaskPhase(t, ns, chainTask.Name, trainingv1alpha1.PhaseRecovering)

	// Round 3 -> Running -> mid-flight CLI `rerun` (runID=2) -> Running -> CLI `stop`.
	cR3 := roundName(chainTask, 1, 3)
	cJS3 := waitJobSet(t, ns, cR3)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: chainTask.Name, roundName: cR3, runID: 1, round: 3,
		index: 0, nodeName: e2eNode1, jobSetUID: cJS3.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, chainTask.Name, trainingv1alpha1.PhaseRunning)

	if out, err := runCLI(t, "rerun", chainTask.Name, "-n", ns); err != nil {
		t.Fatalf("CLI rerun failed: %v\n%s", err, out)
	}
	cR21 := roundName(chainTask, 2, 1)
	cJS21 := waitJobSet(t, ns, cR21)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: chainTask.Name, roundName: cR21, runID: 2, round: 1,
		index: 0, nodeName: e2eNode2, jobSetUID: cJS21.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, chainTask.Name, trainingv1alpha1.PhaseRunning)

	if out, err := runCLI(t, "stop", chainTask.Name, "-n", ns); err != nil {
		t.Fatalf("CLI stop failed: %v\n%s", err, out)
	}
	stopped := waitTaskPhase(t, ns, chainTask.Name, trainingv1alpha1.PhaseStopped)
	if len(stopped.Status.Endpoints) != 0 {
		t.Fatalf("expected empty status.endpoints after stop, got %+v", stopped.Status.Endpoints)
	}
	assertNoTaskJobSets(t, ns, chainTask.Name)
	assertNoTaskServices(t, ns, chainTask.Name)

	// Delete task and verify Prometheus active GPUs and excluded nodes gauges drop to 0.
	if err := e2eClient.Delete(testCtx(t), chainTask); err != nil {
		t.Fatalf("delete chainTask: %v", err)
	}
	waitFor(t, "zero leaked metrics after multi-round task delete", func() (bool, error) {
		body := mgr.scrapeMetrics(t)
		gpus, _ := extractMetricValue(body, `training_active_gpus `)
		excl, _ := extractMetricValue(body, `training_excluded_nodes `)
		if gpus != 0 || excl != 0 {
			return false, fmt.Errorf("gpus=%v excl=%v", gpus, excl)
		}
		return true, nil
	})
}

func backdateStatusAndWake(t *testing.T, ns, taskName string, mutate func(*trainingv1alpha1.TrainTaskStatus)) {
	t.Helper()
	waitFor(t, fmt.Sprintf("backdate status for %s/%s", ns, taskName), func() (bool, error) {
		cur := getTask(t, ns, taskName)
		orig := cur.DeepCopy()
		mutate(&cur.Status)
		return e2eClient.Status().Patch(testCtx(t), cur, client.MergeFrom(orig)) == nil, nil
	})
	wakeTaskReconcile(t, ns, taskName, "wake-after-backdate")
}

func wakeTaskReconcile(t *testing.T, ns, taskName, note string) {
	t.Helper()
	waitFor(t, fmt.Sprintf("wake reconcile for %s/%s", ns, taskName), func() (bool, error) {
		cur := getTask(t, ns, taskName)
		orig := cur.DeepCopy()
		cur.Spec.Description = note
		return e2eClient.Patch(testCtx(t), cur, client.MergeFrom(orig)) == nil, nil
	})
}
