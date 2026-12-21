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

package controller

import (
	"context"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/event"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

const (
	testUnhealthyTaintKey = "scclabs.dev/gpu-unhealthy"
	testCondReadonlyFS    = "ReadonlyFilesystem"
	testCondGPUUnhealthy  = "GPUUnhealthy"
)

func TestParseNodeConditionAndTaintRules(t *testing.T) {
	conds, err := ParseNodeConditionRules([]string{"GPUXidError", "GPUHealthy=False", "RDMADegraded=true", " "})
	if err != nil {
		t.Fatalf("ParseNodeConditionRules: %v", err)
	}
	if len(conds) != 3 {
		t.Fatalf("cond rules = %+v, want 3", conds)
	}
	if conds[0].Type != "GPUXidError" || conds[0].UnhealthyStatus != corev1.ConditionTrue {
		t.Fatalf("conds[0] = %+v, want GPUXidError=True", conds[0])
	}
	if conds[1].Type != "GPUHealthy" || conds[1].UnhealthyStatus != corev1.ConditionFalse {
		t.Fatalf("conds[1] = %+v, want GPUHealthy=False", conds[1])
	}
	if conds[2].Type != "RDMADegraded" || conds[2].UnhealthyStatus != corev1.ConditionTrue {
		t.Fatalf("conds[2] = %+v, want RDMADegraded=True", conds[2])
	}

	taints, err := ParseNodeTaintRules([]string{testUnhealthyTaintKey, "scclabs.dev/node-state=suspected", ""})
	if err != nil {
		t.Fatalf("ParseNodeTaintRules: %v", err)
	}
	if len(taints) != 2 {
		t.Fatalf("taint rules = %+v, want 2", taints)
	}
	if taints[0].Key != testUnhealthyTaintKey || taints[0].HasValue {
		t.Fatalf("taints[0] = %+v", taints[0])
	}
	if taints[1].Key != "scclabs.dev/node-state" || !taints[1].HasValue || taints[1].Value != "suspected" {
		t.Fatalf("taints[1] = %+v", taints[1])
	}
}

// A container exiting non-zero on a node marked unhealthy by a custom Condition
// must be classified as NodeFailure (excluding the node and spending the
// node-failure budget), not ExitCode.
func TestContainerExitOnUnhealthyConditionNodeClassifiesAsNodeFailure(t *testing.T) {
	tk := task("xid-exit", 1, 0)
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-xid")
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: render.NodeContainerName,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 1,
					Message:  "CUDA error: uncorrectable ECC error encountered",
				},
			},
		}},
	}
	node := gpuNode("gn-xid", 8)
	node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
		Type:   corev1.NodeConditionType("GPUHealthy"),
		Status: corev1.ConditionFalse,
	})
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, pod, js, node)
	r.UnhealthyNodeConditions = mustRules(ParseNodeConditionRules([]string{"GPUHealthy=False"}))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
		t.Fatalf("reason = %q, want NodeFailure", got.Status.Reason)
	}
	if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("nodeFailureCount=%d restartCount=%d, want 1/0",
			got.Status.NodeFailureCount, got.Status.RestartCount)
	}
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-xid" {
		t.Fatalf("excludedNodes = %v, want [gn-xid]", got.Status.ExcludedNodes)
	}
	if !strings.Contains(got.Status.LastFailureSummary, "uncorrectable ECC") {
		t.Fatalf("lastFailureSummary = %q, want ECC message", got.Status.LastFailureSummary)
	}
}

// A node quarantined with a configured unhealthy taint triggers NodeFailure
// even when NodeReady is True and JobSet already settled as Failed.
func TestJobSetFailedOnTaintedNodeUpgradesToNodeFailure(t *testing.T) {
	tk := task("tainted-node", 1, 0)
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-quarantine")
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: render.NodeContainerName,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 137,
					Message:  "NCCL watchdog timeout",
				},
			},
		}},
	}
	node := gpuNode("gn-quarantine", 8)
	node.Spec.Taints = []corev1.Taint{{
		Key:    testUnhealthyTaintKey,
		Value:  testBoolTrue,
		Effect: corev1.TaintEffectNoSchedule,
	}}
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
		Status: jobsetv1alpha2.JobSetStatus{
			Conditions: []metav1.Condition{{
				Type:   string(jobsetv1alpha2.JobSetFailed),
				Status: metav1.ConditionTrue,
				Reason: "JobSetFailed",
			}},
		},
	}
	r, c := newReconciler(t, tk, pod, js, node)
	r.UnhealthyNodeTaints = mustRules(ParseNodeTaintRules([]string{testUnhealthyTaintKey}))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
		t.Fatalf("reason = %q, want NodeFailure", got.Status.Reason)
	}
	if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("nodeFailureCount=%d restartCount=%d, want 1/0",
			got.Status.NodeFailureCount, got.Status.RestartCount)
	}
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-quarantine" {
		t.Fatalf("excludedNodes = %v, want [gn-quarantine]", got.Status.ExcludedNodes)
	}
	if got.Status.LastFailureSummary != "NCCL watchdog timeout" {
		t.Fatalf("lastFailureSummary = %q, want NCCL watchdog timeout", got.Status.LastFailureSummary)
	}
}

// Exhausting maxNodeFailures transitions the task to Interrupted/NodeFailuresExhausted
// without touching restartCount, and continue resets nodeFailureCount and lastFailureSummary.
func TestNodeFailureBudgetExhaustionAndContinueReset(t *testing.T) {
	tk := task("node-budget", 1, 0)
	tk.Spec.FaultTolerance.MaxNodeFailures = new(int32(1))
	tk.Status.NodeFailureCount = 1
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-dead")
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, pod, js)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseInterrupted ||
		got.Status.Reason != trainingv1alpha1.ReasonNodeFailuresExhausted {
		t.Fatalf("phase=%q reason=%q, want Interrupted/NodeFailuresExhausted",
			got.Status.Phase, got.Status.Reason)
	}
	if got.Status.NodeFailureCount != 2 || got.Status.MaxNodeFailures != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("counts: nodeFailure=%d/%d restart=%d, want 2/1 and 0",
			got.Status.NodeFailureCount, got.Status.MaxNodeFailures, got.Status.RestartCount)
	}

	// Continue resets nodeFailureCount, excludedNodes and lastFailureSummary.
	got.Status.LastFailureSummary = "stale error"
	r.resetForContinue(got, "Continued", "continued via action")
	if got.Status.NodeFailureCount != 0 || got.Status.LastFailureSummary != "" || len(got.Status.ExcludedNodes) != 0 {
		t.Fatalf("resetForContinue left stale fields: nodeFailureCount=%d summary=%q excluded=%v",
			got.Status.NodeFailureCount, got.Status.LastFailureSummary, got.Status.ExcludedNodes)
	}
}

// Container exit on a healthy node records LastFailureSummary and truncates overly long output.
func TestFailureSummaryCapturedAndTruncatedOnHealthyNode(t *testing.T) {
	tk := task("summary-trunc", 1, 0)
	tk.Status.StartedRound = 2
	longMsg := strings.Repeat("line of traceback output\n", 150) + "RuntimeError: CUDA out of memory"
	pod := workerPod(tk.Name, 2, "gn-ok")
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: render.NodeContainerName,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 1,
					Message:  longMsg,
				},
			},
		}},
	}
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, pod, js, gpuNode("gn-ok", 8))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Reason != trainingv1alpha1.ReasonExitCode {
		t.Fatalf("reason = %q, want ExitCode", got.Status.Reason)
	}
	if !strings.HasPrefix(got.Status.LastFailureSummary, "...") {
		t.Fatalf("expected truncated summary starting with ..., got %q", got.Status.LastFailureSummary[:min(20, len(got.Status.LastFailureSummary))])
	}
	if !strings.HasSuffix(got.Status.LastFailureSummary, "RuntimeError: CUDA out of memory") {
		t.Fatalf("summary lost trailing error line: %q", got.Status.LastFailureSummary)
	}
	if len(got.Status.LastFailureSummary) > maxFailureSummaryLen+3 {
		t.Fatalf("summary length = %d, exceeds bound", len(got.Status.LastFailureSummary))
	}
}

func mustRules[T any](rules []T, err error) []T {
	if err != nil {
		panic(err)
	}
	return rules
}

// A typo in a rule must fail fast instead of silently inverting the check.
func TestParseNodeRulesRejectInvalidEntries(t *testing.T) {
	for _, bad := range [][]string{{"GPUHealthy=Flase"}, {"=False"}} {
		if _, err := ParseNodeConditionRules(bad); err == nil {
			t.Fatalf("ParseNodeConditionRules(%q) succeeded, want error", bad)
		}
	}
	if _, err := ParseNodeTaintRules([]string{"=x"}); err == nil {
		t.Fatal("ParseNodeTaintRules(\"=x\") succeeded, want error")
	}
}

// The root-cause rank fails first; peers torn down afterwards must not hide it.
func TestFailureSummaryPrefersEarliestFailure(t *testing.T) {
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	mk := func(msg string, code int32, at time.Time) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode: code, Message: msg, FinishedAt: metav1.NewTime(at),
				},
			}}},
		}}
	}
	pods := []*corev1.Pod{
		mk("NCCL watchdog timeout", 143, base.Add(30*time.Second)),
		mk("RuntimeError: CUDA error: an illegal memory access", 1, base),
		mk("terminated", 137, time.Time{}),
	}
	if got, _, _, _ := extractFirstFailure(pods, nil); got != "RuntimeError: CUDA error: an illegal memory access" {
		t.Fatalf("summary = %q, want the earliest failure", got)
	}
}

// Truncation must keep valid UTF-8 even without a newline to align on.
func TestTruncateSummaryKeepsUTF8(t *testing.T) {
	msg := strings.Repeat("显存不足", 600) // 3-byte runes, no newline
	got := naming.TruncateTailUTF8(msg, maxFailureSummaryLen)
	if !utf8.ValidString(got) {
		t.Fatal("truncated summary is not valid UTF-8")
	}
	if len(got) > maxFailureSummaryLen+3 || !strings.HasPrefix(got, "...") {
		t.Fatalf("len=%d prefix=%q", len(got), got[:6])
	}
}

// Grey-fault communication/hardware crash on a healthy node excludes the root-cause
// node, classifies under ReasonNodeFailure (NodeFailureCount, not RestartCount),
// and emits a standard SuspectedNodeFault K8s Event.
func TestGreyFaultClassifiesNodeFailureAndEmitsSuspectedEvent(t *testing.T) {
	tk := task("nccl-hang", 2, 0)
	tk.Status.StartedRound = 2
	pod0 := workerPod(tk.Name, 2, "gn-suspect")
	pod0.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: render.NodeContainerName,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   1,
					Message:    "DistBackendError: [Rank 0] Watchdog caught collective operation timeout: NCCL watchdog timeout",
					FinishedAt: metav1.NewTime(fixedNow),
				},
			},
		}},
	}
	pod1 := workerPod(tk.Name, 2, "gn-peer")
	pod1.Name = tk.Name + "-node-0-1"
	pod1.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: render.NodeContainerName,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   143,
					Message:    "SIGTERM",
					FinishedAt: metav1.NewTime(fixedNow.Add(10 * time.Second)),
				},
			},
		}},
	}
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	rec := events.NewFakeRecorder(16)
	r, c := newReconciler(t, tk, pod0, pod1, js, gpuNode("gn-suspect", 8), gpuNode("gn-peer", 8))
	r.Recorder = rec

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-suspect" {
		t.Fatalf("excludedNodes = %v, want [gn-suspect]", got.Status.ExcludedNodes)
	}
	if got.Status.Reason != trainingv1alpha1.ReasonNodeFailure || got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("reason=%q nf=%d restarts=%d, want NodeFailure/1/0",
			got.Status.Reason, got.Status.NodeFailureCount, got.Status.RestartCount)
	}
	evts := drainEvents(rec)
	if countEvents(evts, testSuspectedNodeFaultReason) != 1 {
		t.Fatalf("expected 1 SuspectedNodeFault event, got %v", evts)
	}
}

// Declarative spec.excludedNodes excludes the worker's node, emits SuspectedNodeFault(source=user),
// and reschedules under NodeFailureCount without burning RestartCount.
func TestDeclarativeExcludedNodesExcludesNodeAndEmitsUserEvent(t *testing.T) {
	const stragglerNode = "gn-straggler"
	tk := task("manual-evict", 2, 0)
	tk.Spec.ExcludedNodes = []string{stragglerNode}
	tk.Status.StartedRound = 2
	pod0 := workerPod(tk.Name, 2, "gn-good")
	pod1 := workerPod(tk.Name, 2, stragglerNode)
	pod1.Name = tk.Name + "-node-0-1"
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	rec := events.NewFakeRecorder(16)
	r, c := newReconciler(t, tk, js, pod0, pod1, gpuNode("gn-good", 8), gpuNode(stragglerNode, 8))
	r.Recorder = rec

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("nodeFailureCount=%d restartCount=%d, want 1/0", got.Status.NodeFailureCount, got.Status.RestartCount)
	}
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != stragglerNode {
		t.Fatalf("excludedNodes = %v, want [%s]", got.Status.ExcludedNodes, stragglerNode)
	}
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Round != 3 {
		t.Fatalf("phase=%q round=%d, want Recovering/3", got.Status.Phase, got.Status.Round)
	}
	evts := drainEvents(rec)
	if countEvents(evts, testSuspectedNodeFaultReason) != 1 {
		t.Fatalf("expected 1 SuspectedNodeFault event, got %v", evts)
	}
}

// Node watch predicate fires only on healthy->unhealthy transitions or deletes,
// and mapNodeToTasks enqueues active tasks running on that node.
func TestNodeHealthPredicateAndMapNodeToTasks(t *testing.T) {
	active := task("active-on-gn1", 1, 0)
	active.Status.Phase = trainingv1alpha1.PhaseRunning

	done := task("done-on-gn1", 1, 0)
	done.Status.Phase = trainingv1alpha1.PhaseSucceeded

	activePod := workerPod(active.Name, 2, "gn-1")
	donePod := workerPod(done.Name, 2, "gn-1")
	donePod.Status.Phase = corev1.PodSucceeded
	r, _ := newReconciler(t, active, done, activePod, donePod)
	r.UnhealthyNodeTaints = mustRules(ParseNodeTaintRules([]string{testUnhealthyTaintKey}))

	pred := r.nodeHealthTransitionPredicate()
	healthyA := gpuNode("gn-1", 8)
	healthyB := gpuNode("gn-1", 8)
	healthyB.ResourceVersion = "2"
	if pred.Update(event.UpdateEvent{ObjectOld: healthyA, ObjectNew: healthyB}) {
		t.Fatal("heartbeat update between two healthy Node states must not wake reconciler")
	}

	tainted := gpuNode("gn-1", 8)
	tainted.Spec.Taints = []corev1.Taint{{Key: testUnhealthyTaintKey, Effect: corev1.TaintEffectNoSchedule}}
	if !pred.Update(event.UpdateEvent{ObjectOld: healthyA, ObjectNew: tainted}) {
		t.Fatal("healthy -> tainted transition must wake reconciler")
	}
	if pred.Update(event.UpdateEvent{ObjectOld: tainted, ObjectNew: tainted}) {
		t.Fatal("already-unhealthy -> unhealthy update must not re-fire")
	}

	reqs := r.mapNodeToTasks(context.Background(), tainted)
	if len(reqs) != 1 || reqs[0].Name != active.Name {
		t.Fatalf("mapNodeToTasks = %+v, want only [%s]", reqs, active.Name)
	}
}

// A running pod scheduled onto an un-tainted Ready=True node with a pre-existing
// unhealthy condition (e.g. quarantine skipped by an external blast-radius budget)
// must not be proactively aborted, and routine heartbeats on that node must not wake the reconciler.
func TestRunningPodOnPreExistingUnhealthyConditionNodeNotAborted(t *testing.T) {
	t0 := fixedNow.Add(-30 * time.Minute)
	podCreatedAt := t0.Add(10 * time.Minute)

	tk := task("preexisting-cond-run", 1, 0)
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-rofs")
	pod.CreationTimestamp = metav1.NewTime(podCreatedAt)

	node := gpuNode("gn-rofs", 8)
	node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
		Type:               corev1.NodeConditionType(testCondReadonlyFS),
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(t0),
	})
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}

	r, c := newReconciler(t, tk, pod, js, node)
	r.UnhealthyNodeConditions = mustRules(ParseNodeConditionRules([]string{testCondReadonlyFS, testCondGPUUnhealthy}))

	// Routine heartbeat on the same pre-existing condition must not trigger reconcile churn.
	pred := r.nodeHealthTransitionPredicate()
	heartbeatNode := node.DeepCopy()
	heartbeatNode.ResourceVersion = "2"
	heartbeatNode.Status.Conditions[0].LastHeartbeatTime = metav1.NewTime(fixedNow)
	if pred.Update(event.UpdateEvent{ObjectOld: node, ObjectNew: heartbeatNode}) {
		t.Fatal("heartbeat update on node with unchanged pre-existing condition must not wake reconciler")
	}

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRunning {
		t.Fatalf("phase = %q (reason=%q), want Running", got.Status.Phase, got.Status.Reason)
	}
	if got.Status.RestartCount != 0 || got.Status.NodeFailureCount != 0 {
		t.Fatalf("restartCount=%d nodeFailureCount=%d, want 0/0",
			got.Status.RestartCount, got.Status.NodeFailureCount)
	}
	if len(got.Status.ExcludedNodes) != 0 {
		t.Fatalf("excludedNodes = %v, want empty", got.Status.ExcludedNodes)
	}
}

// When a pod running on a node with a pre-existing unhealthy condition actually exits non-zero
// (or its JobSet settles as Failed), it must still classify as NodeFailure and exclude the node.
func TestFailedPodOnPreExistingUnhealthyConditionNodeStillClassifiesAsNodeFailure(t *testing.T) {
	t0 := fixedNow.Add(-30 * time.Minute)
	podCreatedAt := t0.Add(10 * time.Minute)

	for _, settledJobSet := range []bool{false, true} {
		name := "detectWorkerFailure"
		if settledJobSet {
			name = "enrichTerminalFailure"
		}
		t.Run(name, func(t *testing.T) {
			tk := task("preexisting-cond-fail-"+strings.ToLower(name), 1, 0)
			tk.Status.StartedRound = 2
			pod := workerPod(tk.Name, 2, "gn-rofs-fail")
			pod.CreationTimestamp = metav1.NewTime(podCreatedAt)
			pod.Status = corev1.PodStatus{
				Phase: corev1.PodFailed,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: render.NodeContainerName,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode: 1,
							Message:  "IOError: read-only file system",
						},
					},
				}},
			}
			node := gpuNode("gn-rofs-fail", 8)
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               corev1.NodeConditionType(testCondReadonlyFS),
				Status:             corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(t0),
			})
			js := &jobsetv1alpha2.JobSet{
				Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
			}
			if settledJobSet {
				js.Status.Conditions = []metav1.Condition{{
					Type:   string(jobsetv1alpha2.JobSetFailed),
					Status: metav1.ConditionTrue,
					Reason: "JobSetFailed",
				}}
			}

			r, c := newReconciler(t, tk, pod, js, node)
			r.UnhealthyNodeConditions = mustRules(ParseNodeConditionRules([]string{testCondReadonlyFS}))

			reconcileOnce(t, r, tk.Name)

			got := getTask(t, c, tk.Name)
			if got.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
				t.Fatalf("reason = %q, want NodeFailure", got.Status.Reason)
			}
			if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
				t.Fatalf("nodeFailureCount=%d restartCount=%d, want 1/0",
					got.Status.NodeFailureCount, got.Status.RestartCount)
			}
			if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-rofs-fail" {
				t.Fatalf("excludedNodes = %v, want [gn-rofs-fail]", got.Status.ExcludedNodes)
			}
		})
	}
}

// Even when a node already carried a stale pre-existing unhealthy condition before pod creation,
// a new unhealthy condition transitioning during the run must wake the predicate and proactively
// abort and exclude the node; transitioning to a hard-unhealthy state must also wake the predicate.
func TestNewUnhealthyConditionDuringRunProactivelyAbortsEvenWithPreExistingCondition(t *testing.T) {
	t0 := fixedNow.Add(-30 * time.Minute)
	podCreatedAt := t0.Add(10 * time.Minute)
	newCondAt := t0.Add(15 * time.Minute)

	tk := task("new-cond-during-run", 1, 0)
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-rofs-gpu")
	pod.CreationTimestamp = metav1.NewTime(podCreatedAt)

	nodeBefore := gpuNode("gn-rofs-gpu", 8)
	nodeBefore.Status.Conditions = append(nodeBefore.Status.Conditions, corev1.NodeCondition{
		Type:               corev1.NodeConditionType(testCondReadonlyFS),
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(t0),
	})
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}

	r, c := newReconciler(t, tk, pod, js, nodeBefore)
	r.UnhealthyNodeConditions = mustRules(ParseNodeConditionRules([]string{testCondReadonlyFS, testCondGPUUnhealthy}))
	r.UnhealthyNodeTaints = mustRules(ParseNodeTaintRules([]string{testUnhealthyTaintKey}))
	r.upsertNodeHealth(nodeBefore)

	// Baseline: only the stale T0 condition exists -> pod stays Running.
	reconcileOnce(t, r, tk.Name)
	if got := getTask(t, c, tk.Name); got.Status.Phase != trainingv1alpha1.PhaseRunning {
		t.Fatalf("baseline phase = %q, want Running", got.Status.Phase)
	}

	// New condition GPUUnhealthy=True transitions at T+15m (after pod creation at T+10m).
	nodeAfter := nodeBefore.DeepCopy()
	nodeAfter.Status.Conditions = append(nodeAfter.Status.Conditions, corev1.NodeCondition{
		Type:               corev1.NodeConditionType(testCondGPUUnhealthy),
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(newCondAt),
	})
	pred := r.nodeHealthTransitionPredicate()
	if !pred.Update(event.UpdateEvent{ObjectOld: nodeBefore, ObjectNew: nodeAfter}) {
		t.Fatal("predicate must fire when a newer unhealthy condition transitions on an already condition-unhealthy node")
	}

	// Hard-unhealthy transition (taint or Ready=False) on an already condition-unhealthy node must also fire.
	nodeTainted := nodeBefore.DeepCopy()
	nodeTainted.Spec.Taints = []corev1.Taint{{Key: testUnhealthyTaintKey, Effect: corev1.TaintEffectNoSchedule}}
	if !pred.Update(event.UpdateEvent{ObjectOld: nodeBefore, ObjectNew: nodeTainted}) {
		t.Fatal("predicate must fire when a condition-unhealthy node acquires an unhealthy taint")
	}
	nodeNotReady := nodeBefore.DeepCopy()
	nodeNotReady.Status.Conditions[0].Status = corev1.ConditionFalse
	if !pred.Update(event.UpdateEvent{ObjectOld: nodeBefore, ObjectNew: nodeNotReady}) {
		t.Fatal("predicate must fire when a condition-unhealthy node becomes Ready=False")
	}

	if err := c.Status().Update(context.Background(), nodeAfter); err != nil {
		t.Fatalf("update node status: %v", err)
	}
	r.upsertNodeHealth(nodeAfter)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
		t.Fatalf("phase=%q reason=%q, want Recovering/NodeFailure", got.Status.Phase, got.Status.Reason)
	}
	if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("nodeFailureCount=%d restartCount=%d, want 1/0",
			got.Status.NodeFailureCount, got.Status.RestartCount)
	}
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-rofs-gpu" {
		t.Fatalf("excludedNodes = %v, want [gn-rofs-gpu]", got.Status.ExcludedNodes)
	}
}

// An active UnhealthyNodeTaint is hard-unhealthy and must still proactively abort a running
// pod even when the taint (and any condition) existed before the pod was created.
func TestRunningPodOnPreExistingTaintedNodeStillProactivelyAborted(t *testing.T) {
	t0 := fixedNow.Add(-30 * time.Minute)
	podCreatedAt := t0.Add(10 * time.Minute)
	taintAdded := metav1.NewTime(t0)

	tk := task("preexisting-taint-run", 1, 0)
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-tainted-old")
	pod.CreationTimestamp = metav1.NewTime(podCreatedAt)

	node := gpuNode("gn-tainted-old", 8)
	node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
		Type:               corev1.NodeConditionType(testCondReadonlyFS),
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(t0),
	})
	node.Spec.Taints = []corev1.Taint{{
		Key:       testUnhealthyTaintKey,
		Value:     testBoolTrue,
		Effect:    corev1.TaintEffectNoSchedule,
		TimeAdded: &taintAdded,
	}}
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}

	r, c := newReconciler(t, tk, pod, js, node)
	r.UnhealthyNodeConditions = mustRules(ParseNodeConditionRules([]string{testCondReadonlyFS}))
	r.UnhealthyNodeTaints = mustRules(ParseNodeTaintRules([]string{testUnhealthyTaintKey}))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
		t.Fatalf("phase=%q reason=%q, want Recovering/NodeFailure", got.Status.Phase, got.Status.Reason)
	}
	if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("nodeFailureCount=%d restartCount=%d, want 1/0",
			got.Status.NodeFailureCount, got.Status.RestartCount)
	}
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-tainted-old" {
		t.Fatalf("excludedNodes = %v, want [gn-tainted-old]", got.Status.ExcludedNodes)
	}
}

// When multiple pods share a condition-only unhealthy node, a newer pod created after the
// condition must not mask an older pod on the same node that was already running when the
// condition transitioned.
func TestProactiveCheckEvaluatesAllPodsOnSameConditionNode(t *testing.T) {
	t0 := fixedNow.Add(-30 * time.Minute)
	condAt := t0.Add(10 * time.Minute)

	tk := task("shared-cond-node", 2, 0)
	tk.Status.StartedRound = 2
	newerPod := workerPod(tk.Name, 2, "gn-shared")
	newerPod.Name = tk.Name + "-worker-0-0"
	newerPod.CreationTimestamp = metav1.NewTime(condAt.Add(5 * time.Minute))

	olderPod := workerPod(tk.Name, 2, "gn-shared")
	olderPod.Name = tk.Name + "-worker-0-1"
	olderPod.Annotations["batch.kubernetes.io/job-completion-index"] = "1"
	olderPod.CreationTimestamp = metav1.NewTime(t0)

	node := gpuNode("gn-shared", 8)
	node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
		Type:               corev1.NodeConditionType(testCondGPUUnhealthy),
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(condAt),
	})
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}

	r, c := newReconciler(t, tk, newerPod, olderPod, js, node)
	r.UnhealthyNodeConditions = mustRules(ParseNodeConditionRules([]string{testCondGPUUnhealthy}))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
		t.Fatalf("phase=%q reason=%q, want Recovering/NodeFailure", got.Status.Phase, got.Status.Reason)
	}
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-shared" {
		t.Fatalf("excludedNodes = %v, want [gn-shared]", got.Status.ExcludedNodes)
	}
}

// A node with a pre-existing unhealthy condition that later becomes Ready=Unknown must still
// wake the predicate, schedule the Unknown grace RequeueAfter, and proactively abort once grace expires.
func TestPreExistingConditionWithReadyUnknownStillEnforcesGrace(t *testing.T) {
	t0 := fixedNow.Add(-30 * time.Minute)
	podCreatedAt := t0.Add(10 * time.Minute)

	tk := task("preexisting-cond-unknown", 1, 0)
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-rofs-unk")
	pod.CreationTimestamp = metav1.NewTime(podCreatedAt)

	nodeReady := gpuNode("gn-rofs-unk", 8)
	nodeReady.Status.Conditions = append(nodeReady.Status.Conditions, corev1.NodeCondition{
		Type:               corev1.NodeConditionType(testCondReadonlyFS),
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(t0),
	})
	nodeUnknown := nodeReady.DeepCopy()
	nodeUnknown.Status.Conditions[0].Status = corev1.ConditionUnknown
	nodeUnknown.Status.Conditions[0].LastTransitionTime = metav1.NewTime(fixedNow.Add(-20 * time.Second))

	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}

	r, c := newReconciler(t, tk, pod, js, nodeUnknown)
	r.UnhealthyNodeConditions = mustRules(ParseNodeConditionRules([]string{testCondReadonlyFS}))

	pred := r.nodeHealthTransitionPredicate()
	if !pred.Update(event.UpdateEvent{ObjectOld: nodeReady, ObjectNew: nodeUnknown}) {
		t.Fatal("predicate must fire when a condition-unhealthy node transitions to Ready=Unknown")
	}

	// Within 1m grace: stays Running and schedules RequeueAfter.
	res := reconcileOnce(t, r, tk.Name)
	if got := getTask(t, c, tk.Name); got.Status.Phase != trainingv1alpha1.PhaseRunning {
		t.Fatalf("phase=%q during Unknown grace, want Running", got.Status.Phase)
	}
	if res.RequeueAfter <= 0 || res.RequeueAfter > nodeUnknownGrace {
		t.Fatalf("expected RequeueAfter within grace window, got %v", res.RequeueAfter)
	}

	// After grace expiry: Unknown becomes hard-unhealthy -> aborts and excludes node.
	r.Now = func() time.Time { return fixedNow.Add(50 * time.Second) }
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
		t.Fatalf("after grace expiry: phase=%q reason=%q, want Recovering/NodeFailure", got.Status.Phase, got.Status.Reason)
	}
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-rofs-unk" {
		t.Fatalf("excludedNodes = %v, want [gn-rofs-unk]", got.Status.ExcludedNodes)
	}
}
