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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/event"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/adapters/nodehealth"
	"github.com/scclabs/training/internal/render"
)

const testUnhealthyTaintKey = "scclabs.dev/gpu-unhealthy"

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
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, pod, tj, node)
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
// even when NodeReady is True and TrainJob already settled as Failed.
func TestTrainJobFailedOnTaintedNodeUpgradesToNodeFailure(t *testing.T) {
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
		Value:  "true",
		Effect: corev1.TaintEffectNoSchedule,
	}}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
		Status: trainerv1alpha1.TrainJobStatus{
			Conditions: []metav1.Condition{{
				Type:   trainerv1alpha1.TrainJobFailed,
				Status: metav1.ConditionTrue,
				Reason: "JobSetFailed",
			}},
		},
	}
	r, c := newReconciler(t, tk, pod, tj, node)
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
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, pod, tj)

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
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, pod, tj, gpuNode("gn-ok", 8))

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
	mk := func(msg string, code int32, at time.Time) corev1.Pod {
		return corev1.Pod{Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode: code, Message: msg, FinishedAt: metav1.NewTime(at),
				},
			}}},
		}}
	}
	pods := []corev1.Pod{
		mk("NCCL watchdog timeout", 143, base.Add(30*time.Second)),
		mk("RuntimeError: CUDA error: an illegal memory access", 1, base),
		mk("terminated", 137, time.Time{}),
	}
	if got, _ := extractFirstFailure(pods); got != "RuntimeError: CUDA error: an illegal memory access" {
		t.Fatalf("summary = %q, want the earliest failure", got)
	}
}

// Truncation must keep valid UTF-8 even without a newline to align on.
func TestTruncateSummaryKeepsUTF8(t *testing.T) {
	msg := strings.Repeat("显存不足", 600) // 3-byte runes, no newline
	got := truncateSummary(msg)
	if !utf8.ValidString(got) {
		t.Fatal("truncated summary is not valid UTF-8")
	}
	if len(got) > maxFailureSummaryLen+3 || !strings.HasPrefix(got, "...") {
		t.Fatalf("len=%d prefix=%q", len(got), got[:6])
	}
}

// Grey-fault communication/hardware crash on a healthy node excludes the root-cause
// node and files a Suspected NodeReport for asynchronous diagnosis.
func TestGreyFaultFilesSuspectedNodeReportAndExcludesNode(t *testing.T) {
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
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, pod0, pod1, tj, gpuNode("gn-suspect", 8), gpuNode("gn-peer", 8))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-suspect" {
		t.Fatalf("excludedNodes = %v, want [gn-suspect]", got.Status.ExcludedNodes)
	}
	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(reports.Items) != 1 {
		t.Fatalf("nodereports count = %d, want 1", len(reports.Items))
	}
	spec, _, _ := unstructured.NestedMap(reports.Items[0].Object, "spec")
	if spec["nodeName"] != "gn-suspect" || spec["severity"] != "Suspected" || spec["source"] != "training" {
		t.Fatalf("unexpected NodeReport spec: %+v", spec)
	}
}

// Declarative spec.excludedNodes excludes the worker's node, creates NodeReport(source=user),
// and reschedules under NodeFailureCount without burning RestartCount.
func TestDeclarativeExcludedNodesExcludesNodeAndFilesUserReport(t *testing.T) {
	const stragglerNode = "gn-straggler"
	tk := task("manual-evict", 2, 0)
	tk.Spec.ExcludedNodes = []string{stragglerNode}
	tk.Status.StartedRound = 2
	tk.Status.Workers = []trainingv1alpha1.WorkerPod{
		{Name: tk.Name + "-node-0-0", WorkerIndex: 0, Node: "gn-good"},
		{Name: tk.Name + "-node-0-1", WorkerIndex: 1, Node: stragglerNode},
	}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	r, c := newReconciler(t, tk, tj, gpuNode("gn-good", 8), gpuNode(stragglerNode, 8))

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

	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(reports.Items) != 1 {
		t.Fatalf("nodereports count = %d, want 1", len(reports.Items))
	}
	spec, _, _ := unstructured.NestedMap(reports.Items[0].Object, "spec")
	if spec["nodeName"] != stragglerNode || spec["source"] != "user" {
		t.Fatalf("unexpected user NodeReport spec: %+v", spec)
	}
}

// Node watch predicate fires only on healthy->unhealthy transitions or deletes,
// and mapNodeToTasks enqueues active tasks running on that node.
func TestNodeHealthPredicateAndMapNodeToTasks(t *testing.T) {
	active := task("active-on-gn1", 1, 0)
	active.Status.Phase = trainingv1alpha1.PhaseRunning
	active.Status.Workers = []trainingv1alpha1.WorkerPod{{Name: "p0", Node: "gn-1"}}

	done := task("done-on-gn1", 1, 0)
	done.Status.Phase = trainingv1alpha1.PhaseSucceeded
	done.Status.Workers = []trainingv1alpha1.WorkerPod{{Name: "p1", Node: "gn-1"}}

	pod := workerPod(active.Name, 2, "gn-1")
	r, _ := newReconciler(t, active, done, pod)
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
