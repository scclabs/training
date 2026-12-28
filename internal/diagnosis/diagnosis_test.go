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

package diagnosis

import (
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scclabs/training/internal/runtimehelper"
)

const testNodeContainer = "node"

func TestGreyFaultPatternsAndRedaction(t *testing.T) {
	if !IsSuspectedHardwareOrCommFault("NVRM: Xid (PCI:0000:1b:00): 79, GPU has fallen off the bus", nil) {
		t.Fatal("expected Xid 79 to match grey fault")
	}
	if !IsSuspectedHardwareOrCommFault("NCCL WARN Call to connect returned Connection timed out (NCCL timeout)", nil) {
		t.Fatal("expected NCCL timeout to match grey fault")
	}
	if IsSuspectedHardwareOrCommFault("File nccl_utils.py line 42: maxid=100 ValueError", nil) {
		t.Fatal("expected ordinary Python trace not to false-match grey fault")
	}
	torchrunAbort := "  rank      : 13 (local_rank: 5)\n  exitcode  : -6 (pid: 176)  (SIGABRT)\n  error_file: <N/A>\n  traceback : Signal 6 (SIGABRT) received by PID 176"
	if !IsSuspectedHardwareOrCommFault(torchrunAbort, nil) {
		t.Fatal("expected torchrun SIGABRT exitcode -6 summary to match grey fault")
	}
	if IsSuspectedHardwareOrCommFault("  exitcode  : -6 (pid: 176)\n  traceback : Python abort", nil) {
		t.Fatal("expected exitcode -6 without SIGABRT not to match grey fault")
	}
	if IsSuspectedHardwareOrCommFault("  exitcode  : -11 (pid: 176)  (SIGSEGV)", nil) {
		t.Fatal("expected SIGSEGV exitcode -11 not to match grey fault")
	}

	extra, err := ParseNodeFaultPatterns([]string{`(?i)custom-xpu-fatal`})
	if err != nil {
		t.Fatalf("ParseNodeFaultPatterns: %v", err)
	}
	if !IsSuspectedHardwareOrCommFault("detected custom-xpu-fatal on link 3", extra) {
		t.Fatal("expected extra pattern to match")
	}
}

func TestEvaluatePreflightFailuresMinorityVsMajorityAntiPoisoning(t *testing.T) {
	now := time.Now()
	finished := metav1.NewTime(now.Add(-5 * time.Second))

	mkPod := func(name, node, idx, termMsg string, exitCode int32) *corev1.Pod {
		p := &corev1.Pod{
			Name: name,
			Labels: map[string]string{
				batchv1.JobCompletionIndexAnnotation: idx,
			},
			Spec: corev1.PodSpec{NodeName: node},
		}
		if exitCode != 0 {
			p.Status.Phase = corev1.PodFailed
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: testNodeContainer,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:   exitCode,
						Message:    termMsg,
						FinishedAt: finished,
					},
				},
			}}
		} else {
			p.Status.Phase = corev1.PodRunning
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		}
		return p
	}

	groupOf := func(_ *corev1.Pod) (string, int) { return "worker", 4 }

	// Minority 1/4 hardware failure isolates only the faulty node.
	failMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Check: "gpu", Class: runtimehelper.PreflightClassHardware, ExitCode: 10, Detail: "gpu 3 missing",
	})
	pods := []*corev1.Pod{
		mkPod("js-worker-0-0", "node-0", "0", failMsg, 10),
		mkPod("js-worker-0-1", "node-1", "1", "", 0),
		mkPod("js-worker-0-2", "node-2", "2", "", 0),
		mkPod("js-worker-0-3", "node-3", "3", "", 0),
	}
	res := EvaluatePreflightFailures(PreflightEvalInput{
		Pods:         pods,
		Now:          now,
		SettleWindow: 3 * time.Second,
		GroupOf:      groupOf,
		SuspectIndex: BuildSuspectIndex("js", pods, groupOf),
	})
	if !res.HasFailures || !res.ShouldIsolate || len(res.SuspectNodes) != 1 || res.SuspectNodes[0] != "node-0" {
		t.Fatalf("unexpected minority preflight eval: %+v", res)
	}

	// Majority 2/4 failure triggers anti-poisoning (ShouldIsolate=false).
	pods[1] = mkPod("js-worker-0-1", "node-1", "1", failMsg, 10)
	resMaj := EvaluatePreflightFailures(PreflightEvalInput{
		Pods:         pods,
		Now:          now,
		SettleWindow: 3 * time.Second,
		GroupOf:      groupOf,
		SuspectIndex: BuildSuspectIndex("js", pods, groupOf),
	})
	if !resMaj.HasFailures || resMaj.ShouldIsolate {
		t.Fatalf("expected majority 2/4 preflight failure not to isolate nodes: %+v", resMaj)
	}

	// Spoofed external node suspect not in this workload is discarded.
	spoofMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Check: "comm", Class: runtimehelper.PreflightClassComm, ExitCode: 12,
		Detail: "spoof attempt", Suspects: []string{"control-plane-1"},
	})
	spoofPods := []*corev1.Pod{
		mkPod("js-worker-0-0", "node-0", "0", spoofMsg, 12),
		mkPod("js-worker-0-1", "node-1", "1", "", 0),
	}
	resSpoof := EvaluatePreflightFailures(PreflightEvalInput{
		Pods:         spoofPods,
		Now:          now,
		SettleWindow: 0,
		GroupOf:      groupOf,
		SuspectIndex: BuildSuspectIndex("js", spoofPods, groupOf),
	})
	if resSpoof.ShouldIsolate || len(resSpoof.SuspectNodes) != 0 {
		t.Fatalf("expected spoofed suspect outside workload to be discarded: %+v", resSpoof)
	}
}

func TestEvaluatePreflightSubNodeBinPackAndLastTerminationState(t *testing.T) {
	now := time.Now()
	finished := metav1.NewTime(now.Add(-5 * time.Second))
	failMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Check: "gpu", Class: runtimehelper.PreflightClassHardware, ExitCode: 10, Detail: "broken image ABI",
	})

	// 16 pods bin-packed onto 2 nodes, all 16 fail -> must NOT isolate either node!
	groupOf := func(_ *corev1.Pod) (string, int) { return "worker", 16 }
	pods := make([]*corev1.Pod, 0, 16)
	for i := range 16 {
		node := "node-a"
		if i >= 8 {
			node = "node-b"
		}
		pods = append(pods, &corev1.Pod{
			Name: "js-worker-0-" + string(rune('a'+i)),
			Spec: corev1.PodSpec{NodeName: node},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning, // OnFailure CrashLoopBackOff reports via LastTerminationState
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  testNodeContainer,
					Ready: false,
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
					LastTerminationState: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode:   10,
							Message:    failMsg,
							FinishedAt: finished,
						},
					},
				}},
			},
		})
	}
	res := EvaluatePreflightFailures(PreflightEvalInput{
		Pods:         pods,
		Now:          now,
		SettleWindow: 3 * time.Second,
		GroupOf:      groupOf,
		SuspectIndex: BuildSuspectIndexWithSubdomain("js", "custom-sub", pods, groupOf),
	})
	if !res.HasFailures {
		t.Fatal("expected LastTerminationState preflight failures to be detected on OnFailure/CrashLoopBackOff pods")
	}
	if res.ShouldIsolate {
		t.Fatalf("expected 16/16 failures across 2/2 nodes NOT to isolate any node, got %+v", res)
	}

	// ExtractFirstFailure must prefer non-zero failing container over earlier exit-0 helper container.
	earlier := metav1.NewTime(now.Add(-10 * time.Second))
	later := metav1.NewTime(now.Add(-2 * time.Second))
	mixedPod := &corev1.Pod{
		Name: "mixed-pod",
		Spec: corev1.PodSpec{NodeName: "node-x"},
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "helper",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: earlier},
					},
				},
				{
					Name: testNodeContainer,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode:   134,
							Message:    "NVRM: Xid 79 fallen off bus",
							FinishedAt: later,
						},
					},
				},
			},
		},
	}
	ff := ExtractFirstFailure([]*corev1.Pod{mixedPod}, nil)
	if ff.ExitCode != 134 || ff.ContainerName != testNodeContainer {
		t.Fatalf("expected non-zero container failure (134/node) to beat earlier exit-0 helper, got %+v", ff)
	}
}

func TestDiagnosisDeepReviewRegressions(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	const grpName = "pf-worker"
	groupOf := func(*corev1.Pod) (string, int) { return grpName, 4 }

	// 1. WorkloadDone=true must STILL enforce SettleWindow (BackoffLimit=0 race).
	hwFail := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Class: runtimehelper.PreflightClassHardware, Check: "gpu-dev", ExitCode: 10, Detail: "missing GPU",
	})
	pods := []*corev1.Pod{
		{
			Name: "w-0", Spec: corev1.PodSpec{NodeName: "pf-node-0"},
			Status: corev1.PodStatus{
				Phase: corev1.PodFailed,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: testNodeContainer,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode: 10, Message: hwFail, FinishedAt: metav1.NewTime(now.Add(-time.Second)),
						},
					},
				}},
			},
		},
		{Name: "w-1", Spec: corev1.PodSpec{NodeName: "pf-node-1"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
		{Name: "w-2", Spec: corev1.PodSpec{NodeName: "pf-node-2"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
		{Name: "w-3", Spec: corev1.PodSpec{NodeName: "pf-node-3"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
	}
	res := EvaluatePreflightFailures(PreflightEvalInput{
		Pods:         pods,
		Now:          now,
		SettleWindow: 3 * time.Second,
		WorkloadDone: true,
		GroupOf:      groupOf,
	})
	if res.SettleWait <= 0 || res.ShouldIsolate {
		t.Fatalf("expected settle window active even when WorkloadDone=true, got %+v", res)
	}

	// 2. Storage preflight isolation requires a Ready peer (unready/still-failing peers must not isolate).
	stFail := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Class: runtimehelper.PreflightClassStorage, Check: "storage", ExitCode: 10, Detail: "mount RO",
	})
	stPods := []*corev1.Pod{
		{
			Name: "s-0", Spec: corev1.PodSpec{NodeName: "st-node-0"},
			Status: corev1.PodStatus{
				Phase: corev1.PodFailed,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: testNodeContainer,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode: 10, Message: stFail, FinishedAt: metav1.NewTime(now.Add(-10 * time.Second)),
						},
					},
				}},
			},
		},
		{
			Name: "s-1", Spec: corev1.PodSpec{NodeName: "st-node-1"},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
			},
		},
	}
	stRes := EvaluatePreflightFailures(PreflightEvalInput{
		Pods:         stPods,
		Now:          now,
		SettleWindow: 3 * time.Second,
		GroupOf:      func(*corev1.Pod) (string, int) { return grpName, 2 },
	})
	if stRes.ShouldIsolate {
		t.Fatalf("storage failure without Ready peer must not isolate node, got %+v", stRes)
	}
}

func TestBuildSuspectedNodeFaultEventMessageLength(t *testing.T) {
	evidence := strings.Repeat("rank 13 exitcode -6 SIGABRT\n", 60)
	_, _, msg := BuildSuspectedNodeFaultEvent("g0008", "task=training-e2e/t3-d7-freeze", "training", "SuspectedHardwareOrCommFault", "run=1 round=1", evidence)
	if len(msg) > MaxFailureSummaryLen {
		t.Fatalf("event message length = %d, want <= %d", len(msg), MaxFailureSummaryLen)
	}
	if !strings.Contains(msg, "node=g0008") || !strings.Contains(msg, "source=training") || !strings.Contains(msg, "SIGABRT") {
		t.Fatalf("event message lost required context: %q", msg)
	}
}
