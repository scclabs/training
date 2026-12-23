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
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scclabs/training/internal/runtimehelper"
)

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
				Name: "node",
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
