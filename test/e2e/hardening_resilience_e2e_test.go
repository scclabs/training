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
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/render"
)

// TestE2EActiveRoundImmunityDuringExternalCRDOutage verifies:
// 1. /readyz?verbose exposes the live webhook readiness checker and webhook enforces TLS >= 1.2.
// 2. Deleting external InstanceType & ModelCache CRs mid-run does NOT disrupt an active round.
// 3. Completion counts WorkerSummary.Succeeded, sets WorkersReady=False, and cleans up Services.
func TestE2EActiveRoundImmunityDuringExternalCRDOutage(t *testing.T) {
	ns := newTestNamespace(t, "spi-immune")
	ttlZero := 0
	mgr := startManager(t, managerOpts{
		watchNamespaces:   []string{ns},
		enableWebhook:     true,
		webhookNamespace:  ns,
		enableWorkspace:   true,
		enableModelHub:    true,
		defaultTTLSeconds: &ttlZero,
	})

	// 1. Verify /readyz?verbose includes the webhook readiness check.
	resp, err := http.Get("http://" + mgr.probeAddr + "/readyz?verbose")
	if err != nil {
		t.Fatalf("GET /readyz?verbose: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(bodyBytes), "[+]webhook ok") {
		t.Fatalf("expected [+]webhook ok in /readyz?verbose (HTTP %d), got:\n%s", resp.StatusCode, string(bodyBytes))
	}

	// 2. Verify webhook enforces TLS 1.2+ (rejects TLS 1.1 handshake).
	tls11Conn, tls11Err := tls.DialWithDialer(
		&net.Dialer{Timeout: 2 * time.Second},
		"tcp",
		fmt.Sprintf("127.0.0.1:%d", mgr.webhookPort),
		&tls.Config{
			MinVersion:         tls.VersionTLS10,
			MaxVersion:         tls.VersionTLS11,
			InsecureSkipVerify: true, //nolint:gosec // intentional TLS version downgrade negative test
		},
	)
	if tls11Err == nil {
		_ = tls11Conn.Close()
		t.Fatal("webhook server accepted deprecated TLS 1.1 handshake; expected TLS 1.2+ enforcement")
	}

	// 3. Seed InstanceType + Ready ModelCache and start task.
	flavorName := fmt.Sprintf("e2e-it-immune-%d", e2eNSSeq.Add(1))
	itObj := makeInstanceType(flavorName, map[string]any{
		e2eKeyCPU:      "4",
		e2eKeyMemory:   e2eMem16Gi,
		e2eKeyGPU:      int64(1),
		e2eKeyGPUModel: e2eGPUModel,
	})
	if err := e2eClient.Create(testCtx(t), itObj); err != nil {
		t.Fatalf("create InstanceType: %v", err)
	}
	t.Cleanup(func() { _ = e2eClient.Delete(testCtx(t), itObj) })

	cacheObj := makeModelCache(ns, "llama-immune", "models-pvc")
	if err := e2eClient.Create(testCtx(t), cacheObj); err != nil {
		t.Fatalf("create ModelCache: %v", err)
	}
	origCache := cacheObj.DeepCopy()
	cacheObj.Object["status"] = map[string]any{e2eKeyPhase: "Ready"}
	if err := e2eClient.Status().Patch(testCtx(t), cacheObj, client.MergeFrom(origCache)); err != nil {
		t.Fatalf("mark ModelCache Ready: %v", err)
	}

	tk := &trainingv1alpha1.TrainTask{
		Name:      "immune-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           e2eTestImage,
			Command:         []string{e2eTestCmd},
			Workers:         new(int32(1)),
			InstanceTypeRef: flavorName,
			ModelMounts:     []trainingv1alpha1.ModelMountSpec{{ModelCache: "llama-immune"}},
			Ports:           []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
		},
	}
	if err := e2eClient.Create(testCtx(t), tk); err != nil {
		t.Fatalf("create TrainTask: %v", err)
	}

	r1 := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	js := waitJobSet(t, ns, r1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
		status: runningReadyPodStatus(time.Now().Add(-3 * time.Second)),
	})
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)

	// 4. Fault injection: delete BOTH external CRs while round is Running.
	if err := e2eClient.Delete(testCtx(t), itObj); err != nil {
		t.Fatalf("delete InstanceType mid-run: %v", err)
	}
	if err := e2eClient.Delete(testCtx(t), cacheObj); err != nil {
		t.Fatalf("delete ModelCache mid-run: %v", err)
	}

	// Patch an unrelated description to force reconcile while external CRs are absent.
	cur := getTask(t, ns, tk.Name)
	orig := cur.DeepCopy()
	cur.Spec.Description = "reconcile-during-spi-outage"
	if err := e2eClient.Patch(testCtx(t), cur, client.MergeFrom(orig)); err != nil {
		t.Fatalf("patch task description: %v", err)
	}
	waitFor(t, "task stays Running after external CR deletion", func() (bool, error) {
		live := getTask(t, ns, tk.Name)
		if live.Status.ObservedGeneration < cur.Generation {
			return false, fmt.Errorf("waiting for observedGeneration %d", cur.Generation)
		}
		if live.Status.Phase != trainingv1alpha1.PhaseRunning {
			return false, fmt.Errorf("unexpected phase=%s msg=%q", live.Status.Phase, live.Status.Message)
		}
		return true, nil
	})

	// 5. Mark pod Succeeded & complete JobSet -> Succeeded, WorkerSummary.Succeeded==1, WorkersReady=False, zero orphans.
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
		status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	})
	completeJobSet(t, ns, r1, true)
	done := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	if done.Status.WorkerSummary == nil || done.Status.WorkerSummary.Succeeded != 1 {
		t.Fatalf("WorkerSummary = %+v, want Succeeded=1", done.Status.WorkerSummary)
	}
	wr := meta.FindStatusCondition(done.Status.Conditions, controller.ConditionWorkersReady)
	if wr == nil || wr.Status != metav1.ConditionFalse {
		t.Fatalf("WorkersReady on Succeeded = %+v, want False", wr)
	}
	assertNoTaskJobSets(t, ns, tk.Name)
	assertNoTaskServices(t, ns, tk.Name)
}

// TestE2EFastFailureClassificationAndPrefixedSecretRedaction verifies:
//  1. Fast JobSet failure with Pod Reason=Evicted charges preemptionCount (not restartCount).
//  2. Fast JobSet failure with Pod Reason=NodeShutdown charges nodeFailureCount + excludes node.
//  3. Prefixed secrets (HF_TOKEN=, AWS_SECRET_ACCESS_KEY=, WANDB_API_KEY=) are redacted BEFORE
//     truncation in both TrainTask status.lastFailureSummary and NodeReport.spec.evidence, and
//     training_node_reports_total increments on live /metrics.
func TestE2EFastFailureClassificationAndPrefixedSecretRedaction(t *testing.T) {
	ns := newTestNamespace(t, "fault-classify")
	mgr := startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableNodeReporting: true,
	})

	// --- A. Pod Evicted -> PreemptionCount ---
	evictTask := &trainingv1alpha1.TrainTask{
		Name:      "evict-fast-fail",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(2))},
		},
	}
	if err := e2eClient.Create(testCtx(t), evictTask); err != nil {
		t.Fatalf("create evict task: %v", err)
	}
	er1 := render.Names(evictTask.Name, render.Round{RunID: 1, Round: 1})
	ejs1 := waitJobSet(t, ns, er1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: evictTask.Name, roundName: er1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: ejs1.UID,
		status: corev1.PodStatus{
			Phase:   corev1.PodFailed,
			Reason:  "Evicted",
			Message: "The node was low on resource: memory",
		},
	})
	completeJobSetWithCondition(t, ns, er1, string(jobsetv1alpha2.JobSetFailed), "FailedJobs", "pod evicted")
	waitFor(t, "evicted fast failure charges PreemptionCount only", func() (bool, error) {
		cur := getTask(t, ns, evictTask.Name)
		if cur.Status.PreemptionCount == 1 && cur.Status.RestartCount == 0 && cur.Status.Round >= 2 {
			return true, nil
		}
		return false, fmt.Errorf("round=%d preempt=%d restart=%d phase=%s",
			cur.Status.Round, cur.Status.PreemptionCount, cur.Status.RestartCount, cur.Status.Phase)
	})

	// --- B. Pod NodeShutdown -> NodeFailureCount + Node Exclusion ---
	shutdownNode := createTestNode(t, "shutdown")
	sdTask := &trainingv1alpha1.TrainTask{
		Name:      "nodeshutdown-fail",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(2))},
		},
	}
	if err := e2eClient.Create(testCtx(t), sdTask); err != nil {
		t.Fatalf("create nodeshutdown task: %v", err)
	}
	sr1 := render.Names(sdTask.Name, render.Round{RunID: 1, Round: 1})
	sjs1 := waitJobSet(t, ns, sr1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: sdTask.Name, roundName: sr1, runID: 1, round: 1,
		index: 0, nodeName: shutdownNode, jobSetUID: sjs1.UID,
		status: corev1.PodStatus{
			Phase:   corev1.PodFailed,
			Reason:  "NodeShutdown",
			Message: "Node is shutting down",
		},
	})
	completeJobSetWithCondition(t, ns, sr1, string(jobsetv1alpha2.JobSetFailed), "FailedJobs", "node shutdown")
	waitFor(t, "NodeShutdown charges NodeFailureCount and excludes node", func() (bool, error) {
		cur := getTask(t, ns, sdTask.Name)
		if cur.Status.NodeFailureCount == 1 && cur.Status.RestartCount == 0 &&
			slices.Contains(cur.Status.ExcludedNodes, shutdownNode) {
			return true, nil
		}
		return false, fmt.Errorf("nodeFail=%d restart=%d excluded=%v",
			cur.Status.NodeFailureCount, cur.Status.RestartCount, cur.Status.ExcludedNodes)
	})
	sr2 := render.Names(sdTask.Name, render.Round{RunID: 1, Round: 2})
	sjs2 := waitJobSet(t, ns, sr2)
	assertNodeExcludedInAffinity(t, sjs2, shutdownNode)

	// --- C. Prefixed Secret Redaction Before Truncation + NodeReport Metric ---
	secretNode := createTestNode(t, "xid-secret")
	secTask := &trainingv1alpha1.TrainTask{
		Name:      "prefixed-secret-xid",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(2))},
		},
	}
	cleanupNodeReportsForTask(t, secTask.Name)
	if err := e2eClient.Create(testCtx(t), secTask); err != nil {
		t.Fatalf("create secret-xid task: %v", err)
	}
	xr1 := render.Names(secTask.Name, render.Round{RunID: 1, Round: 1})
	xjs1 := waitJobSet(t, ns, xr1)

	const (
		hfSecret    = "hf_SuperSecretToken9876543210abcdef"
		awsSecret   = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
		wandbSecret = "wandb_v1_secret_token_abcdefghijklm"
	)
	longFailMsg := fmt.Sprintf(
		"NVRM: Xid (PCI:0000:1b:00): 79, GPU has fallen off the bus; "+
			"HF_TOKEN=%s AWS_SECRET_ACCESS_KEY=%s WANDB_API_KEY=%s %s",
		hfSecret, awsSecret, wandbSecret, strings.Repeat("diag-padding-", 40),
	)
	now := metav1.Now()
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: secTask.Name, roundName: xr1, runID: 1, round: 1,
		index: 0, nodeName: secretNode, jobSetUID: xjs1.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:   1,
						Reason:     "Error",
						Message:    longFailMsg,
						StartedAt:  now,
						FinishedAt: now,
					},
				},
			}},
		},
	})
	completeJobSet(t, ns, xr1, false)

	for _, leaked := range []string{hfSecret, awsSecret, wandbSecret} {
		assertRedactedNodeReport(t, secTask.Name, secretNode, leaked)
	}
	curSec := getTask(t, ns, secTask.Name)
	for _, leaked := range []string{hfSecret, awsSecret, wandbSecret} {
		if strings.Contains(curSec.Status.LastFailureSummary, leaked) {
			t.Fatalf("secret %q leaked into status.lastFailureSummary: %s", leaked, curSec.Status.LastFailureSummary)
		}
	}
	waitFor(t, "training_node_reports_total{source=training,result=created} >= 1", func() (bool, error) {
		body := mgr.scrapeMetrics(t)
		v, ok := extractMetricValue(body, `training_node_reports_total{result="created",source="training"}`)
		if !ok || v < 1 {
			return false, fmt.Errorf("metric ok=%v val=%v", ok, v)
		}
		return true, nil
	})
}

// TestE2EExcludedNodesDedupAndCLIMultiRoleLeader verifies:
// 1. kubectl-training report-worker without --role defaults to the leader role on multi-role tasks.
// 2. Two tasks excluding the same node report training_excluded_nodes == 1 (deduplicated).
// 3. Repeated kubectl-training stop is idempotent and teardown zeroes active metrics cleanly.
func TestE2EExcludedNodesDedupAndCLIMultiRoleLeader(t *testing.T) {
	ns := newTestNamespace(t, "dedup-cli")
	mgr := startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableNodeReporting: true,
	})
	sharedBadNode := createTestNode(t, "shared-bad")

	taskA := &trainingv1alpha1.TrainTask{
		Name:      "dedup-single",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{e2eTestCmd},
			Workers:        new(int32(1)),
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true)},
		},
	}
	taskB := &trainingv1alpha1.TrainTask{
		Name:      "dedup-multi",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: e2eRoleHead, Replicas: 1, Command: []string{e2eTestCmd}},
				{Name: e2eRoleWorker, Replicas: 1, Command: []string{e2eTestCmd}},
			},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true)},
		},
	}
	cleanupNodeReportsForTask(t, taskA.Name)
	cleanupNodeReportsForTask(t, taskB.Name)
	if err := e2eClient.Create(testCtx(t), taskA); err != nil {
		t.Fatalf("create taskA: %v", err)
	}
	if err := e2eClient.Create(testCtx(t), taskB); err != nil {
		t.Fatalf("create taskB: %v", err)
	}

	rA := render.Names(taskA.Name, render.Round{RunID: 1, Round: 1})
	jsA := waitJobSet(t, ns, rA)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: taskA.Name, roundName: rA, runID: 1, round: 1,
		index: 0, nodeName: sharedBadNode, jobSetUID: jsA.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, taskA.Name, trainingv1alpha1.PhaseRunning)

	rB := render.Names(taskB.Name, render.Round{RunID: 1, Round: 1})
	jsB := waitJobSet(t, ns, rB)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: taskB.Name, roundName: rB, runID: 1, round: 1,
		role: e2eRoleHead, index: 0, nodeName: sharedBadNode, jobSetUID: jsB.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: taskB.Name, roundName: rB, runID: 1, round: 1,
		role: e2eRoleWorker, index: 0, nodeName: e2eNode1, jobSetUID: jsB.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, taskB.Name, trainingv1alpha1.PhaseRunning)

	// Invoke CLI report-worker WITHOUT --role on multi-role taskB -> must default to leader ("head") on sharedBadNode.
	if out, err := runCLI(t, "report-worker", taskB.Name, "0", "-n", ns); err != nil {
		t.Fatalf("CLI report-worker on multi-role task without --role failed: %v\n%s", err, out)
	}
	if out, err := runCLI(t, "report-worker", taskA.Name, "0", "-n", ns); err != nil {
		t.Fatalf("CLI report-worker on single-role task failed: %v\n%s", err, out)
	}

	waitFor(t, "both tasks exclude sharedBadNode", func() (bool, error) {
		a := getTask(t, ns, taskA.Name)
		b := getTask(t, ns, taskB.Name)
		if !slices.Contains(a.Status.ExcludedNodes, sharedBadNode) ||
			!slices.Contains(b.Status.ExcludedNodes, sharedBadNode) {
			return false, fmt.Errorf("a=%v b=%v", a.Status.ExcludedNodes, b.Status.ExcludedNodes)
		}
		return true, nil
	})

	// Unique-node refcounted metric must report 1 (not 2!).
	waitFor(t, "training_excluded_nodes deduplicated to 1", func() (bool, error) {
		body := mgr.scrapeMetrics(t)
		excl, ok := extractMetricValue(body, `training_excluded_nodes `)
		if !ok || excl != 1 {
			return false, fmt.Errorf("training_excluded_nodes ok=%v val=%v, want 1", ok, excl)
		}
		userNR, nrOK := extractMetricValue(body, `training_node_reports_total{result="created",source="user"}`)
		if !nrOK || userNR < 1 {
			return false, fmt.Errorf("user node reports ok=%v val=%v", nrOK, userNR)
		}
		return true, nil
	})

	// Idempotent stop twice via CLI + delete clears all metrics and resources.
	for range 2 {
		if out, err := runCLI(t, "stop", taskA.Name, "-n", ns); err != nil {
			t.Fatalf("idempotent CLI stop taskA: %v\n%s", err, out)
		}
		if out, err := runCLI(t, "stop", taskB.Name, "-n", ns); err != nil {
			t.Fatalf("idempotent CLI stop taskB: %v\n%s", err, out)
		}
	}
	waitTaskPhase(t, ns, taskA.Name, trainingv1alpha1.PhaseStopped)
	waitTaskPhase(t, ns, taskB.Name, trainingv1alpha1.PhaseStopped)
	assertNoTaskJobSets(t, ns, taskA.Name)
	assertNoTaskJobSets(t, ns, taskB.Name)

	_ = e2eClient.Delete(testCtx(t), taskA)
	_ = e2eClient.Delete(testCtx(t), taskB)
	waitFor(t, "training_excluded_nodes drops to 0 after deletion", func() (bool, error) {
		body := mgr.scrapeMetrics(t)
		excl, _ := extractMetricValue(body, `training_excluded_nodes `)
		if excl != 0 {
			return false, fmt.Errorf("training_excluded_nodes=%v, want 0", excl)
		}
		return true, nil
	})
}

// TestE2EWebhookHardeningPayloads verifies real API-server + TLS ValidatingWebhook
// rejects Phase 2 hardened invalid payloads (control chars, /proc model mounts,
// bad secret modes, invalid enums) while accepting valid tasks cleanly.
func TestE2EWebhookHardeningPayloads(t *testing.T) {
	ns := newTestNamespace(t, "wh-harden")
	_ = startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	badMode := int32(0o1000)
	invalidCases := []struct {
		name string
		spec trainingv1alpha1.TrainTaskSpec
	}{
		{
			name: "image-newline-injection",
			spec: trainingv1alpha1.TrainTaskSpec{
				Image:   "busybox:1.36\nmalicious",
				Command: []string{e2eTestCmd},
				Workers: new(int32(1)),
			},
		},
		{
			name: "command-nul-byte",
			spec: trainingv1alpha1.TrainTaskSpec{
				Image:   e2eTestImage,
				Command: []string{"echo\x00bad"},
				Workers: new(int32(1)),
			},
		},
		{
			name: "modelmount-proc-forbidden",
			spec: trainingv1alpha1.TrainTaskSpec{
				Image:       e2eTestImage,
				Command:     []string{e2eTestCmd},
				Workers:     new(int32(1)),
				ModelMounts: []trainingv1alpha1.ModelMountSpec{{ModelCache: "m1", MountPath: "/proc/models"}},
			},
		},
		{
			name: "secret-mode-out-of-range",
			spec: trainingv1alpha1.TrainTaskSpec{
				Image:   e2eTestImage,
				Command: []string{e2eTestCmd},
				Workers: new(int32(1)),
				Volumes: []trainingv1alpha1.TrainTaskVolume{{
					Name:      "creds",
					MountPath: "/etc/creds",
					Secret: &corev1.SecretVolumeSource{
						SecretName: "s1",
						Items:      []corev1.KeyToPath{{Key: "tok", Path: "tok", Mode: &badMode}},
					},
				}},
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			tk := &trainingv1alpha1.TrainTask{
				Name:      tc.name,
				Namespace: ns,
				Spec:      tc.spec,
			}
			if err := e2eClient.Create(testCtx(t), tk); err == nil {
				_ = e2eClient.Delete(testCtx(t), tk)
				t.Fatalf("expected invalid payload %s to be rejected by CRD/Webhook", tc.name)
			}
		})
	}

	// Verify a valid baseline TrainTask still succeeds and can be fetched cleanly.
	good := &trainingv1alpha1.TrainTask{
		Name:      "valid-after-rejects",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			Workers: new(int32(1)),
		},
	}
	if err := e2eClient.Create(testCtx(t), good); err != nil {
		t.Fatalf("create valid TrainTask failed: %v", err)
	}
	var fetched trainingv1alpha1.TrainTask
	if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: good.Name}, &fetched); err != nil {
		t.Fatalf("get valid TrainTask: %v", err)
	}
}
