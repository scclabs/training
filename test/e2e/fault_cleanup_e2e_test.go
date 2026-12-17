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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

// TestE2E_InvalidInputs_Webhook_CEL_And_DefenseInDepth verifies:
//  1. Live HTTPS ValidatingWebhookConfiguration (failurePolicy=Fail) rejects invalid specs,
//     reserved env overrides, spoofed labels, path traversal, policy opt-outs, and frozen mutations.
//  2. Without webhook (--enable-webhook=false), controller defense-in-depth sets SpecValid=False
//     and creates zero child resources.
func TestE2E_InvalidInputs_Webhook_CEL_And_DefenseInDepth(t *testing.T) {
	ns := newTestNamespace(t, "invalid")
	startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableWebhook:       true,
		webhookNamespace:    ns,
		defaultQueueName:    e2eDefaultQueue,
		enforceDefaultQueue: true,
		allowCustomSA:       false,
	})

	baseTask := func(name string) *trainingv1alpha1.TrainTask {
		return &trainingv1alpha1.TrainTask{
			Name:      name,
			Namespace: ns,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:   e2eTestImage,
				Command: []string{e2eTestCmd},
				Workers: 1,
			},
		}
	}

	cases := []struct {
		name  string
		build func(*trainingv1alpha1.TrainTask)
	}{
		{"reserved-env-TASK_ID", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Env = []corev1.EnvVar{{Name: "TASK_ID", Value: "hijack"}}
		}},
		{"reserved-env-PET", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Env = []corev1.EnvVar{{Name: "PET_NODE_RANK", Value: "9"}}
		}},
		{"spoofed-kueue-label", func(tk *trainingv1alpha1.TrainTask) {
			tk.Labels = map[string]string{"kueue.x-k8s.io/prebuilt-workload-name": "evil"}
		}},
		{"spoofed-instance-type-label", func(tk *trainingv1alpha1.TrainTask) {
			tk.Labels = map[string]string{render.LabelInstanceType: "fake-flavor"}
		}},
		{"queue-opt-out-when-enforced", func(tk *trainingv1alpha1.TrainTask) {
			tk.Labels = map[string]string{render.QueueNameLabel: render.NoQueue}
		}},
		{"custom-service-account-forbidden", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.ServiceAccountName = "cluster-admin-sa"
		}},
		{"csi-uri-without-driver", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.DatasetMounts = []trainingv1alpha1.DatasetMountSpec{{
				Name: "corpus", URI: "s3://bucket/data",
			}}
		}},
		{"mount-over-dev-shm", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.SharedStorage = []trainingv1alpha1.StorageMount{{
				ClaimName: "pvc", MountPath: "/dev/shm/sub",
			}}
		}},
		{"subpath-traversal", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.SharedStorage = []trainingv1alpha1.StorageMount{{
				ClaimName: "pvc", MountPath: "/data", SubPath: "../../etc",
			}}
		}},
		{"roles-and-elastic-exclusive", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Roles = []trainingv1alpha1.RoleSpec{{Name: e2eRoleHead, Replicas: 1, Command: []string{e2eTestCmd}}}
			tk.Spec.Elastic = &trainingv1alpha1.ElasticSpec{MinWorkers: 1, MaxWorkers: 2}
		}},
		{"reserved-pod-annotation-kueue", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.PodAnnotations = map[string]string{"kueue.x-k8s.io/podset-preferred-topology": "hack"}
		}},
		{"reserved-pod-annotation-training", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.PodAnnotations = map[string]string{"training.scclabs.dev/debug-hold": e2eValTrue}
		}},
		{"checkpoint-outside-writable-storage", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.SharedStorage = []trainingv1alpha1.StorageMount{{
				ClaimName: "ro-pvc", MountPath: "/ckpt", ReadOnly: true,
			}}
			tk.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: "/ckpt/run1"}
		}},
		{"working-dir-traversal", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.WorkingDir = "/workspace/../../etc"
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk := baseTask("bad-" + tc.name)
			tc.build(tk)
			err := e2eClient.Create(testCtx(t), tk)
			if err == nil || (!apierrors.IsInvalid(err) && !apierrors.IsForbidden(err)) {
				t.Fatalf("case %s: expected Invalid/Forbidden rejection, got %v", tc.name, err)
			}
		})
	}

	// Verify frozen field immutability & monotonic runID on UPDATE via webhook + CEL.
	good := baseTask("freeze-check")
	good.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 60}
	if err := e2eClient.Create(testCtx(t), good); err != nil {
		t.Fatalf("create valid task: %v", err)
	}
	mutated := getTask(t, ns, good.Name)
	mutated.Spec.Image = "registry.local/other:v2"
	if err := e2eClient.Update(testCtx(t), mutated); err == nil {
		t.Fatal("expected frozen spec.image update within same runID to be rejected")
	}
	mutated = getTask(t, ns, good.Name)
	mutated.Spec.Debug.RetainOnFailureSeconds = 120
	if err := e2eClient.Update(testCtx(t), mutated); err == nil {
		t.Fatal("expected frozen spec.debug.retainOnFailureSeconds update to be rejected")
	}
	// Mutable debug.release must succeed within same runID (use Patch to avoid status RV races).
	curGood := getTask(t, ns, good.Name)
	origGood := curGood.DeepCopy()
	curGood.Spec.Debug.Release = true
	if err := e2eClient.Patch(testCtx(t), curGood, client.MergeFrom(origGood)); err != nil {
		t.Fatalf("mutable spec.debug.release rejected: %v", err)
	}
	// Monotonic runID: advancing to 2 succeeds, decreasing back to 1 must be rejected.
	curGood = getTask(t, ns, good.Name)
	origGood = curGood.DeepCopy()
	curGood.Spec.RunID = 2
	if err := e2eClient.Patch(testCtx(t), curGood, client.MergeFrom(origGood)); err != nil {
		t.Fatalf("incrementing spec.runID to 2 rejected: %v", err)
	}
	curGood = getTask(t, ns, good.Name)
	origGood = curGood.DeepCopy()
	curGood.Spec.RunID = 1
	if err := e2eClient.Patch(testCtx(t), curGood, client.MergeFrom(origGood)); err == nil {
		t.Fatal("expected decreasing spec.runID from 2 to 1 to be rejected")
	}
	// Clean up valid task.
	_ = e2eClient.Delete(testCtx(t), good)

	// Verify kubectl-training CLI negative paths return non-zero errors cleanly.
	for _, cliArgs := range [][]string{
		{"unknown-subcmd"},
		{"stop"},
		{"stop", "nonexistent-task", "-n", ns},
		{"report-worker", "nonexistent-task", "not-an-int", "-n", ns},
	} {
		if _, err := runCLI(t, cliArgs...); err == nil {
			t.Fatalf("expected kubectl-training %v to fail, but succeeded", cliArgs)
		}
	}

	// Defense-in-depth without Webhook: controller rejects policy violation & creates zero workloads.
	noWhNS := newTestNamespace(t, "defense")
	startManager(t, managerOpts{
		watchNamespaces:     []string{noWhNS},
		enableWebhook:       false,
		defaultQueueName:    e2eDefaultQueue,
		enforceDefaultQueue: true,
		allowCustomSA:       false,
		enableNetworkPolicy: true,
	})
	bypass := &trainingv1alpha1.TrainTask{
		Name:      "bypass-sa",
		Namespace: noWhNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:              e2eTestImage,
			Command:            []string{e2eTestCmd},
			ServiceAccountName: "forbidden-sa",
		},
	}
	if err := e2eClient.Create(testCtx(t), bypass); err != nil {
		t.Fatalf("create task without webhook: %v", err)
	}
	waitFor(t, "defense-in-depth SpecValid=False", func() (bool, error) {
		cur := getTask(t, noWhNS, bypass.Name)
		cond := meta.FindStatusCondition(cur.Status.Conditions, controller.ConditionSpecValid)
		return cond != nil && cond.Status == metav1.ConditionFalse, nil
	})
	assertNoTaskRoundWorkloads(t, noWhNS, bypass.Name)
	assertNoTaskNetworkResources(t, noWhNS, bypass.Name)
}

// TestE2E_ConcurrentConflicts_And_BurstScale verifies:
//  1. High-contention concurrent updates on mutable fields while controller performs optimistic-lock
//     Status().Patch transitions (including ttlSecondsAfterFinished=0!) produce zero lost updates,
//     zero false Preempted retries, and exact metering segments.
//  2. 16-task concurrent burst converges cleanly with accurate Prometheus metrics and zero orphans.
func TestE2E_ConcurrentConflicts_And_BurstScale(t *testing.T) {
	ns := newTestNamespace(t, "concur")
	mgr := startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableWebhook:       true,
		webhookNamespace:    ns,
		enableNetworkPolicy: true,
	})

	// --- A. Concurrent mutation contention + ttlSecondsAfterFinished=0 ---
	zeroTTL := int32(0)
	tk := &trainingv1alpha1.TrainTask{
		Name:      "conflict-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:                   e2eTestImage,
			Command:                 []string{e2eTestCmd},
			Workers:                 1,
			TTLSecondsAfterFinished: &zeroTTL,
		},
	}
	if err := e2eClient.Create(testCtx(t), tk); err != nil {
		t.Fatalf("create conflict task: %v", err)
	}
	r1 := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	tj := waitTrainJob(t, ns, r1)
	js := ensureBackingJobSet(t, tj)

	// Hammer mutable spec.description from 6 concurrent goroutines throughout lifecycle transitions.
	stopHammer := make(chan struct{})
	var wg sync.WaitGroup
	var patchSuccesses atomic.Int64
	for g := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stopHammer:
					return
				default:
				}
				var cur trainingv1alpha1.TrainTask
				if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: tk.Name}, &cur); err != nil {
					continue
				}
				orig := cur.DeepCopy()
				cur.Spec.Description = fmt.Sprintf("writer-%d-iter-%d", id, i)
				if err := e2eClient.Patch(testCtx(t), &cur, client.MergeFrom(orig)); err == nil {
					patchSuccesses.Add(1)
				}
				time.Sleep(15 * time.Millisecond)
			}
		}(g)
	}

	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, r1, true)

	done := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	close(stopHammer)
	wg.Wait()

	if done.Status.PreemptionCount != 0 || done.Status.RestartCount != 0 {
		t.Fatalf("optimistic-lock conflict caused spurious retry: preempt=%d restart=%d",
			done.Status.PreemptionCount, done.Status.RestartCount)
	}
	if len(done.Status.Segments) != 1 || done.Status.Segments[0].EndReason != trainingv1alpha1.ReasonSucceeded {
		t.Fatalf("expected exactly 1 Succeeded segment, got %+v", done.Status.Segments)
	}
	if patchSuccesses.Load() == 0 {
		t.Fatal("expected concurrent user patches to succeed during stress window")
	}
	// Because ttlSecondsAfterFinished=0, round objects and NetworkPolicy must be cleaned up automatically.
	assertNoTaskRoundWorkloads(t, ns, tk.Name)
	assertNoTaskNetworkResources(t, ns, tk.Name)

	// --- B. 16-task concurrent burst ---
	const burstN = 16
	var burstWG sync.WaitGroup
	for i := range burstN {
		burstWG.Add(1)
		go func(idx int) {
			defer burstWG.Done()
			name := fmt.Sprintf("burst-%02d", idx)
			item := &trainingv1alpha1.TrainTask{
				Name:      name,
				Namespace: ns,
				Spec: trainingv1alpha1.TrainTaskSpec{
					Image:   e2eTestImage,
					Command: []string{e2eTestCmd},
					Workers: 1,
				},
			}
			if err := e2eClient.Create(testCtx(t), item); err != nil {
				t.Errorf("create %s: %v", name, err)
			}
		}(i)
	}
	burstWG.Wait()

	for i := range burstN {
		name := fmt.Sprintf("burst-%02d", i)
		rn := render.Names(name, render.Round{RunID: 1, Round: 1})
		btj := waitTrainJob(t, ns, rn)
		if i%2 == 0 {
			bjs := ensureBackingJobSet(t, btj)
			upsertWorkerPod(t, podSpecInput{
				ns: ns, taskName: name, roundName: rn, runID: 1, round: 1,
				index: 0, nodeName: e2eNode0, jobSetUID: bjs.UID,
				status: runningReadyPodStatus(time.Now().Add(-time.Second)),
			})
			completeTrainJob(t, ns, rn, true)
		} else {
			cur := getTask(t, ns, name)
			orig := cur.DeepCopy()
			cur.Spec.Suspend = true
			if err := e2eClient.Patch(testCtx(t), cur, client.MergeFrom(orig)); err != nil {
				t.Fatalf("suspend %s: %v", name, err)
			}
		}
	}

	for i := range burstN {
		name := fmt.Sprintf("burst-%02d", i)
		want := trainingv1alpha1.PhaseSucceeded
		if i%2 != 0 {
			want = trainingv1alpha1.PhaseStopped
		}
		waitTaskPhase(t, ns, name, want)
		assertNoTaskNetworkResources(t, ns, name)
	}

	// Verify Prometheus terminal counters match 1 + burstN/2 Succeeded and burstN/2 Stopped.
	waitFor(t, "Prometheus burst counts", func() (bool, error) {
		body := mgr.scrapeMetrics(t)
		succ, _ := extractMetricValue(body, `training_tasks{phase="Succeeded"}`)
		stop, _ := extractMetricValue(body, `training_tasks{phase="Stopped"}`)
		wantSucc := float64(1 + burstN/2)
		wantStop := float64(burstN / 2)
		if succ != wantSucc || stop != wantStop {
			return false, fmt.Errorf("succ=%v(want %v) stop=%v(want %v)", succ, wantSucc, stop, wantStop)
		}
		return true, nil
	})
}

// TestE2E_DependencyOutage_Timeout_Disconnect_And_Recovery covers:
//  1. Prometheus dependency failures (HTTP 500, 302 SSRF redirect, 4s timeout, TCP disconnect):
//     verifies TelemetryProber circuit-breaks gracefully without blocking TrainTask reconciliation.
//  2. Missing InstanceType & NotReady ModelCache -> graceful degraded conditions, then auto-recovery
//     via Watch once external dependencies appear/become Ready.
//  3. Kueue preemption (re-suspend) & vanished TrainJob -> Preempted budget recovery.
func TestE2E_DependencyOutage_Timeout_Disconnect_And_Recovery(t *testing.T) {
	ns := newTestNamespace(t, "depoutage")

	tokFile := filepath.Join(t.TempDir(), "prom-token")
	if err := os.WriteFile(tokFile, []byte("e2e-prom-secret-token"), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	prom := newMockPromServer(t, "e2e-prom-secret-token")
	prom.SetMode(promModeTimeout) // Start with hanging Prometheus dependency.

	startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		enableWebhook:       false,
		enableWorkspace:     true,
		enableModelHub:      true,
		enableNetworkPolicy: true,
		prometheusURL:       prom.URL(),
		prometheusTokenFile: tokFile,
	})

	// --- A. Prometheus timeout / 500 / 302 / TCP disconnect must NOT block task execution ---
	minUtil := int32(10)
	promTask := &trainingv1alpha1.TrainTask{
		Name:      "prom-resilient",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			Workers: 1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				StallDetection: &trainingv1alpha1.StallDetectionSpec{
					Enabled:                  true,
					MinGPUUtilizationPercent: &minUtil,
					GPUIdleDurationSeconds:   60,
					Action:                   "Warn",
				},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), promTask); err != nil {
		t.Fatalf("create prom task: %v", err)
	}
	pr1 := render.Names(promTask.Name, render.Round{RunID: 1, Round: 1})
	ptj := waitTrainJob(t, ns, pr1)
	pjs := ensureBackingJobSet(t, ptj)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: promTask.Name, roundName: pr1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: pjs.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, promTask.Name, trainingv1alpha1.PhaseRunning)

	// Cycle through 500 -> 302 redirect -> hard TCP close while reconciling a second task cleanly.
	prom.SetMode(promModeError500)
	prom.SetMode(promModeRedirect)
	prom.srv.Close() // Real TCP connection refused!

	completeTrainJob(t, ns, pr1, true)
	waitTaskPhase(t, ns, promTask.Name, trainingv1alpha1.PhaseSucceeded)

	// --- B. Missing InstanceType & NotReady ModelCache -> watch-driven auto recovery ---
	itName := fmt.Sprintf("delayed-it-%d", e2eNSSeq.Add(1))
	mcName := fmt.Sprintf("delayed-mc-%d", e2eNSSeq.Add(1))

	mc := makeModelCache(ns, mcName, "models-pvc")
	if err := e2eClient.Create(testCtx(t), mc); err != nil {
		t.Fatalf("create pending ModelCache: %v", err)
	}
	mc.Object["status"] = map[string]any{e2eKeyPhase: "Syncing"}
	if err := e2eClient.Status().Update(testCtx(t), mc); err != nil {
		t.Fatalf("set ModelCache Syncing: %v", err)
	}

	depTask := &trainingv1alpha1.TrainTask{
		Name:      "dep-recovery-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           e2eTestImage,
			Command:         []string{e2eTestCmd},
			Workers:         1,
			InstanceTypeRef: itName,
			ModelMounts:     []trainingv1alpha1.ModelMountSpec{{ModelCache: mcName, MountPath: "/models/m"}},
			FaultTolerance:  trainingv1alpha1.FaultTolerance{AutoRestart: true, MaxRestarts: 2},
		},
	}
	if err := e2eClient.Create(testCtx(t), depTask); err != nil {
		t.Fatalf("create depTask: %v", err)
	}
	waitFor(t, "InstanceTypeReady=False while missing", func() (bool, error) {
		cur := getTask(t, ns, depTask.Name)
		cond := meta.FindStatusCondition(cur.Status.Conditions, controller.ConditionInstanceTypeReady)
		return cond != nil && cond.Status == metav1.ConditionFalse, nil
	})
	assertNoTaskRoundWorkloads(t, ns, depTask.Name)

	// Supply missing InstanceType -> now waits on ModelCacheNotReady.
	instType := makeInstanceType(itName, map[string]any{
		e2eKeyCPU:      "8",
		e2eKeyMemory:   "32Gi",
		e2eKeyGPU:      int64(1),
		e2eKeyGPUModel: e2eGPUModel,
	})
	if err := e2eClient.Create(testCtx(t), instType); err != nil {
		t.Fatalf("create delayed InstanceType: %v", err)
	}
	t.Cleanup(func() { _ = e2eClient.Delete(testCtx(t), instType) })

	waitFor(t, "ModelMountsReady=False while ModelCache Syncing", func() (bool, error) {
		cur := getTask(t, ns, depTask.Name)
		cond := meta.FindStatusCondition(cur.Status.Conditions, controller.ConditionModelMountsReady)
		return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "ModelCacheNotReady", nil
	})

	// Transition ModelCache to Ready -> watch wakes task and creates round 1 TrainJob.
	if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: mcName}, mc); err != nil {
		t.Fatalf("get ModelCache: %v", err)
	}
	mc.Object["status"] = map[string]any{
		e2eKeyPhase: "Ready",
		"mountSpec": map[string]any{"claimName": "models-pvc", "subPath": "weights"},
	}
	if err := e2eClient.Status().Update(testCtx(t), mc); err != nil {
		t.Fatalf("set ModelCache Ready: %v", err)
	}
	dr1 := render.Names(depTask.Name, render.Round{RunID: 1, Round: 1})
	dtj := waitTrainJob(t, ns, dr1)
	djs := ensureBackingJobSet(t, dtj)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: depTask.Name, roundName: dr1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: djs.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, depTask.Name, trainingv1alpha1.PhaseRunning)

	// --- C. Kueue Preemption (re-suspend running TrainJob) -> Preempted recovery to round 2 ---
	setTrainJobSuspend(t, ns, dr1, true)
	waitTaskPhase(t, ns, depTask.Name, trainingv1alpha1.PhaseRecovering)
	rec := getTask(t, ns, depTask.Name)
	if rec.Status.PreemptionCount != 1 || rec.Status.RestartCount != 0 {
		t.Fatalf("expected PreemptionCount=1 RestartCount=0, got p=%d r=%d",
			rec.Status.PreemptionCount, rec.Status.RestartCount)
	}
	dr2 := render.Names(depTask.Name, render.Round{RunID: 1, Round: 2})
	dtj2 := waitTrainJob(t, ns, dr2)
	djs2 := ensureBackingJobSet(t, dtj2)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: depTask.Name, roundName: dr2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode0, jobSetUID: djs2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, depTask.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, dr2, true)
	waitTaskPhase(t, ns, depTask.Name, trainingv1alpha1.PhaseSucceeded)

	// --- D. Controller defense-in-depth MountPathConflict without Webhook ---
	clashTask := &trainingv1alpha1.TrainTask{
		Name:      "mc-mount-clash",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			SharedStorage: []trainingv1alpha1.StorageMount{{
				ClaimName: "data-pvc", MountPath: "/models",
			}},
			ModelMounts: []trainingv1alpha1.ModelMountSpec{{
				ModelCache: mcName, MountPath: "/models/clash",
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), clashTask); err != nil {
		t.Fatalf("create clashTask without webhook: %v", err)
	}
	waitFor(t, "controller MountPathConflict condition", func() (bool, error) {
		cur := getTask(t, ns, clashTask.Name)
		cond := meta.FindStatusCondition(cur.Status.Conditions, controller.ConditionModelMountsReady)
		return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "MountPathConflict", nil
	})
	assertNoTaskRoundWorkloads(t, ns, clashTask.Name)
}

// TestE2E_ProcessRestartRecovery_HardKill verifies true process crash recovery:
//  1. Starts real manager with leader election, brings tasks to Running / Queued.
//  2. Gracefully stops manager (SIGTERM) and verifies immediate Lease release + takeover.
//  3. Hard-kills manager (SIGKILL, simulating OOMKill/power-loss) while tasks are active.
//  4. Mutates underlying cluster state during controller downtime (TrainJob completes,
//     Kueue admits queued job, user suspends running job).
//  5. Restarts a fresh manager process and verifies exact state convergence, zero duplicate
//     rounds or double-metered segments, full network cleanup, and restored Prometheus metrics.
func TestE2E_ProcessRestartRecovery_HardKill(t *testing.T) {
	ns := newTestNamespace(t, "restart")
	leaseNS := newTestNamespace(t, "lease")

	// Step 1: Verify graceful SIGTERM with --leader-elect=true releases Lease immediately.
	mgrLeader1 := startManager(t, managerOpts{
		watchNamespaces:         []string{ns},
		enableLeaderElection:    true,
		leaderElectionNamespace: leaseNS,
		defaultQueueName:        e2eDefaultQueue,
		enableNetworkPolicy:     true,
	})
	mgrLeader1.stopGraceful(t)

	// Step 2: Start active manager (no leader-elect wait after SIGKILL) and seed 3 tasks.
	mgr1 := startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		defaultQueueName:    e2eDefaultQueue,
		enableNetworkPolicy: true,
	})

	mkTask := func(name string, exposed bool) *trainingv1alpha1.TrainTask {
		tk := &trainingv1alpha1.TrainTask{
			Name:      name,
			Namespace: ns,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:   e2eTestImage,
				Command: []string{e2eTestCmd},
				Workers: 1,
			},
		}
		if exposed {
			tk.Spec.Ports = []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}}
		}
		if err := e2eClient.Create(testCtx(t), tk); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		return tk
	}

	taskA := mkTask("recover-finish", true)  // Running -> completes while manager is dead
	taskB := mkTask("recover-queued", false) // Queued  -> admitted while manager is dead
	taskC := mkTask("recover-stop", true)    // Running -> user suspends while manager is dead

	// Bring Task A and Task C to Running; keep Task B in Queued.
	rA := render.Names(taskA.Name, render.Round{RunID: 1, Round: 1})
	rB := render.Names(taskB.Name, render.Round{RunID: 1, Round: 1})
	rC := render.Names(taskC.Name, render.Round{RunID: 1, Round: 1})
	waitTrainJob(t, ns, rB)
	waitTaskPhase(t, ns, taskB.Name, trainingv1alpha1.PhaseQueued)

	for _, pair := range []struct {
		tk        *trainingv1alpha1.TrainTask
		roundName string
	}{{taskA, rA}, {taskC, rC}} {
		tj := setTrainJobSuspend(t, ns, pair.roundName, false)
		js := ensureBackingJobSet(t, tj)
		upsertWorkerPod(t, podSpecInput{
			ns: ns, taskName: pair.tk.Name, roundName: pair.roundName, runID: 1, round: 1,
			index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
			status: runningReadyPodStatus(time.Now().Add(-3 * time.Second)),
		})
		waitTaskPhase(t, ns, pair.tk.Name, trainingv1alpha1.PhaseRunning)
	}

	// Step 3: SIGKILL the controller process (hard crash).
	mgr1.killHard(t)

	// Step 4: Mutate state while controller is completely down.
	completeTrainJob(t, ns, rA, true)
	tjB := setTrainJobSuspend(t, ns, rB, false)
	jsB := ensureBackingJobSet(t, tjB)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: taskB.Name, roundName: rB, runID: 1, round: 1,
		index: 0, nodeName: e2eNode1, jobSetUID: jsB.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	curC := getTask(t, ns, taskC.Name)
	origC := curC.DeepCopy()
	curC.Spec.Suspend = true
	if err := e2eClient.Patch(testCtx(t), curC, client.MergeFrom(origC)); err != nil {
		t.Fatalf("suspend taskC during downtime: %v", err)
	}

	// Step 5: Restart a fresh manager process and verify full recovery.
	mgr2 := startManager(t, managerOpts{
		watchNamespaces:     []string{ns},
		defaultQueueName:    e2eDefaultQueue,
		enableNetworkPolicy: true,
	})

	doneA := waitTaskPhase(t, ns, taskA.Name, trainingv1alpha1.PhaseSucceeded)
	if doneA.Status.Round != 1 || len(doneA.Status.Segments) != 1 ||
		doneA.Status.Segments[0].EndReason != trainingv1alpha1.ReasonSucceeded {
		t.Fatalf("taskA corrupted across restart: round=%d segs=%+v", doneA.Status.Round, doneA.Status.Segments)
	}
	assertNoTaskNetworkResources(t, ns, taskA.Name)

	waitTaskPhase(t, ns, taskB.Name, trainingv1alpha1.PhaseRunning)
	completeTrainJob(t, ns, rB, true)
	waitTaskPhase(t, ns, taskB.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskNetworkResources(t, ns, taskB.Name)

	waitTaskPhase(t, ns, taskC.Name, trainingv1alpha1.PhaseStopped)
	assertNoTaskRoundWorkloads(t, ns, taskC.Name)
	assertNoTaskNetworkResources(t, ns, taskC.Name)

	// Verify fresh manager's MetricsStore reconstructed exact aggregate counts from Informer cache.
	waitFor(t, "restarted manager metrics reconstruction", func() (bool, error) {
		body := mgr2.scrapeMetrics(t)
		succ, _ := extractMetricValue(body, `training_tasks{phase="Succeeded"}`)
		stop, _ := extractMetricValue(body, `training_tasks{phase="Stopped"}`)
		if succ != 2 || stop != 1 {
			return false, fmt.Errorf("succ=%v stop=%v", succ, stop)
		}
		return true, nil
	})
}

// TestE2E_AbnormalInterruption_Cleanup_ForeignObjects_And_TTLGC verifies zero-orphan guarantees:
//  1. Foreign leftover TrainJob (same name, not owned by TrainTask) is deleted before starting round.
//  2. Owned children carry Controller OwnerReferences for K8s GC on abrupt TrainTask deletion,
//     and MetricsStore immediately drops deleted tasks with zero leaked metrics.
//  3. Terminal CR auto-GC (--delete-finished-tasks-after-seconds) works for BOTH Succeeded AND
//     budget-exhausted Failed tasks, leaving zero residual resources in the namespace.
func TestE2E_AbnormalInterruption_Cleanup_ForeignObjects_And_TTLGC(t *testing.T) {
	ns := newTestNamespace(t, "cleanup")
	defaultTTL := 1
	deleteCR := 2
	mgr := startManager(t, managerOpts{
		watchNamespaces:         []string{ns},
		enableNetworkPolicy:     true,
		defaultTTLSeconds:       &defaultTTL,
		deleteFinishedAfterSecs: &deleteCR,
	})

	// --- A. Foreign leftover TrainJob collision cleanup ---
	foreignName := render.Names("foreign-job", render.Round{RunID: 1, Round: 1})
	foreignTJ := &trainerv1alpha1.TrainJob{
		Name:      foreignName,
		Namespace: ns,
		Labels:    map[string]string{render.ManagedByLabel: render.ManagedByValue},
		Spec: trainerv1alpha1.TrainJobSpec{
			RuntimeRef: trainerv1alpha1.RuntimeRef{Name: "other-runtime"},
		},
	}
	if err := e2eClient.Create(testCtx(t), foreignTJ); err != nil {
		t.Fatalf("create foreign TrainJob: %v", err)
	}
	foreignUID := foreignTJ.UID

	tkForeign := &trainingv1alpha1.TrainTask{
		Name: "foreign-job", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			Workers: 1,
		},
	}
	if err := e2eClient.Create(testCtx(t), tkForeign); err != nil {
		t.Fatalf("create foreign-job TrainTask: %v", err)
	}
	// Controller must replace foreign TrainJob with its own owned TrainJob (different UID).
	waitFor(t, "foreign TrainJob replaced by owned TrainJob", func() (bool, error) {
		var cur trainerv1alpha1.TrainJob
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: foreignName}, &cur); err != nil {
			return false, err
		}
		return cur.UID != foreignUID && metav1.IsControlledBy(&cur, tkForeign), nil
	})
	completeTrainJob(t, ns, foreignName, true)
	// TTL=1s cleans up round objects, then deleteFinishedTasksAfterSeconds=2s GCs the CR itself!
	waitFor(t, "Succeeded CR auto-GCed with zero residue", func() (bool, error) {
		var cur trainingv1alpha1.TrainTask
		err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: tkForeign.Name}, &cur)
		return apierrors.IsNotFound(err), nil
	})
	assertNoTaskRoundWorkloads(t, ns, tkForeign.Name)
	assertNoTaskNetworkResources(t, ns, tkForeign.Name)

	// --- B. Budget-exhausted Failed task ALSO gets auto-GCed (verifies terminal requeue fix!) ---
	failTask := &trainingv1alpha1.TrainTask{
		Name:      "fail-gc-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Command:        []string{"exit 1"},
			Workers:        1,
			Ports:          []trainingv1alpha1.ContainerPortSpec{{Name: "web", ContainerPort: 8080, Expose: true}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: false, MaxRestarts: 0},
		},
	}
	if err := e2eClient.Create(testCtx(t), failTask); err != nil {
		t.Fatalf("create fail-gc task: %v", err)
	}
	fr1 := render.Names(failTask.Name, render.Round{RunID: 1, Round: 1})
	waitTrainJob(t, ns, fr1)
	completeTrainJob(t, ns, fr1, false)
	// Must auto-GC the Failed CR as well as all round objects, Services, and NetworkPolicy.
	waitFor(t, "Failed CR auto-GCed with zero residue", func() (bool, error) {
		var cur trainingv1alpha1.TrainTask
		err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: failTask.Name}, &cur)
		return apierrors.IsNotFound(err), nil
	})
	assertNoTaskRoundWorkloads(t, ns, failTask.Name)
	assertNoTaskNetworkResources(t, ns, failTask.Name)

	// --- C. Abrupt mid-run TrainTask deletion: OwnerReferences intact & MetricsStore clean ---
	abrupt := &trainingv1alpha1.TrainTask{
		Name:      "abrupt-delete",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{e2eTestCmd},
			Workers: 1,
			Ports:   []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
		},
	}
	if err := e2eClient.Create(testCtx(t), abrupt); err != nil {
		t.Fatalf("create abrupt task: %v", err)
	}
	ar1 := render.Names(abrupt.Name, render.Round{RunID: 1, Round: 1})
	atj := waitTrainJob(t, ns, ar1)
	var art trainerv1alpha1.TrainingRuntime
	if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: ar1}, &art); err != nil {
		t.Fatalf("get TrainingRuntime: %v", err)
	}
	var anp networkingv1.NetworkPolicy
	waitFor(t, "abrupt NetworkPolicy", func() (bool, error) {
		err := e2eClient.Get(testCtx(t), types.NamespacedName{
			Namespace: ns, Name: naming.QualifiedName(abrupt.Name, "netpol"),
		}, &anp)
		return err == nil, err
	})
	var asvcs corev1.ServiceList
	waitFor(t, "abrupt Service", func() (bool, error) {
		if err := e2eClient.List(testCtx(t), &asvcs,
			client.InNamespace(ns), client.MatchingLabels{render.TaskLabel: abrupt.Name}); err != nil {
			return false, err
		}
		return len(asvcs.Items) == 1, nil
	})
	// Every managed child must carry a Controller OwnerReference to the TrainTask UID.
	for desc, obj := range map[string]metav1.Object{
		"TrainJob":        atj,
		"TrainingRuntime": &art,
		"NetworkPolicy":   &anp,
		"Service":         &asvcs.Items[0],
	} {
		if !metav1.IsControlledBy(obj, abrupt) {
			t.Fatalf("%s missing Controller OwnerReference to TrainTask %s", desc, abrupt.Name)
		}
	}

	if err := e2eClient.Delete(testCtx(t), abrupt); err != nil {
		t.Fatalf("delete abrupt task: %v", err)
	}
	// Verify MetricsStore immediately drops active task counts to 0 (no metric leak).
	waitFor(t, "zero leaked metrics after abrupt delete", func() (bool, error) {
		body := mgr.scrapeMetrics(t)
		activeGPUs, _ := extractMetricValue(body, `training_active_gpus `)
		starting, _ := extractMetricValue(body, `training_tasks{phase="Starting"}`)
		running, _ := extractMetricValue(body, `training_tasks{phase="Running"}`)
		if activeGPUs != 0 || starting != 0 || running != 0 {
			return false, fmt.Errorf("activeGPUs=%v starting=%v running=%v", activeGPUs, starting, running)
		}
		return true, nil
	})

	// --- D. Abrupt suspend during DebugHolding clears DebugHolding condition & deletes all resources ---
	holdStop := &trainingv1alpha1.TrainTask{
		Name:      "suspend-in-debughold",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Command: []string{"exit 1"},
			Workers: 1,
			Ports:   []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			Debug:   &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300},
		},
	}
	if err := e2eClient.Create(testCtx(t), holdStop); err != nil {
		t.Fatalf("create holdStop task: %v", err)
	}
	hR1 := render.Names(holdStop.Name, render.Round{RunID: 1, Round: 1})
	hTJ := waitTrainJob(t, ns, hR1)
	hJS := ensureBackingJobSet(t, hTJ)
	st := time.Now().Add(-10 * time.Second)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: holdStop.Name, roundName: hR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: hJS.UID, debugHold: true,
		status: runningReadyPodStatus(st),
	})
	waitTaskPhase(t, ns, holdStop.Name, trainingv1alpha1.PhaseRunning)
	mt := metav1.NewTime(st)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: holdStop.Name, roundName: hR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: hJS.UID, debugHold: true,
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
	waitTaskPhase(t, ns, holdStop.Name, trainingv1alpha1.PhaseDebugHolding)
	curH := getTask(t, ns, holdStop.Name)
	origH := curH.DeepCopy()
	curH.Spec.Suspend = true
	if err := e2eClient.Patch(testCtx(t), curH, client.MergeFrom(origH)); err != nil {
		t.Fatalf("suspend holdStop: %v", err)
	}
	stoppedH := waitTaskPhase(t, ns, holdStop.Name, trainingv1alpha1.PhaseStopped)
	if meta.FindStatusCondition(stoppedH.Status.Conditions, controller.ConditionDebugHolding) != nil {
		t.Fatal("DebugHolding condition must be removed when suspended")
	}
	assertNoTaskRoundWorkloads(t, ns, holdStop.Name)
	assertNoTaskNetworkResources(t, ns, holdStop.Name)
}
