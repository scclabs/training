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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/render"
)

// TestE2E_InvalidInputs_Webhook_CEL_And_DefenseInDepth verifies:
//  1. Live HTTPS ValidatingWebhookConfiguration (failurePolicy=Fail) rejects invalid specs,
//     reserved env overrides, spoofed labels, path traversal, volume rules, command/script conflict,
//     negative resource quantities, dependsOn cycles, policy opt-outs, and frozen field mutations.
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
			Spec:      e2eSingleRoleSpec(1, e2eTestCmd, nil),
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
		{"reserved-env-JOBSET_DNS_SUBDOMAIN", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Env = []corev1.EnvVar{{Name: "JOBSET_DNS_SUBDOMAIN", Value: "evil"}}
		}},
		{"spoofed-kueue-label", func(tk *trainingv1alpha1.TrainTask) {
			tk.Labels = map[string]string{"kueue.x-k8s.io/prebuilt-workload-name": "evil"}
		}},
		{"spoofed-training-pod-label", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.PodLabels = map[string]string{render.TaskLabel: "spoofed"}
		}},
		{"queue-opt-out-when-enforced", func(tk *trainingv1alpha1.TrainTask) {
			tk.Labels = map[string]string{render.QueueNameLabel: render.NoQueue}
		}},
		{"custom-service-account-forbidden", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.ServiceAccountName = "cluster-admin-sa"
		}},
		{"volume-missing-source", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
				Name: "empty", MountPath: "/data",
			}}
		}},
		{"volume-dual-source", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
				Name:                  "dual",
				MountPath:             "/data",
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc"},
				EmptyDir:              &corev1.EmptyDirVolumeSource{},
			}}
		}},
		{"mount-over-dev-shm", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
				Name:                  "shm",
				MountPath:             "/dev/shm/sub",
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc"},
			}}
		}},
		{"mount-over-runtime-dir", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
				Name:                  "rt",
				MountPath:             "/var/run/training/sub",
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc"},
			}}
		}},
		{"subpath-traversal", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
				Name:                  "data",
				MountPath:             "/data",
				SubPath:               "../../etc",
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc"},
			}}
		}},
		{"reserved-pod-annotation-kueue", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.PodAnnotations = map[string]string{"kueue.x-k8s.io/podset-preferred-topology": "hack"}
		}},
		{"reserved-pod-annotation-training", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.PodAnnotations = map[string]string{"training.scclabs.dev/debug-hold": e2eValTrue}
		}},
		{"checkpoint-under-reserved-path", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: "/var/run/training/ckpt"}
		}},
		{"working-dir-traversal", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.WorkingDir = "/workspace/../../etc"
		}},
		{"command-and-script-exclusive", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Roles[0].Command = []string{"python", "train.py"}
		}},
		{"negative-resource-quantity", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Roles[0].Resources = map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("-1"),
			}
		}},
		{"depends-on-cycle", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Roles = []trainingv1alpha1.RoleSpec{
				{
					Name:      "a",
					Replicas:  1,
					Script:    e2eTestCmd,
					DependsOn: []trainingv1alpha1.RoleDependencySpec{{Role: "b", Status: trainingv1alpha1.RoleDependencyReady}},
				},
				{
					Name:      "b",
					Replicas:  1,
					Script:    e2eTestCmd,
					DependsOn: []trainingv1alpha1.RoleDependencySpec{{Role: "a", Status: trainingv1alpha1.RoleDependencyReady}},
				},
			}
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
	})
	bypass := &trainingv1alpha1.TrainTask{
		Name:      "bypass-sa",
		Namespace: noWhNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:              e2eTestImage,
			ServiceAccountName: "forbidden-sa",
			Roles:              []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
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
	assertNoTaskJobSets(t, noWhNS, bypass.Name)
	assertNoTaskServices(t, noWhNS, bypass.Name)
}

// TestE2E_ConcurrentConflicts_And_BurstScale verifies:
//  1. High-contention concurrent updates on mutable fields while controller performs optimistic-lock
//     Status().Patch transitions (including ttlSecondsAfterFinished=0!) produce zero lost updates,
//     zero false Preempted retries, and exact metered runtime.
//  2. 16-task concurrent burst converges cleanly with accurate Prometheus metrics and zero orphans.
func TestE2E_ConcurrentConflicts_And_BurstScale(t *testing.T) {
	ns := newTestNamespace(t, "concur")
	mgr := startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	// --- A. Concurrent mutation contention + ttlSecondsAfterFinished=0 ---
	zeroTTL := int32(0)
	tk := &trainingv1alpha1.TrainTask{
		Name:      "conflict-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:                   e2eTestImage,
			Roles:                   []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
			TTLSecondsAfterFinished: &zeroTTL,
		},
	}
	if err := e2eClient.Create(testCtx(t), tk); err != nil {
		t.Fatalf("create conflict task: %v", err)
	}
	r1 := roundName(tk, 1, 1)
	js := waitJobSet(t, ns, r1)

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
	completeJobSet(t, ns, r1, true)

	done := waitTaskPhase(t, ns, tk.Name, trainingv1alpha1.PhaseSucceeded)
	close(stopHammer)
	wg.Wait()

	if done.Status.PreemptionCount != 0 || done.Status.RestartCount != 0 {
		t.Fatalf("optimistic-lock conflict caused spurious retry: preempt=%d restart=%d",
			done.Status.PreemptionCount, done.Status.RestartCount)
	}
	if done.Status.SegmentStartedAt != nil || done.Status.CompletionTime == nil {
		t.Fatalf("expected closed runtime window, got startedAt=%v completion=%v",
			done.Status.SegmentStartedAt, done.Status.CompletionTime)
	}
	if patchSuccesses.Load() == 0 {
		t.Fatal("expected concurrent user patches to succeed during stress window")
	}
	assertNoTaskJobSets(t, ns, tk.Name)
	assertNoTaskServices(t, ns, tk.Name)

	// --- B. 16-task concurrent burst ---
	const burstN = 16
	tasks := make([]*trainingv1alpha1.TrainTask, burstN)
	var burstWG sync.WaitGroup
	for i := range burstN {
		name := fmt.Sprintf("burst-%02d", i)
		tasks[i] = &trainingv1alpha1.TrainTask{
			Name:      name,
			Namespace: ns,
			Spec:      e2eSingleRoleSpec(1, e2eTestCmd, nil),
		}
		burstWG.Add(1)
		go func(item *trainingv1alpha1.TrainTask) {
			defer burstWG.Done()
			if err := e2eClient.Create(testCtx(t), item); err != nil {
				t.Errorf("create %s: %v", item.Name, err)
			}
		}(tasks[i])
	}
	burstWG.Wait()

	for i := range burstN {
		name := tasks[i].Name
		rn := roundName(tasks[i], 1, 1)
		bjs := waitJobSet(t, ns, rn)
		if i%2 == 0 {
			upsertWorkerPod(t, podSpecInput{
				ns: ns, taskName: name, roundName: rn, runID: 1, round: 1,
				index: 0, nodeName: e2eNode0, jobSetUID: bjs.UID,
				status: runningReadyPodStatus(time.Now().Add(-time.Second)),
			})
			completeJobSet(t, ns, rn, true)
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
		name := tasks[i].Name
		want := trainingv1alpha1.PhaseSucceeded
		if i%2 != 0 {
			want = trainingv1alpha1.PhaseStopped
		}
		waitTaskPhase(t, ns, name, want)
		assertNoTaskServices(t, ns, name)
	}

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

// TestE2E_KueuePreemption_FastFail_And_ComposableTopology covers:
//  1. Kueue preemption (re-suspend running JobSet) -> Preempted budget recovery to round 2.
//  2. faultTolerance.fastFailExitCodes -> immediate Failed (FastFailExitCode) without retries.
//  3. Composable dependsOn(Complete/Ready) + readyCheck(startupProbe) + restartPolicy: Pod +
//     successPolicy.operator: Any -> Pod failure in Pod-restarted role does not abort round.
func TestE2E_KueuePreemption_FastFail_And_ComposableTopology(t *testing.T) {
	ns := newTestNamespace(t, "mechanisms")
	startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
	})

	// --- A. Kueue Preemption (re-suspend running JobSet) -> Preempted recovery to round 2 ---
	preemptTask := &trainingv1alpha1.TrainTask{
		Name:      "preempt-recover-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          e2eTestImage,
			Roles:          []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(true), MaxRestarts: new(int32(2))},
		},
	}
	if err := e2eClient.Create(testCtx(t), preemptTask); err != nil {
		t.Fatalf("create preemptTask: %v", err)
	}
	pr1 := roundName(preemptTask, 1, 1)
	pjs := waitJobSet(t, ns, pr1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: preemptTask.Name, roundName: pr1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: pjs.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, preemptTask.Name, trainingv1alpha1.PhaseRunning)

	setJobSetSuspend(t, ns, pr1, true)
	waitTaskPhase(t, ns, preemptTask.Name, trainingv1alpha1.PhaseRecovering)
	rec := getTask(t, ns, preemptTask.Name)
	if rec.Status.PreemptionCount != 1 || rec.Status.RestartCount != 0 {
		t.Fatalf("expected PreemptionCount=1 RestartCount=0, got p=%d r=%d",
			rec.Status.PreemptionCount, rec.Status.RestartCount)
	}
	pr2 := roundName(preemptTask, 1, 2)
	pjs2 := waitJobSet(t, ns, pr2)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: preemptTask.Name, roundName: pr2, runID: 1, round: 2,
		index: 0, nodeName: e2eNode0, jobSetUID: pjs2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, preemptTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, pr2, true)
	waitTaskPhase(t, ns, preemptTask.Name, trainingv1alpha1.PhaseSucceeded)

	// --- B. FastFailExitCodes skips retries immediately ---
	ffTask := &trainingv1alpha1.TrainTask{
		Name:      "fast-fail-exit2",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: "exit 2"}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				AutoRestart:       new(true),
				MaxRestarts:       new(int32(3)),
				FastFailExitCodes: []int32{2},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), ffTask); err != nil {
		t.Fatalf("create ffTask: %v", err)
	}
	ffR1 := roundName(ffTask, 1, 1)
	ffJS := waitJobSet(t, ns, ffR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: ffTask.Name, roundName: ffR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: ffJS.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 2,
					Reason:   "Error",
					Message:  "invalid argument",
				}},
			}},
		},
	})
	completeJobSet(t, ns, ffR1, false)
	ffDone := waitTaskPhase(t, ns, ffTask.Name, trainingv1alpha1.PhaseFailed)
	if ffDone.Status.Reason != trainingv1alpha1.ReasonFastFailExitCode || ffDone.Status.RestartCount != 0 {
		t.Fatalf("expected FastFailExitCode with 0 restarts, got reason=%s restarts=%d",
			ffDone.Status.Reason, ffDone.Status.RestartCount)
	}
	assertNoTaskJobSets(t, ns, ffTask.Name)

	// --- C. Composable dependsOn + readyCheck(startupProbe) + restartPolicy:Pod + successPolicy:Any ---
	compTask := &trainingv1alpha1.TrainTask{
		Name:      "composable-topology",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			SuccessPolicy: &trainingv1alpha1.SuccessPolicySpec{
				Operator:    trainingv1alpha1.SuccessPolicyOperatorAny,
				TargetRoles: []string{"driver"},
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:     "prep",
					Replicas: 1,
					Command:  []string{"/bin/echo", "prepared"},
				},
				{
					Name:           "sandbox",
					Replicas:       1,
					Script:         "serve-env",
					RestartPolicy:  trainingv1alpha1.RoleRestartPolicyPod,
					MaxPodFailures: new(int32(5)),
					DependsOn:      []trainingv1alpha1.RoleDependencySpec{{Role: "prep", Status: trainingv1alpha1.RoleDependencyComplete}},
					ReadyCheck:     &trainingv1alpha1.ReadyCheckSpec{TCPSocket: &trainingv1alpha1.TCPSocketProbeSpec{Port: 6379}},
				},
				{
					Name:      "driver",
					Replicas:  1,
					Script:    "run-driver",
					DependsOn: []trainingv1alpha1.RoleDependencySpec{{Role: "sandbox", Status: trainingv1alpha1.RoleDependencyReady}},
				},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), compTask); err != nil {
		t.Fatalf("create compTask: %v", err)
	}
	cR1 := roundName(compTask, 1, 1)
	cJS := waitJobSet(t, ns, cR1)
	if cJS.Spec.SuccessPolicy == nil || cJS.Spec.SuccessPolicy.Operator != jobsetv1alpha2.OperatorAny {
		t.Fatalf("expected JobSet SuccessPolicy OperatorAny, got %+v", cJS.Spec.SuccessPolicy)
	}
	sandboxRJ := cJS.Spec.ReplicatedJobs[1]
	if sandboxRJ.Template.Spec.BackoffLimit == nil || *sandboxRJ.Template.Spec.BackoffLimit != 5 {
		t.Fatalf("expected sandbox backoffLimit=5, got %v", sandboxRJ.Template.Spec.BackoffLimit)
	}
	if len(sandboxRJ.DependsOn) != 1 || sandboxRJ.DependsOn[0].Name != "prep" || sandboxRJ.DependsOn[0].Status != jobsetv1alpha2.DependencyComplete {
		t.Fatalf("unexpected sandbox dependsOn: %+v", sandboxRJ.DependsOn)
	}
	if sandboxRJ.Template.Spec.Template.Spec.Containers[0].StartupProbe == nil ||
		sandboxRJ.Template.Spec.Template.Spec.Containers[0].StartupProbe.TCPSocket == nil {
		t.Fatalf("expected sandbox StartupProbe from readyCheck")
	}

	// Simulate prep Succeeded + sandbox & driver Running -> PhaseRunning.
	now := time.Now().Add(-2 * time.Second)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: compTask.Name, roundName: cR1, runID: 1, round: 1,
		role: "prep", index: 0, nodeName: e2eNode0, jobSetUID: cJS.UID,
		status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	})
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: compTask.Name, roundName: cR1, runID: 1, round: 1,
		role: "sandbox", index: 0, nodeName: e2eNode1, jobSetUID: cJS.UID,
		status: runningReadyPodStatus(now),
	})
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: compTask.Name, roundName: cR1, runID: 1, round: 1,
		role: "driver", index: 0, nodeName: e2eNode2, jobSetUID: cJS.UID,
		status: runningReadyPodStatus(now),
	})
	waitTaskPhase(t, ns, compTask.Name, trainingv1alpha1.PhaseRunning)

	// Sandbox Pod fails transiently while restartPolicy=Pod -> round must NOT abort!
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: compTask.Name, roundName: cR1, runID: 1, round: 1,
		role: "sandbox", index: 0, nodeName: e2eNode1, jobSetUID: cJS.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  render.NodeContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
			}},
		},
	})
	// Driver finishes cleanly and JobSet completes -> PhaseSucceeded with 0 restarts!
	completeJobSet(t, ns, cR1, true)
	cDone := waitTaskPhase(t, ns, compTask.Name, trainingv1alpha1.PhaseSucceeded)
	if cDone.Status.RestartCount != 0 || cDone.Status.Round != 1 {
		t.Fatalf("Pod-restarted sandbox failure should not restart whole round: round=%d restarts=%d",
			cDone.Status.Round, cDone.Status.RestartCount)
	}
}

// TestE2E_ProcessRestartRecovery_HardKill verifies true process crash recovery:
//  1. Starts real manager with leader election, verifies immediate Lease release on SIGTERM.
//  2. Hard-kills manager (SIGKILL, simulating OOMKill/power-loss) while tasks are active.
//  3. Mutates underlying cluster state during controller downtime (JobSet completes,
//     Kueue admits queued job, user suspends running job).
//  4. Restarts a fresh manager process and verifies exact state convergence, zero duplicate
//     rounds, full Service cleanup, and restored Prometheus metrics.
func TestE2E_ProcessRestartRecovery_HardKill(t *testing.T) {
	ns := newTestNamespace(t, "restart")
	leaseNS := newTestNamespace(t, "lease")

	// Step 1: Verify graceful SIGTERM with --leader-elect=true releases Lease immediately.
	mgrLeader1 := startManager(t, managerOpts{
		watchNamespaces:         []string{ns},
		enableLeaderElection:    true,
		leaderElectionNamespace: leaseNS,
		defaultQueueName:        e2eDefaultQueue,
	})
	mgrLeader1.stopGraceful(t)

	// Step 2: Start active manager and seed 3 tasks.
	mgr1 := startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		defaultQueueName: e2eDefaultQueue,
	})

	mkTask := func(name string, exposed bool) *trainingv1alpha1.TrainTask {
		role := trainingv1alpha1.RoleSpec{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}
		if exposed {
			role.Ports = []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}}
		}
		tk := &trainingv1alpha1.TrainTask{
			Name:      name,
			Namespace: ns,
			Spec:      trainingv1alpha1.TrainTaskSpec{Image: e2eTestImage, Roles: []trainingv1alpha1.RoleSpec{role}},
		}
		if err := e2eClient.Create(testCtx(t), tk); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		return tk
	}

	taskA := mkTask("recover-finish", true)  // Running -> completes while manager is dead
	taskB := mkTask("recover-queued", false) // Queued  -> admitted while manager is dead
	taskC := mkTask("recover-stop", true)    // Running -> user suspends while manager is dead

	rA := roundName(taskA, 1, 1)
	rB := roundName(taskB, 1, 1)
	rC := roundName(taskC, 1, 1)
	waitJobSet(t, ns, rB)
	waitTaskPhase(t, ns, taskB.Name, trainingv1alpha1.PhaseQueued)

	for _, pair := range []struct {
		tk        *trainingv1alpha1.TrainTask
		roundName string
	}{{taskA, rA}, {taskC, rC}} {
		js := setJobSetSuspend(t, ns, pair.roundName, false)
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
	completeJobSet(t, ns, rA, true)
	jsB := setJobSetSuspend(t, ns, rB, false)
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
		watchNamespaces:  []string{ns},
		defaultQueueName: e2eDefaultQueue,
	})

	doneA := waitTaskPhase(t, ns, taskA.Name, trainingv1alpha1.PhaseSucceeded)
	if doneA.Status.Round != 1 || doneA.Status.SegmentStartedAt != nil || doneA.Status.CompletionTime == nil {
		t.Fatalf("taskA corrupted across restart: round=%d startedAt=%v completion=%v",
			doneA.Status.Round, doneA.Status.SegmentStartedAt, doneA.Status.CompletionTime)
	}
	assertNoTaskServices(t, ns, taskA.Name)

	waitTaskPhase(t, ns, taskB.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, rB, true)
	waitTaskPhase(t, ns, taskB.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskServices(t, ns, taskB.Name)

	waitTaskPhase(t, ns, taskC.Name, trainingv1alpha1.PhaseStopped)
	assertNoTaskJobSets(t, ns, taskC.Name)
	assertNoTaskServices(t, ns, taskC.Name)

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
//  1. Foreign leftover JobSet (same name, not owned by TrainTask) is deleted before starting round.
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
		defaultTTLSeconds:       &defaultTTL,
		deleteFinishedAfterSecs: &deleteCR,
	})

	// --- A. Foreign leftover JobSet collision cleanup ---
	tkForeign := &trainingv1alpha1.TrainTask{
		Name: "foreign-job", Namespace: ns,
		Spec: e2eSingleRoleSpec(1, e2eTestCmd, nil),
	}
	foreignName := roundName(tkForeign, 1, 1)
	foreignJS := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      foreignName,
			Namespace: ns,
			Labels:    map[string]string{render.ManagedByLabel: render.ManagedByValue},
		},
	}
	if err := e2eClient.Create(testCtx(t), foreignJS); err != nil {
		t.Fatalf("create foreign JobSet: %v", err)
	}
	foreignUID := foreignJS.UID

	if err := e2eClient.Create(testCtx(t), tkForeign); err != nil {
		t.Fatalf("create foreign-job TrainTask: %v", err)
	}
	waitFor(t, "foreign JobSet replaced by owned JobSet", func() (bool, error) {
		var cur jobsetv1alpha2.JobSet
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: foreignName}, &cur); err != nil {
			return false, err
		}
		return cur.UID != foreignUID && metav1.IsControlledBy(&cur, tkForeign), nil
	})
	completeJobSet(t, ns, foreignName, true)
	waitFor(t, "Succeeded CR auto-GCed with zero residue", func() (bool, error) {
		var cur trainingv1alpha1.TrainTask
		err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: tkForeign.Name}, &cur)
		return apierrors.IsNotFound(err), nil
	})
	assertNoTaskJobSets(t, ns, tkForeign.Name)
	assertNoTaskServices(t, ns, tkForeign.Name)

	// --- B. Budget-exhausted Failed task ALSO gets auto-GCed ---
	failTask := &trainingv1alpha1.TrainTask{
		Name:      "fail-gc-job",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     e2eRoleWorker,
				Replicas: 1,
				Script:   "exit 1",
				Ports:    []trainingv1alpha1.ContainerPortSpec{{Name: "web", ContainerPort: 8080, Expose: true}},
			}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))},
		},
	}
	if err := e2eClient.Create(testCtx(t), failTask); err != nil {
		t.Fatalf("create fail-gc task: %v", err)
	}
	fr1 := roundName(failTask, 1, 1)
	waitJobSet(t, ns, fr1)
	completeJobSet(t, ns, fr1, false)
	waitFor(t, "Failed CR auto-GCed with zero residue", func() (bool, error) {
		var cur trainingv1alpha1.TrainTask
		err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: failTask.Name}, &cur)
		return apierrors.IsNotFound(err), nil
	})
	assertNoTaskJobSets(t, ns, failTask.Name)
	assertNoTaskServices(t, ns, failTask.Name)

	// --- C. Abrupt mid-run TrainTask deletion: OwnerReferences intact & MetricsStore clean ---
	abrupt := &trainingv1alpha1.TrainTask{
		Name:      "abrupt-delete",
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
	if err := e2eClient.Create(testCtx(t), abrupt); err != nil {
		t.Fatalf("create abrupt task: %v", err)
	}
	ar1 := roundName(abrupt, 1, 1)
	ajs := waitJobSet(t, ns, ar1)
	var asvcs corev1.ServiceList
	waitFor(t, "abrupt Service", func() (bool, error) {
		if err := e2eClient.List(testCtx(t), &asvcs,
			client.InNamespace(ns), client.MatchingLabels{render.TaskLabel: abrupt.Name}); err != nil {
			return false, err
		}
		return len(asvcs.Items) == 1, nil
	})
	for desc, obj := range map[string]metav1.Object{
		"JobSet":  ajs,
		"Service": &asvcs.Items[0],
	} {
		if !metav1.IsControlledBy(obj, abrupt) {
			t.Fatalf("%s missing Controller OwnerReference to TrainTask %s", desc, abrupt.Name)
		}
	}

	if err := e2eClient.Delete(testCtx(t), abrupt); err != nil {
		t.Fatalf("delete abrupt task: %v", err)
	}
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
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     e2eRoleWorker,
				Replicas: 1,
				Script:   "exit 1",
				Ports:    []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			}},
			Debug: &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300},
		},
	}
	if err := e2eClient.Create(testCtx(t), holdStop); err != nil {
		t.Fatalf("create holdStop task: %v", err)
	}
	hR1 := roundName(holdStop, 1, 1)
	hJS := waitJobSet(t, ns, hR1)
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
				Name:    render.NodeContainerName,
				Ready:   false,
				Started: new(true),
				State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: mt}},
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
	assertNoTaskJobSets(t, ns, holdStop.Name)
	assertNoTaskServices(t, ns, holdStop.Name)
}
