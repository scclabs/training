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
	"slices"
	"strings"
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
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
)

const (
	ttRecoveryPrioClass = "training-recovering"
	ttHoldFinalizer     = "e2e.training.scclabs.dev/hold-gpu"
	ttRoleDriver        = "driver"
)

// TestE2E_TrainTask_RecoveryPriority_RunIDWait_StartingFailover_And_DebugSelfHeal covers
// post-refactor positive & edge-state TrainTask transitions:
//   - recoveryPriorityClass injected on NodeFailure round > 1, omitted on ExitCode round > 1
//   - runID rerun waits for old JobSet deletion (finalizer held) to prevent GPU double-booking
//   - PhaseStarting proactive NodeReady=False failover before Running & fast-peer Succeeded
//   - DebugHolding self-heal returning to PhaseStarting when remaining peers are still Pending
//   - SuccessPolicy satisfied beats follower SIGTERM (exit 143); suspend=true preserves PhaseSucceeded
//   - syncSpecExcludedNodes recreates Queued JobSet with updated NodeAffinity.
func TestE2E_TrainTask_RecoveryPriority_RunIDWait_StartingFailover_And_DebugSelfHeal(t *testing.T) {
	ctx := testCtx(t)
	ns := newTestNamespace(t, "tt-hard-pos")
	_ = startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		defaultQueueName: e2eDefaultQueue,
		extraArgs:        []string{"--recovery-priority-class=" + ttRecoveryPrioClass},
	})

	// --- A. recoveryPriorityClass on NodeFailure round 2 vs ExitCode round 2 ---
	nodeFailNode := createTestNode(t, "rec-prio-bad")
	tkNF := &trainingv1alpha1.TrainTask{
		Name: "rec-prio-nf", Namespace: ns,
		Spec: e2eSingleRoleSpec(1, e2eTestCmd, e2eRes("2", e2eMem8Gi, 1)),
	}
	if err := e2eClient.Create(ctx, tkNF); err != nil {
		t.Fatal(err)
	}
	nfR1 := roundName(tkNF, 1, 1)
	jsNFR1 := waitJobSet(t, ns, nfR1)
	if got := jsNFR1.Labels[render.KueueWorkloadPriorityClassLabel]; got != "" {
		t.Fatalf("round 1 JobSet must not have recovery priority class, got %q", got)
	}
	// Simulate Kueue admitting round 1 JobSet.
	setJobSetSuspend(t, ns, nfR1, false)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkNF.Name, roundName: nfR1, runID: 1, round: 1,
		index: 0, nodeName: nodeFailNode, jobSetUID: jsNFR1.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tkNF.Name, trainingv1alpha1.PhaseRunning)
	setNodeConditions(t, nodeFailNode, []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}})
	nfR2 := roundName(tkNF, 1, 2)
	jsNFR2 := waitJobSet(t, ns, nfR2)
	if got := jsNFR2.Labels[render.KueueWorkloadPriorityClassLabel]; got != ttRecoveryPrioClass {
		t.Fatalf("NodeFailure round 2 priorityClass = %q, want %q", got, ttRecoveryPrioClass)
	}

	// Contrast: ExitCode round 2 must NOT receive recoveryPriorityClass.
	tkEC := &trainingv1alpha1.TrainTask{
		Name: "rec-prio-ec", Namespace: ns,
		Spec: e2eSingleRoleSpec(1, e2eScriptExit1, e2eRes("2", e2eMem8Gi, 1)),
	}
	if err := e2eClient.Create(ctx, tkEC); err != nil {
		t.Fatal(err)
	}
	ecR1 := roundName(tkEC, 1, 1)
	jsECR1 := waitJobSet(t, ns, ecR1)
	// Simulate Kueue admitting round 1 JobSet.
	setJobSetSuspend(t, ns, ecR1, false)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkEC.Name, roundName: ecR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: jsECR1.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tkEC.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, ecR1, false)
	ecR2 := roundName(tkEC, 1, 2)
	jsECR2 := waitJobSet(t, ns, ecR2)
	if got := jsECR2.Labels[render.KueueWorkloadPriorityClassLabel]; got != "" {
		t.Fatalf("ExitCode round 2 must NOT get recoveryPriorityClass, got %q", got)
	}

	// --- B. runID rerun waits for old JobSet deletion (no GPU double-booking) ---
	tkRun := &trainingv1alpha1.TrainTask{
		Name: "runid-wait-gpu", Namespace: ns,
		Labels: map[string]string{"kueue.x-k8s.io/queue-name": "none"},
		Spec:   e2eSingleRoleSpec(1, e2eTestCmd, e2eRes("2", e2eMem8Gi, 1)),
	}
	if err := e2eClient.Create(ctx, tkRun); err != nil {
		t.Fatal(err)
	}
	run1JSName := roundName(tkRun, 1, 1)
	jsRun1 := waitJobSet(t, ns, run1JSName)
	origJS1 := jsRun1.DeepCopy()
	jsRun1.Finalizers = append(jsRun1.Finalizers, ttHoldFinalizer)
	if err := e2eClient.Patch(ctx, jsRun1, client.MergeFrom(origJS1)); err != nil {
		t.Fatalf("add hold finalizer to run1 JobSet: %v", err)
	}
	// Increment runID to 2 while run1 JobSet deletion is held by finalizer.
	curRun := getTask(t, ns, tkRun.Name)
	origRun := curRun.DeepCopy()
	curRun.Spec.RunID = 2
	if err := e2eClient.Patch(ctx, curRun, client.MergeFrom(origRun)); err != nil {
		t.Fatalf("patch runID=2: %v", err)
	}
	waitFor(t, "run1 JobSet marked for deletion while run2 JobSet NOT yet created", func() (bool, error) {
		var oldJS jobsetv1alpha2.JobSet
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run1JSName}, &oldJS); err != nil {
			return false, err
		}
		return !oldJS.DeletionTimestamp.IsZero(), nil
	})
	run2JSName := roundName(tkRun, 2, 1)
	time.Sleep(800 * time.Millisecond)
	var premature jobsetv1alpha2.JobSet
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run2JSName}, &premature); err == nil {
		t.Fatal("run2 JobSet must NOT be created while run1 JobSet is still terminating (GPU double-booking)")
	}
	// Release finalizer on run1 JobSet -> run2 JobSet starts immediately.
	waitFor(t, "strip hold finalizer from run1 JobSet", func() (bool, error) {
		var oldJS jobsetv1alpha2.JobSet
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run1JSName}, &oldJS); err != nil {
			return apierrors.IsNotFound(err), nil
		}
		orig := oldJS.DeepCopy()
		oldJS.Finalizers = nil
		return e2eClient.Patch(ctx, &oldJS, client.MergeFrom(orig)) == nil, nil
	})
	_ = waitJobSet(t, ns, run2JSName)

	// --- C. PhaseStarting proactive unhealthy node failover & fast-peer Succeeded ---
	startBadNode := createTestNode(t, "start-bad")
	tkStartBad := &trainingv1alpha1.TrainTask{
		Name: "start-node-fail", Namespace: ns,
		Labels: map[string]string{"kueue.x-k8s.io/queue-name": "none"},
		Spec:   e2eSingleRoleSpec(1, e2eTestCmd, e2eRes("1", e2eMem8Gi, 0)),
	}
	if err := e2eClient.Create(ctx, tkStartBad); err != nil {
		t.Fatal(err)
	}
	sbR1 := roundName(tkStartBad, 1, 1)
	jsSBR1 := waitJobSet(t, ns, sbR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkStartBad.Name, roundName: sbR1, runID: 1, round: 1,
		index: 0, nodeName: startBadNode, jobSetUID: jsSBR1.UID,
		status: corev1.PodStatus{Phase: corev1.PodPending},
	})
	waitTaskPhase(t, ns, tkStartBad.Name, trainingv1alpha1.PhaseStarting)
	setNodeConditions(t, startBadNode, []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}})
	sbR2 := roundName(tkStartBad, 1, 2)
	jsSBR2 := waitJobSet(t, ns, sbR2)
	assertNodeExcludedInAffinity(t, jsSBR2, startBadNode)

	// Fast-peer Succeeded during PhaseStarting (pod 0 already Succeeded, pod 1 Ready -> Running).
	tkFastPeer := &trainingv1alpha1.TrainTask{
		Name: "fast-peer-start", Namespace: ns,
		Labels: map[string]string{"kueue.x-k8s.io/queue-name": "none"},
		Spec:   e2eSingleRoleSpec(2, e2eTestCmd, e2eRes("1", e2eMem8Gi, 0)),
	}
	if err := e2eClient.Create(ctx, tkFastPeer); err != nil {
		t.Fatal(err)
	}
	fpR1 := roundName(tkFastPeer, 1, 1)
	jsFPR1 := waitJobSet(t, ns, fpR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkFastPeer.Name, roundName: fpR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: jsFPR1.UID,
		status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	})
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkFastPeer.Name, roundName: fpR1, runID: 1, round: 1,
		index: 1, nodeName: e2eNode1, jobSetUID: jsFPR1.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tkFastPeer.Name, trainingv1alpha1.PhaseRunning)

	// --- D. DebugHolding self-heal back to PhaseStarting when sibling is still Pending ---
	tkDbg := &trainingv1alpha1.TrainTask{
		Name: "dbg-self-heal", Namespace: ns,
		Labels: map[string]string{"kueue.x-k8s.io/queue-name": "none"},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Debug: &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300},
			Roles: []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 2, Script: e2eTestCmd}},
		},
	}
	if err := e2eClient.Create(ctx, tkDbg); err != nil {
		t.Fatal(err)
	}
	dbgR1 := roundName(tkDbg, 1, 1)
	jsDbg := waitJobSet(t, ns, dbgR1)
	oldStart := metav1.NewTime(time.Now().Add(-10 * time.Second))
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkDbg.Name, roundName: dbgR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: jsDbg.UID, debugHold: true,
		status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: oldStart,
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName, Ready: false, Started: new(true),
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: oldStart}},
			}},
		},
	})
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkDbg.Name, roundName: dbgR1, runID: 1, round: 1,
		index: 1, nodeName: e2eNode1, jobSetUID: jsDbg.UID, debugHold: true,
		status: corev1.PodStatus{Phase: corev1.PodPending},
	})
	waitTaskPhase(t, ns, tkDbg.Name, trainingv1alpha1.PhaseDebugHolding)
	// Pod 0 recovers Ready=True while Pod 1 is still Pending -> must self-heal to PhaseStarting (NOT PhaseRunning!).
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkDbg.Name, roundName: dbgR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: jsDbg.UID, debugHold: true,
		status: runningReadyPodStatus(oldStart.Time),
	})
	healed := waitTaskPhase(t, ns, tkDbg.Name, trainingv1alpha1.PhaseStarting)
	if healed.Status.DebugHoldUntil != nil ||
		meta.FindStatusCondition(healed.Status.Conditions, trainingv1alpha1.ConditionDebugHolding) != nil {
		t.Fatalf("DebugHolding self-heal failed to clear DebugHoldUntil/condition: %+v", healed.Status)
	}
	// Once Pod 1 becomes Ready -> promotes to PhaseRunning cleanly.
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkDbg.Name, roundName: dbgR1, runID: 1, round: 1,
		index: 1, nodeName: e2eNode1, jobSetUID: jsDbg.UID, debugHold: true,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tkDbg.Name, trainingv1alpha1.PhaseRunning)

	// --- E. SuccessPolicy beats follower SIGTERM (143) + suspend=true preserves PhaseSucceeded ---
	tkSP := &trainingv1alpha1.TrainTask{
		Name: "sp-sigterm-susp", Namespace: ns,
		Labels: map[string]string{"kueue.x-k8s.io/queue-name": "none"},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			SuccessPolicy: &trainingv1alpha1.SuccessPolicySpec{
				Operator:    trainingv1alpha1.SuccessPolicyOperatorAll,
				TargetRoles: []string{ttRoleDriver},
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: ttRoleDriver, Replicas: 1, Script: e2eTestCmd},
				{Name: e2eRoleWorker, Replicas: 1, Script: "sleep 60"},
			},
		},
	}
	if err := e2eClient.Create(ctx, tkSP); err != nil {
		t.Fatal(err)
	}
	spR1 := roundName(tkSP, 1, 1)
	jsSP := waitJobSet(t, ns, spR1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkSP.Name, roundName: spR1, runID: 1, round: 1,
		role: ttRoleDriver, index: 0, nodeName: e2eNode0, jobSetUID: jsSP.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkSP.Name, roundName: spR1, runID: 1, round: 1,
		role: e2eRoleWorker, index: 0, nodeName: e2eNode1, jobSetUID: jsSP.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tkSP.Name, trainingv1alpha1.PhaseRunning)
	// Target driver succeeds while follower worker receives SIGTERM (143).
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkSP.Name, roundName: spR1, runID: 1, round: 1,
		role: ttRoleDriver, index: 0, nodeName: e2eNode0, jobSetUID: jsSP.UID,
		status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	})
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tkSP.Name, roundName: spR1, runID: 1, round: 1,
		role: e2eRoleWorker, index: 0, nodeName: e2eNode1, jobSetUID: jsSP.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 143, FinishedAt: metav1.Now()},
				},
			}},
		},
	})
	time.Sleep(500 * time.Millisecond)
	if cur := getTask(t, ns, tkSP.Name); cur.Status.Round != 1 || cur.Status.RestartCount != 0 {
		t.Fatalf("follower SIGTERM after SuccessPolicy satisfied triggered spurious restart: round=%d restarts=%d",
			cur.Status.Round, cur.Status.RestartCount)
	}
	completeJobSet(t, ns, spR1, true)
	succTask := waitTaskPhase(t, ns, tkSP.Name, trainingv1alpha1.PhaseSucceeded)
	compTime := succTask.Status.CompletionTime

	// Patch suspend=true on Succeeded task -> must preserve PhaseSucceeded & CompletionTime.
	origSP := succTask.DeepCopy()
	succTask.Spec.Suspend = true
	if err := e2eClient.Patch(ctx, succTask, client.MergeFrom(origSP)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(600 * time.Millisecond)
	afterSusp := getTask(t, ns, tkSP.Name)
	if afterSusp.Status.Phase != trainingv1alpha1.PhaseSucceeded || afterSusp.Status.CompletionTime == nil ||
		!afterSusp.Status.CompletionTime.Equal(compTime) {
		t.Fatalf("suspend=true corrupted terminal Succeeded task: phase=%s compTime=%v",
			afterSusp.Status.Phase, afterSusp.Status.CompletionTime)
	}
	// Clearing suspend=false must NOT silently re-run.
	origSP2 := afterSusp.DeepCopy()
	afterSusp.Spec.Suspend = false
	if err := e2eClient.Patch(ctx, afterSusp, client.MergeFrom(origSP2)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if afterUnsusp := getTask(t, ns, tkSP.Name); afterUnsusp.Status.Phase != trainingv1alpha1.PhaseSucceeded ||
		afterUnsusp.Status.Round != 1 {
		t.Fatalf("clearing suspend on Succeeded task triggered ghost re-run: phase=%s round=%d",
			afterUnsusp.Status.Phase, afterUnsusp.Status.Round)
	}

	// --- F. syncSpecExcludedNodes in PhaseQueued recreates suspended JobSet with NodeAffinity ---
	tkQ := &trainingv1alpha1.TrainTask{
		Name: "queued-excl-sync", Namespace: ns,
		Spec: e2eSingleRoleSpec(1, e2eTestCmd, e2eRes("1", e2eMem8Gi, 0)),
	}
	if err := e2eClient.Create(ctx, tkQ); err != nil {
		t.Fatal(err)
	}
	qR1 := roundName(tkQ, 1, 1)
	jsQR1 := waitJobSet(t, ns, qR1)
	setJobSetSuspend(t, ns, qR1, true)
	waitTaskPhase(t, ns, tkQ.Name, trainingv1alpha1.PhaseQueued)
	curQ := getTask(t, ns, tkQ.Name)
	origQ := curQ.DeepCopy()
	curQ.Spec.ExcludedNodes = []string{e2eNode0}
	if err := e2eClient.Patch(ctx, curQ, client.MergeFrom(origQ)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "queued JobSet recreated with excludedNodes affinity", func() (bool, error) {
		var curJS jobsetv1alpha2.JobSet
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: qR1}, &curJS); err != nil {
			return false, err
		}
		if curJS.UID == jsQR1.UID {
			return false, fmt.Errorf("queued JobSet UID unchanged")
		}
		aff := curJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Affinity
		return aff != nil && aff.NodeAffinity != nil, nil
	})
}

// TestE2E_TrainTask_HardenedNegatives_TightenedPolicy_MaxRuntime_Budgets_And_ForeignCollision covers:
//   - Hardened CRD CEL & Webhook rejections (>63 name, fractional/overflow GPU, /var/run, '..', preflight bounds)
//   - Tightened --auto-ssh-secret=false allowing terminating & pure suspend=true updates on legacy tasks
//   - MaxRuntimeSeconds enforced under SpecValid=False / rejected rerun with zero orphan cleanup
//   - Foreign enhancer/sibling JobSet collision protection, MaxPreemptions/MaxNodeFailures exhaustion,
//     PhaseStopped immunity to DeleteFinishedTasksAfterSeconds
//   - TrainTask majority preflight anti-poisoning & cross-node suspects resolution.
func TestE2E_TrainTask_HardenedNegatives_TightenedPolicy_MaxRuntime_Budgets_And_ForeignCollision(t *testing.T) {
	ctx := testCtx(t)

	// --- A. Hardened CRD CEL & Webhook negative inputs ---
	nsNeg := newTestNamespace(t, "tt-hard-neg")
	mgrPerm := startManager(t, managerOpts{
		watchNamespaces:  []string{nsNeg},
		enableWebhook:    true,
		webhookNamespace: nsNeg,
	})

	negCases := []struct {
		name string
		tk   *trainingv1alpha1.TrainTask
	}{
		{"name-64-chars", &trainingv1alpha1.TrainTask{
			Name: "a" + strings.Repeat("b", 63), Namespace: nsNeg,
			Spec: e2eSingleRoleSpec(1, e2eTestCmd, nil),
		}},
		{"name-leading-digit", &trainingv1alpha1.TrainTask{
			Name: "9-digit-start", Namespace: nsNeg,
			Spec: e2eSingleRoleSpec(1, e2eTestCmd, nil),
		}},
		{"fractional-gpu-09999", &trainingv1alpha1.TrainTask{
			Name: "frac-gpu", Namespace: nsNeg,
			Spec: e2eSingleRoleSpec(1, e2eTestCmd, map[corev1.ResourceName]resource.Quantity{
				render.GPUKey: resource.MustParse("0.9999"),
			}),
		}},
		{"overflow-gpu", &trainingv1alpha1.TrainTask{
			Name: "overflow-gpu", Namespace: nsNeg,
			Spec: e2eSingleRoleSpec(1, e2eTestCmd, map[corev1.ResourceName]resource.Quantity{
				render.GPUKey: resource.MustParse("3000000000"),
			}),
		}},
		{"mount-var-run", &trainingv1alpha1.TrainTask{
			Name: "bad-var-run", Namespace: nsNeg,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image: e2eTestImage,
				Roles: []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
				Volumes: []trainingv1alpha1.TrainTaskVolume{{
					Name: "v", MountPath: "/var/run", EmptyDir: &corev1.EmptyDirVolumeSource{},
				}},
			},
		}},
		{"checkpoint-var", &trainingv1alpha1.TrainTask{
			Name: "bad-ckpt-var", Namespace: nsNeg,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:      e2eTestImage,
				Roles:      []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
				Checkpoint: &trainingv1alpha1.CheckpointSpec{Dir: "/var"},
			},
		}},
		{"ssh-dotdot", &trainingv1alpha1.TrainTask{
			Name: "bad-ssh-dotdot", Namespace: nsNeg,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image: e2eTestImage,
				SSH:   &trainingv1alpha1.SSHSpec{SecretName: "s", PrivateKeyFile: "..", ServerRoles: []string{e2eRoleWorker}},
				Roles: []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
			},
		}},
		{"http-probe-long-path", &trainingv1alpha1.TrainTask{
			Name: "bad-probe-path", Namespace: nsNeg,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image: e2eTestImage,
				Roles: []trainingv1alpha1.RoleSpec{{
					Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd,
					ReadyCheck: &trainingv1alpha1.ReadyCheckSpec{
						HTTPGet: &trainingv1alpha1.HTTPGetProbeSpec{Path: "/" + strings.Repeat("a", 256), Port: 8080},
					},
				}},
			},
		}},
		{"preflight-disabled-bad-timeout", &trainingv1alpha1.TrainTask{
			Name: "bad-pf-dis", Namespace: nsNeg,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:     e2eTestImage,
				Preflight: &trainingv1alpha1.PreflightSpec{Disabled: true, TimeoutSeconds: 5},
				Roles:     []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
			},
		}},
		{"emptydir-mem-no-limit", &trainingv1alpha1.TrainTask{
			Name: "bad-ed-mem", Namespace: nsNeg,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image: e2eTestImage,
				Roles: []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
				Volumes: []trainingv1alpha1.TrainTaskVolume{{
					Name: "mem", MountPath: "/scratch",
					EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
				}},
			},
		}},
	}
	for _, tc := range negCases {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			if err := e2eClient.Create(ctx, tc.tk); err == nil {
				t.Fatalf("expected invalid TrainTask %s to be rejected", tc.name)
			}
		})
	}

	// --- B. Tightened --auto-ssh-secret=false allows suspend=true & terminating updates ---
	legacySpec := e2eSingleRoleSpec(1, e2eTestCmd, nil)
	legacySpec.SSH = &trainingv1alpha1.SSHSpec{ServerRoles: []string{e2eRoleWorker}}
	legacyTk := &trainingv1alpha1.TrainTask{
		Name: "legacy-auto-ssh-task", Namespace: nsNeg,
		Finalizers: []string{ttHoldFinalizer},
		Spec:       legacySpec,
	}
	if err := e2eClient.Create(ctx, legacyTk); err != nil {
		t.Fatalf("create legacy auto-ssh task under permissive policy: %v", err)
	}
	_ = waitJobSet(t, nsNeg, roundName(legacyTk, 1, 1))
	mgrPerm.stopGraceful(t)

	// Restart with --auto-ssh-secret=false + live TLS webhook.
	mgrStrict := startManager(t, managerOpts{
		watchNamespaces:  []string{nsNeg},
		enableWebhook:    true,
		webhookNamespace: nsNeg,
		autoSSHSecret:    new(false),
	})
	// 1. Frozen mutation alongside suspend=true is STILL denied.
	curLeg := getTask(t, nsNeg, legacyTk.Name)
	badUpd := curLeg.DeepCopy()
	badUpd.Spec.Suspend = true
	badUpd.Spec.Image = "other:v2"
	if err := e2eClient.Update(ctx, badUpd); err == nil {
		t.Fatal("expected suspend=true + frozen field mutation to be DENIED")
	}
	// 2. Pure suspend=true SUCCEEDS and cleans up child JobSet.
	origLeg := curLeg.DeepCopy()
	curLeg.Spec.Suspend = true
	if err := e2eClient.Patch(ctx, curLeg, client.MergeFrom(origLeg)); err != nil {
		t.Fatalf("pure suspend=true under tightened policy must succeed: %v", err)
	}
	waitTaskPhase(t, nsNeg, legacyTk.Name, trainingv1alpha1.PhaseStopped)
	assertNoTaskJobSets(t, nsNeg, legacyTk.Name)

	// 3. Deletion + finalizer removal while DeletionTimestamp != nil SUCCEEDS under tightened policy.
	if err := e2eClient.Delete(ctx, curLeg); err != nil {
		t.Fatalf("delete legacy task: %v", err)
	}
	waitFor(t, "legacy task finalizer stripped under tightened webhook", func() (bool, error) {
		var live trainingv1alpha1.TrainTask
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: nsNeg, Name: legacyTk.Name}, &live); err != nil {
			return apierrors.IsNotFound(err), nil
		}
		orig := live.DeepCopy()
		live.Finalizers = nil
		if err := e2eClient.Patch(ctx, &live, client.MergeFrom(orig)); err != nil {
			return false, err
		}
		return true, nil
	})
	mgrStrict.stopGraceful(t)

	// --- C. MaxRuntimeSeconds under SpecValid=False, Budgets, Foreign Collision & Preflight Anti-Poisoning ---
	nsRes := newTestNamespace(t, "tt-hard-res")
	deleteCR := 1
	_ = startManager(t, managerOpts{
		watchNamespaces:         []string{nsRes},
		enableWebhook:           false, // defense-in-depth mode
		runtimeImage:            enhTestImage,
		autoSSHSecret:           new(false),
		deleteFinishedAfterSecs: &deleteCR,
		extraArgs:               []string{"--preflight-settle-seconds=1"},
	})

	// 1. MaxRuntimeSeconds enforced even after rejected rerun flips SpecValid=False.
	tkMaxRT := &trainingv1alpha1.TrainTask{
		Name: "maxrt-specinvalid", Namespace: nsRes,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				MaxRuntimeSeconds: new(int64(120)),
			},
		},
	}
	if err := e2eClient.Create(ctx, tkMaxRT); err != nil {
		t.Fatal(err)
	}
	mrR1 := roundName(tkMaxRT, 1, 1)
	jsMR := waitJobSet(t, nsRes, mrR1)
	// Start pod backdated 119s so MaxRuntimeSeconds=120 expires in ~1s.
	upsertWorkerPod(t, podSpecInput{
		ns: nsRes, taskName: tkMaxRT.Name, roundName: mrR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: jsMR.UID,
		status: runningReadyPodStatus(time.Now().Add(-118 * time.Second)),
	})
	waitTaskPhase(t, nsRes, tkMaxRT.Name, trainingv1alpha1.PhaseRunning)
	// Backdate SegmentStartedAt so MaxRuntimeSeconds=120 expires in ~1s even after rerun rejection.
	curMR := getTask(t, nsRes, tkMaxRT.Name)
	origMRStatus := curMR.DeepCopy()
	backdated := metav1.NewTime(time.Now().Add(-119 * time.Second))
	curMR.Status.SegmentStartedAt = &backdated
	if err := e2eClient.Status().Patch(ctx, curMR, client.MergeFrom(origMRStatus)); err != nil {
		t.Fatalf("backdate SegmentStartedAt: %v", err)
	}
	// Submit an invalid runID=2 rerun (auto-SSH without secretName while disabled) -> SpecValid=False while run 1 stays active.
	curMR = getTask(t, nsRes, tkMaxRT.Name)
	origMR := curMR.DeepCopy()
	curMR.Spec.RunID = 2
	curMR.Spec.SSH = &trainingv1alpha1.SSHSpec{ServerRoles: []string{e2eRoleWorker}}
	if err := e2eClient.Patch(ctx, curMR, client.MergeFrom(origMR)); err != nil {
		t.Fatal(err)
	}
	// Active run 1 must STILL terminate via MaxRuntimeExceeded and clean up its JobSet (and CR auto-GCs after 1s).
	waitFor(t, "MaxRuntimeExceeded reached or auto-GCed under SpecValid=False", func() (bool, error) {
		var cur trainingv1alpha1.TrainTask
		err := e2eClient.Get(ctx, types.NamespacedName{Namespace: nsRes, Name: tkMaxRT.Name}, &cur)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return cur.Status.Phase == trainingv1alpha1.PhaseFailed &&
			cur.Status.Reason == trainingv1alpha1.ReasonMaxRuntimeExceeded, nil
	})
	assertNoTaskJobSets(t, nsRes, tkMaxRT.Name)

	// 2. Foreign non-TrainTask (enhancer) JobSet collision must NOT be deleted.
	tkCol := &trainingv1alpha1.TrainTask{
		Name: "col-protect", Namespace: nsRes,
		Spec: e2eSingleRoleSpec(1, e2eTestCmd, nil),
	}
	colJSName := roundName(tkCol, 1, 1)
	enhJS := &jobsetv1alpha2.JobSet{
		Name: colJSName, Namespace: nsRes,
		Labels: map[string]string{render.ManagedByLabel: "training-enhancer"},
	}
	if err := e2eClient.Create(ctx, enhJS); err != nil {
		t.Fatal(err)
	}
	enhUID := enhJS.UID
	if err := e2eClient.Create(ctx, tkCol); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1200 * time.Millisecond)
	var stillEnh jobsetv1alpha2.JobSet
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: nsRes, Name: colJSName}, &stillEnh); err != nil ||
		stillEnh.UID != enhUID {
		t.Fatalf("foreign training-enhancer JobSet was deleted or replaced on collision: err=%v uid=%s", err, stillEnh.UID)
	}

	// 3. MaxPreemptions=1 exhausted -> Interrupted(PreemptionsExhausted) + zero orphans;
	//    MaxNodeFailures=1 exhausted -> Interrupted(NodeFailuresExhausted) + zero orphans;
	//    PhaseStopped task is IMMUNE to --delete-finished-tasks-after-seconds=1.
	tkPre := &trainingv1alpha1.TrainTask{
		Name: "preempt-exhaust", Namespace: nsRes,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				MaxPreemptions: new(int32(1)),
			},
		},
	}
	if err := e2eClient.Create(ctx, tkPre); err != nil {
		t.Fatal(err)
	}
	for round := int32(1); round <= 2; round++ {
		rn := roundName(tkPre, 1, round)
		js := waitJobSet(t, nsRes, rn)
		upsertWorkerPod(t, podSpecInput{
			ns: nsRes, taskName: tkPre.Name, roundName: rn, runID: 1, round: round,
			index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
			status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
		})
		waitTaskPhase(t, nsRes, tkPre.Name, trainingv1alpha1.PhaseRunning)
		setJobSetSuspend(t, nsRes, rn, true)
	}
	waitFor(t, "MaxPreemptions exhausted (Interrupted or auto-GCed)", func() (bool, error) {
		var cur trainingv1alpha1.TrainTask
		err := e2eClient.Get(ctx, types.NamespacedName{Namespace: nsRes, Name: tkPre.Name}, &cur)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return cur.Status.Phase == trainingv1alpha1.PhaseInterrupted &&
			cur.Status.Reason == trainingv1alpha1.ReasonPreemptionsExhausted, nil
	})
	assertNoTaskJobSets(t, nsRes, tkPre.Name)

	// MaxNodeFailures=1 exhausted -> Interrupted(NodeFailuresExhausted) + zero orphans.
	nfExNode1 := createTestNode(t, "nf-ex-1")
	nfExNode2 := createTestNode(t, "nf-ex-2")
	tkNFEx := &trainingv1alpha1.TrainTask{
		Name: "nodefail-exhaust", Namespace: nsRes,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				MaxNodeFailures: new(int32(1)),
			},
		},
	}
	if err := e2eClient.Create(ctx, tkNFEx); err != nil {
		t.Fatal(err)
	}
	for round, nodeName := range []string{nfExNode1, nfExNode2} {
		rn := roundName(tkNFEx, 1, int32(round+1))
		js := waitJobSet(t, nsRes, rn)
		upsertWorkerPod(t, podSpecInput{
			ns: nsRes, taskName: tkNFEx.Name, roundName: rn, runID: 1, round: int32(round + 1),
			index: 0, nodeName: nodeName, jobSetUID: js.UID,
			status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
		})
		waitTaskPhase(t, nsRes, tkNFEx.Name, trainingv1alpha1.PhaseRunning)
		setNodeConditions(t, nodeName, []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}})
	}
	waitFor(t, "MaxNodeFailures exhausted (Interrupted or auto-GCed)", func() (bool, error) {
		var cur trainingv1alpha1.TrainTask
		err := e2eClient.Get(ctx, types.NamespacedName{Namespace: nsRes, Name: tkNFEx.Name}, &cur)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return cur.Status.Phase == trainingv1alpha1.PhaseInterrupted &&
			cur.Status.Reason == trainingv1alpha1.ReasonNodeFailuresExhausted, nil
	})
	assertNoTaskJobSets(t, nsRes, tkNFEx.Name)

	tkStopImmune := &trainingv1alpha1.TrainTask{
		Name: "stopped-gc-immune", Namespace: nsRes,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   e2eTestImage,
			Suspend: true,
			Roles:   []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
		},
	}
	if err := e2eClient.Create(ctx, tkStopImmune); err != nil {
		t.Fatal(err)
	}
	waitTaskPhase(t, nsRes, tkStopImmune.Name, trainingv1alpha1.PhaseStopped)
	time.Sleep(2200 * time.Millisecond)
	var stillStopped trainingv1alpha1.TrainTask
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: nsRes, Name: tkStopImmune.Name}, &stillStopped); err != nil {
		t.Fatalf("PhaseStopped task must NEVER be auto-GCed by DeleteFinishedTasksAfterSeconds: %v", err)
	}

	// 4. TrainTask majority preflight anti-poisoning (2/4 nodes fail -> ZERO nodes excluded)
	//    and cross-node suspects resolution (launcher blames worker:1 + spoofed node -> ONLY worker:1 excluded).
	n0 := createTestNode(t, "tt-maj0")
	n1 := createTestNode(t, "tt-maj1")
	n2 := createTestNode(t, "tt-maj2")
	n3 := createTestNode(t, "tt-maj3")
	tkMaj := &trainingv1alpha1.TrainTask{
		Name: "tt-pf-majority", Namespace: nsRes,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:     e2eTestImage,
			Preflight: &trainingv1alpha1.PreflightSpec{TimeoutSeconds: 180},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name: e2eRoleWorker, Replicas: 4, Script: e2eTestCmd, Resources: e2eRes("2", e2eMem8Gi, 1),
			}},
		},
	}
	if err := e2eClient.Create(ctx, tkMaj); err != nil {
		t.Fatal(err)
	}
	majR1 := roundName(tkMaj, 1, 1)
	jsMaj := waitJobSet(t, nsRes, majR1)
	majEnv := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Class: runtimehelper.PreflightClassHardware, Check: "gpu", ExitCode: 10, Detail: "bad driver on all nodes",
	})
	finAt := metav1.NewTime(time.Now().Add(-2 * time.Second))
	for i, n := range []string{n0, n1, n2, n3} {
		st := corev1.PodStatus{Phase: corev1.PodRunning}
		if i < 2 {
			st = corev1.PodStatus{
				Phase: corev1.PodFailed,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: render.NodeContainerName,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{ExitCode: 10, Message: majEnv, FinishedAt: finAt},
					},
				}},
			}
		}
		upsertWorkerPod(t, podSpecInput{
			ns: nsRes, taskName: tkMaj.Name, roundName: majR1, runID: 1, round: 1,
			index: i, nodeName: n, jobSetUID: jsMaj.UID, status: st,
		})
	}
	_ = waitJobSet(t, nsRes, roundName(tkMaj, 1, 2))
	majAfter := getTask(t, nsRes, tkMaj.Name)
	if len(majAfter.Status.ExcludedNodes) != 0 || majAfter.Status.NodeFailureCount != 0 {
		t.Fatalf("TrainTask majority preflight failure poisoned nodes: excluded=%v nodeFailures=%d",
			majAfter.Status.ExcludedNodes, majAfter.Status.NodeFailureCount)
	}

	// Cross-node suspects: launcher reports suspects=["worker:1", "spoofed-control-plane"].
	tkSus := &trainingv1alpha1.TrainTask{
		Name: "tt-pf-suspects", Namespace: nsRes,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Preflight: &trainingv1alpha1.PreflightSpec{
				CommandRoles: []string{"launcher"},
				Script:       "echo nccl-check",
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: e2eRoleWorker, Replicas: 4, Script: "sleep 60"},
				{
					Name: "launcher", Replicas: 1, Script: e2eTestCmd,
					DependsOn: []trainingv1alpha1.RoleDependencySpec{{Role: e2eRoleWorker, Status: trainingv1alpha1.RoleDependencyReady}},
				},
			},
		},
	}
	if err := e2eClient.Create(ctx, tkSus); err != nil {
		t.Fatal(err)
	}
	susR1 := roundName(tkSus, 1, 1)
	jsSus := waitJobSet(t, nsRes, susR1)
	for i, n := range []string{n0, n1, n2, n3} {
		upsertWorkerPod(t, podSpecInput{
			ns: nsRes, taskName: tkSus.Name, roundName: susR1, runID: 1, round: 1,
			role: e2eRoleWorker, index: i, nodeName: n, jobSetUID: jsSus.UID,
			status: runningReadyPodStatus(time.Now().Add(-3 * time.Second)),
		})
	}
	waitTaskPhase(t, nsRes, tkSus.Name, trainingv1alpha1.PhaseRunning)
	susMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Class: runtimehelper.PreflightClassComm, Check: "nccl", ExitCode: 10,
		Suspects: []string{"worker:1", "spoofed-control-plane"},
		Detail:   "worker:1 low busbw",
	})
	upsertWorkerPod(t, podSpecInput{
		ns: nsRes, taskName: tkSus.Name, roundName: susR1, runID: 1, round: 1,
		role: "launcher", index: 0, nodeName: e2eNode0, jobSetUID: jsSus.UID,
		status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 10, Message: susMsg, FinishedAt: metav1.Now()},
				},
			}},
		},
	})
	jsSusR2 := waitJobSet(t, nsRes, roundName(tkSus, 1, 2))
	assertNodeExcludedInAffinity(t, jsSusR2, n1)
	susAfter := getTask(t, nsRes, tkSus.Name)
	if !slices.Equal(susAfter.Status.ExcludedNodes, []string{n1}) {
		t.Fatalf("expected ONLY %s excluded from cross-node suspects, got %v", n1, susAfter.Status.ExcludedNodes)
	}
}
