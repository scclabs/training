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
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

func TestForeignExternalJobSetIsNotDeletedOnNameCollision(t *testing.T) {
	tk := task("collide-job", 1, 0)
	tk.UID = types.UID("tt-new-uid")
	tk.Status.Phase = trainingv1alpha1.PhaseQueued
	tk.Status.RunID = 1
	tk.Status.Round = 1

	// An external JobSet (not owned by a predecessor TrainTask) collides with collide-job-r1-1.
	foreignJS := &jobsetv1alpha2.JobSet{
		Name:      render.JobSetName(tk, render.Round{RunID: 1, Round: 1}),
		Namespace: tk.Namespace,
		Labels:    map[string]string{render.ManagedByLabel: "training-enhancer"},
	}

	r, c := newReconciler(t, tk, foreignJS)
	res := reconcileOnce(t, r, tk.Name)
	if res.RequeueAfter == 0 {
		t.Fatal("expected collision reconcile to requeue without deleting foreign JobSet")
	}

	var stillThere jobsetv1alpha2.JobSet
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: foreignJS.Namespace, Name: foreignJS.Name,
	}, &stillThere); err != nil {
		t.Fatalf("foreign non-TrainTask JobSet must NOT be deleted: %v", err)
	}

	// Sibling TrainTask-owned JobSet (different TrainTask name) must also NOT be deleted.
	siblingJS := &jobsetv1alpha2.JobSet{
		Name:      render.JobSetName(tk, render.Round{RunID: 1, Round: 1}),
		Namespace: tk.Namespace,
		Labels:    map[string]string{render.ManagedByLabel: render.ManagedByValue},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: trainingv1alpha1.GroupVersion.String(),
			Kind:       testTrainTaskKind,
			Name:       "other-sibling-task",
			UID:        types.UID("sibling-uid"),
			Controller: new(true),
		}},
	}
	r2, c2 := newReconciler(t, tk, siblingJS)
	if res2 := reconcileOnce(t, r2, tk.Name); res2.RequeueAfter == 0 {
		t.Fatal("expected sibling collision reconcile to requeue without deleting sibling JobSet")
	}
	if err := c2.Get(context.Background(), types.NamespacedName{
		Namespace: siblingJS.Namespace, Name: siblingJS.Name,
	}, &stillThere); err != nil {
		t.Fatalf("sibling TrainTask JobSet must NOT be deleted: %v", err)
	}
}

func TestSuccessPolicySatisfiedBeatsNonTargetPodSIGTERM(t *testing.T) {
	tk := task("mpi-sp", 1, 0)
	const driverRole = "driver"
	tk.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{Name: driverRole, Replicas: 1, Command: []string{"mpirun"}},
		{Name: testRoleWorker, Replicas: 1, Command: []string{"sleep", "infinity"}},
	}
	tk.Spec.SuccessPolicy = &trainingv1alpha1.SuccessPolicySpec{
		Operator:    trainingv1alpha1.SuccessPolicyOperatorAll,
		TargetRoles: []string{driverRole},
	}
	tk.Status.Phase = trainingv1alpha1.PhaseRunning
	tk.Status.RunID = 1
	tk.Status.Round = 1
	tk.Status.StartedRound = 1

	launcherPod := workerPod(tk.Name, 1, "gn-1")
	launcherPod.Name = "mpi-sp-driver-0-0"
	launcherPod.Labels[render.RoleLabel] = driverRole
	launcherPod.Status.Phase = corev1.PodSucceeded

	// JobSet sent SIGTERM (exit 143) to worker pod while completing.
	workerP := workerPod(tk.Name, 1, "gn-2")
	workerP.Name = "mpi-sp-worker-0-0"
	workerP.Labels[render.RoleLabel] = testRoleWorker
	workerP.Status.Phase = corev1.PodFailed
	workerP.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: render.NodeContainerName,
		State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 143},
		},
	}}

	r, _ := newReconciler(t, tk, gpuNode("gn-1", 8), gpuNode("gn-2", 8))
	reason, _ := r.detectWorkerFailure(context.Background(), tk, render.Round{RunID: 1, Round: 1},
		[]*corev1.Pod{launcherPod, workerP}, fixedNow, &roundMetricDelta{})
	if reason != "" {
		t.Fatalf("expected empty failure reason once SuccessPolicy is satisfied, got %q", reason)
	}
}

func TestPhaseStartingTransitionsWhenPeerAlreadySucceeded(t *testing.T) {
	tk := task("fast-peer", 2, 0)
	tk.Status.Phase = trainingv1alpha1.PhaseStarting
	tk.Status.RunID = 1
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tk.Status.StartingSince = timePtr(fixedNow.Add(-10 * time.Second))

	js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
	js.UID = types.UID("js-fast-peer")

	p0 := workerPod(tk.Name, 1, "gn-1")
	p0.Name = "fast-peer-worker-0-0"
	p0.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
	p0.Status.Phase = corev1.PodSucceeded

	p1 := workerPod(tk.Name, 1, "gn-2")
	p1.Name = "fast-peer-worker-0-1"
	p1.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
	p1.Annotations = map[string]string{"batch.kubernetes.io/job-completion-index": "1"}
	p1.Status.Phase = corev1.PodRunning
	p1.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}

	r, c := newReconciler(t, tk, js, p0, p1, gpuNode("gn-1", 8), gpuNode("gn-2", 8))
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRunning {
		t.Fatalf("expected Starting -> Running when one replica already Succeeded and sibling is Ready, got %s", got.Status.Phase)
	}
}

func TestDebugHoldingGraceInPhaseRunningAndSelfHealWhenReady(t *testing.T) {
	tk := task("dbg-grace", 1, 0)
	tk.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
	tk.Status.Phase = trainingv1alpha1.PhaseRunning
	tk.Status.RunID = 1
	tk.Status.Round = 1
	tk.Status.StartedRound = 1

	// Newly started pod (1s ago) in PhaseRunning must NOT immediately enter DebugHolding.
	freshPod := workerPod(tk.Name, 1, "gn-1")
	freshPod.Status.Phase = corev1.PodRunning
	freshPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	freshPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:    render.NodeContainerName,
		Ready:   false,
		Started: new(true),
		State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(fixedNow.Add(-1 * time.Second))}},
	}}
	if holdPod, wait := detectDebugHoldPod(tk, []*corev1.Pod{freshPod}, fixedNow); holdPod != nil || wait <= 0 {
		t.Fatalf("expected grace wait for newly started pod in PhaseRunning, got holdPod=%v wait=%v", holdPod, wait)
	}

	// If DebugHolding was entered transiently and pod recovers to Ready=true, self-heal back to PhaseRunning.
	tk.Status.Phase = trainingv1alpha1.PhaseDebugHolding
	tk.Status.DebugHoldUntil = timePtr(fixedNow.Add(5 * time.Minute))
	js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
	js.UID = types.UID("js-dbg-heal")
	readyPod := workerPod(tk.Name, 1, "gn-1")
	readyPod.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
	readyPod.Status.Phase = corev1.PodRunning
	readyPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	readyPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:    render.NodeContainerName,
		Ready:   true,
		Started: new(true),
		State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(fixedNow.Add(-10 * time.Second))}},
	}}
	r, c := newReconciler(t, tk, js, readyPod, gpuNode("gn-1", 8))
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRunning || got.Status.DebugHoldUntil != nil {
		t.Fatalf("expected DebugHolding to self-heal back to Running when pod is Ready, got phase=%s until=%v",
			got.Status.Phase, got.Status.DebugHoldUntil)
	}
}

func TestTrackerConcurrentAccessAndKueueForbiddenAnnotationChange(t *testing.T) {
	r := &TrainTaskReconciler{
		UnhealthyNodeConditions: []NodeConditionRule{{Type: "GPUHealthy", UnhealthyStatus: corev1.ConditionFalse}},
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			tr := r.tracker()
			_ = tr.ClassifyNode(gpuNode("gn-race", 8))
		})
	}
	wg.Wait()

	// Removing a forbidden kueue.x-k8s.io/* annotation must trigger predicate re-evaluation.
	oldAnn := map[string]string{"kueue.x-k8s.io/parent-workload": "bad"}
	newAnn := map[string]string{}
	if !kueueAnnotationsChanged(oldAnn, newAnn) {
		t.Fatal("expected kueueAnnotationsChanged to detect removal of forbidden kueue.x-k8s.io/* annotation")
	}
}

func TestControllerDeepReviewRegressions(t *testing.T) {
	// 1. Setting spec.suspend=true on an already Succeeded task must NOT overwrite PhaseSucceeded.
	tkSucc := task("succ-susp", 1, 0)
	tkSucc.Spec.Suspend = true
	tkSucc.Status.Phase = trainingv1alpha1.PhaseSucceeded
	tkSucc.Status.Reason = trainingv1alpha1.ReasonSucceeded
	tkSucc.Status.RunID = 1
	tkSucc.Status.Round = 1
	r1, c1 := newReconciler(t, tkSucc)
	reconcileOnce(t, r1, tkSucc.Name)
	got1 := getTask(t, c1, tkSucc.Name)
	if got1.Status.Phase != trainingv1alpha1.PhaseSucceeded {
		t.Fatalf("suspend=true on Succeeded task overwrote phase to %q", got1.Status.Phase)
	}

	// 2. PhaseStarting proactively detects unhealthy Node and fails over to Recovering/NodeFailure.
	tkStart := task("start-bad-node", 1, 0)
	tkStart.Status.Phase = trainingv1alpha1.PhaseStarting
	tkStart.Status.RunID = 1
	tkStart.Status.Round = 1
	tkStart.Status.StartedRound = 1
	tkStart.Status.StartingSince = timePtr(fixedNow.Add(-10 * time.Second))
	jsStart := render.JobSet(tkStart, render.Round{RunID: 1, Round: 1}, render.Options{})
	jsStart.UID = types.UID("js-start-bad")
	pStart := workerPod(tkStart.Name, 1, "gn-bad")
	pStart.Labels[jobsetv1alpha2.JobSetUIDKey] = string(jsStart.UID)
	pStart.Status.Phase = corev1.PodPending
	badNode := gpuNode("gn-bad", 8)
	badNode.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
	r2, c2 := newReconciler(t, tkStart, jsStart, pStart, badNode)
	reconcileOnce(t, r2, tkStart.Name)
	got2 := getTask(t, c2, tkStart.Name)
	if got2.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
		t.Fatalf("PhaseStarting unhealthy node: reason=%q, want NodeFailure", got2.Status.Reason)
	}

	// 3. podIsNewer breaks same-second CreationTimestamp ties by preferring non-PodFailed replacement.
	ts := metav1.NewTime(fixedNow)
	failedAttempt := &corev1.Pod{
		Name: "pod-z", UID: "z", CreationTimestamp: ts,
		Status: corev1.PodStatus{Phase: corev1.PodFailed},
	}
	liveReplacement := &corev1.Pod{
		Name: "pod-a", UID: "a", CreationTimestamp: ts,
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if !podIsNewer(liveReplacement, failedAttempt) || podIsNewer(failedAttempt, liveReplacement) {
		t.Fatal("podIsNewer must prefer live replacement over same-second PodFailed attempt")
	}

	// 4. pruneExcludedNodes keeps auto-excluded entries bounded O(1).
	tkPrune := task("prune-excl", 1, 0)
	tkPrune.Spec.ExcludedNodes = []string{"pinned-1"}
	for i := range maxAutoExcludedNodes + 10 {
		tkPrune.Status.ExcludedNodes = append(tkPrune.Status.ExcludedNodes, "auto-"+string(rune('a'+i%26))+string(rune('0'+i/26)))
	}
	tkPrune.Status.ExcludedNodes = append(tkPrune.Status.ExcludedNodes, "pinned-1")
	r1.pruneExcludedNodes(tkPrune)
	if len(tkPrune.Status.ExcludedNodes) > maxAutoExcludedNodes+1 {
		t.Fatalf("pruneExcludedNodes failed to bound excludedNodes: len=%d", len(tkPrune.Status.ExcludedNodes))
	}

	// 5. Debug releaseToken set outside DebugHolding updates ObservedDebugReleaseToken so a future
	// DebugHolding round is not prematurely aborted by a stale token.
	tkDbgTok := task("dbg-tok-sync", 1, 0)
	tkDbgTok.Spec.Debug = &trainingv1alpha1.DebugSpec{
		RetainOnFailureSeconds: 300,
		ReleaseToken:           "pre-set-tok",
	}
	tkDbgTok.Status.Phase = trainingv1alpha1.PhaseQueued
	tkDbgTok.Status.RunID = 1
	tkDbgTok.Status.Round = 1
	rDbg, cDbg := newReconciler(t, tkDbgTok)
	reconcileOnce(t, rDbg, tkDbgTok.Name)
	if got := getTask(t, cDbg, tkDbgTok.Name); got.Status.ObservedDebugReleaseToken != "pre-set-tok" {
		t.Fatalf("ObservedDebugReleaseToken = %q, want pre-set-tok", got.Status.ObservedDebugReleaseToken)
	}

	// 6. In PhaseRunning, peer hardware/exit failure (detectWorkerFailure) takes priority over
	// entering DebugHolding on another pod, isolating the faulty node immediately.
	tkPeer := task("dbg-peer-xid", 2, 1)
	tkPeer.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
	tkPeer.Status.Phase = trainingv1alpha1.PhaseRunning
	tkPeer.Status.RunID = 1
	tkPeer.Status.Round = 1
	tkPeer.Status.StartedRound = 1
	jsPeer := render.JobSet(tkPeer, render.Round{RunID: 1, Round: 1}, render.Options{})
	jsPeer.UID = types.UID("js-peer-xid")
	holdP := workerPod(tkPeer.Name, 1, "gn-good")
	holdP.Name = "dbg-peer-xid-worker-0-0"
	holdP.Labels[jobsetv1alpha2.JobSetUIDKey] = string(jsPeer.UID)
	holdP.Annotations = map[string]string{render.DebugHoldAnnotation: "true"}
	holdP.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionFalse,
			LastTransitionTime: metav1.NewTime(fixedNow.Add(-10 * time.Second)),
		}},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: render.NodeContainerName, Ready: false, Started: new(true),
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{
				StartedAt: metav1.NewTime(fixedNow.Add(-20 * time.Second)),
			}},
		}},
	}
	failP := workerPod(tkPeer.Name, 1, "gn-xid")
	failP.Name = "dbg-peer-xid-worker-0-1"
	failP.Labels[jobsetv1alpha2.JobSetUIDKey] = string(jsPeer.UID)
	failP.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: render.NodeContainerName,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode:   1,
				Message:    "NVRM: Xid (PCI:0000:00:04): 79, GPU has fallen off the bus",
				FinishedAt: metav1.NewTime(fixedNow.Add(-5 * time.Second)),
			}},
		}},
	}
	rPeer, cPeer := newReconciler(t, tkPeer, jsPeer, holdP, failP, gpuNode("gn-good", 8), gpuNode("gn-xid", 8))
	reconcileOnce(t, rPeer, tkPeer.Name)
	gotPeer := getTask(t, cPeer, tkPeer.Name)
	if gotPeer.Status.Phase == trainingv1alpha1.PhaseDebugHolding || gotPeer.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
		t.Fatalf("expected peer Xid failure to enter Recovering(NodeFailure), got phase=%s reason=%s",
			gotPeer.Status.Phase, gotPeer.Status.Reason)
	}

	// 7. updateStartingStep inspects InitContainerStatuses and skips PodInitializing on main container.
	tkStep := task("init-step", 1, 0)
	initPullPod := &corev1.Pod{
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name: "training-bootstrap",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
					Reason: "ImagePullBackOff",
				}},
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
					Reason: "PodInitializing",
				}},
			}},
		},
	}
	r1.updateStartingStep(tkStep, []*corev1.Pod{initPullPod})
	if tkStep.Status.StartingStep != trainingv1alpha1.StepPullingImage {
		t.Fatalf("updateStartingStep = %q, want %q", tkStep.Status.StartingStep, trainingv1alpha1.StepPullingImage)
	}
}
