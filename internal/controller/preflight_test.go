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
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
)

const (
	testPreflightNS    = "pf-ns"
	testPreflightImage = "pytorch/pytorch:2.5"
)

type recordedPreflightEvent struct {
	eventType   string
	reason      string
	message     string
	annotations map[string]string
}

type preflightEventRecorder struct {
	events []recordedPreflightEvent
}

func (r *preflightEventRecorder) Eventf(
	_ runtime.Object, _ runtime.Object, eventtype, reason, _ string, note string, args ...any,
) {
	r.events = append(r.events, recordedPreflightEvent{
		eventType: eventtype,
		reason:    reason,
		message:   fmt.Sprintf(note, args...),
	})
}

func (r *preflightEventRecorder) AnnotatedEventf(
	_ runtime.Object, _ runtime.Object, annotations map[string]string, eventtype, reason, _ string, note string, args ...any,
) {
	r.events = append(r.events, recordedPreflightEvent{
		eventType:   eventtype,
		reason:      reason,
		message:     fmt.Sprintf(note, args...),
		annotations: maps.Clone(annotations),
	})
}

func preflightTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	sch := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(sch)
	_ = trainingv1alpha1.AddToScheme(sch)
	_ = jobsetv1alpha2.AddToScheme(sch)
	return sch
}

func preflightFakeBuilder(t *testing.T, objs ...any) *fake.ClientBuilder {
	t.Helper()
	sch := preflightTestScheme(t)
	cb := fake.NewClientBuilder().
		WithScheme(sch).
		WithIndex(&corev1.Pod{}, PodTaskRoundIndexField, ExtractPodTaskRound).
		WithIndex(&corev1.Pod{}, PodNodeNameIndexField, ExtractPodNodeName).
		WithIndex(&jobsetv1alpha2.JobSet{}, TaskLabelIndexField, ExtractTaskLabel).
		WithIndex(&corev1.Service{}, TaskLabelIndexField, ExtractTaskLabel).
		WithIndex(&batchv1.Job{}, JobSetNameIndexField, ExtractJobSetName)
	for _, o := range objs {
		switch v := o.(type) {
		case *trainingv1alpha1.TrainTask:
			cb = cb.WithStatusSubresource(v).WithObjects(v)
		case *corev1.Pod:
			cb = cb.WithStatusSubresource(v).WithObjects(v)
		case *jobsetv1alpha2.JobSet:
			cb = cb.WithStatusSubresource(v).WithObjects(v)
		case *corev1.Node:
			cb = cb.WithStatusSubresource(v).WithObjects(v)
		}
	}
	return cb
}

func makePreflightRoundPod(
	task *trainingv1alpha1.TrainTask,
	js *jobsetv1alpha2.JobSet,
	role string,
	idx int,
	node string,
	phase corev1.PodPhase,
	started *bool,
	term *corev1.ContainerStateTerminated,
) *corev1.Pod {
	var state corev1.ContainerState
	ready := false
	if term != nil {
		state.Terminated = term
	} else if phase == corev1.PodRunning {
		state.Running = &corev1.ContainerStateRunning{StartedAt: metav1.Now()}
		ready = started == nil || *started
	}
	condStatus := corev1.ConditionFalse
	if ready {
		condStatus = corev1.ConditionTrue
	}
	return &corev1.Pod{
		Name:      fmt.Sprintf("%s-%s-0-%d-xyz", js.Name, role, idx),
		Namespace: task.Namespace,
		Labels: map[string]string{
			render.ManagedByLabel:                render.ManagedByValue,
			render.TaskLabel:                     task.Name,
			render.RunIDLabel:                    "1",
			render.RoundLabel:                    "1",
			render.RoleLabel:                     role,
			jobsetv1alpha2.JobSetUIDKey:          string(js.UID),
			batchv1.JobCompletionIndexAnnotation: fmt.Sprintf("%d", idx),
		},
		Spec: corev1.PodSpec{NodeName: node},
		Status: corev1.PodStatus{
			Phase: phase,
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodReady,
				Status: condStatus,
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:    render.NodeContainerName,
				Ready:   ready,
				Started: started,
				State:   state,
			}},
		},
	}
}

func TestPreflightStartingStepSettleWindowAndMinorityIsolation(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	task := &trainingv1alpha1.TrainTask{
		Name:       "pf-scale",
		Namespace:  testPreflightNS,
		UID:        "task-uid-1",
		Generation: 1,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: testPreflightImage,
			RunID: 1,
			Debug: &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 600},
			Preflight: &trainingv1alpha1.PreflightSpec{
				TimeoutSeconds: 180,
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: testRoleWorker, Replicas: 8, Script: testTrainCommand},
			},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:         trainingv1alpha1.PhaseStarting,
			RunID:         1,
			Round:         1,
			StartedRound:  1,
			StartingSince: timePtr(now.Add(-20 * time.Second)),
		},
	}

	opts := render.Options{RuntimeImage: "ghcr.io/scclabs/training:v0.11.2"}
	opts.Compile()
	js := render.JobSet(task, render.Round{RunID: 1, Round: 1}, opts)
	js.UID = "js-uid-1"
	js.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: trainingv1alpha1.GroupVersion.String(),
		Kind:       testTrainTaskKind,
		Name:       task.Name,
		UID:        task.UID,
		Controller: new(true),
	}}

	startedFalse := false
	pods := make([]*corev1.Pod, 0, 8)
	objs := make([]any, 0, 18)
	objs = append(objs, task, js)
	for i := range 8 {
		nodeName := fmt.Sprintf("gpu-node-%d", i)
		p := makePreflightRoundPod(
			task, js, testRoleWorker, i, nodeName, corev1.PodRunning, &startedFalse, nil,
		)
		pods = append(pods, p)
		objs = append(objs, p, gpuNode(nodeName, 8))
	}

	sch := preflightTestScheme(t)
	c := preflightFakeBuilder(t, objs...).Build()
	rec := &preflightEventRecorder{}
	r := &TrainTaskReconciler{
		Client:                  c,
		Scheme:                  sch,
		Recorder:                rec,
		Options:                 opts,
		PreflightSettleDuration: 3 * time.Second,
		Now:                     func() time.Time { return now },
		BackoffJitter:           func(d time.Duration) time.Duration { return d },
	}

	req := ctrl.Request{Namespace: testPreflightNS, Name: task.Name}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("reconcile preflight step: %v", err)
	}
	var got trainingv1alpha1.TrainTask
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testPreflightNS, Name: task.Name}, &got)
	if got.Status.StartingStep != trainingv1alpha1.StepPreflightCheck {
		t.Fatalf("StartingStep = %q, want %q", got.Status.StartingStep, trainingv1alpha1.StepPreflightCheck)
	}
	if d := r.roleStartupTimeout(&got, &got.Spec.Roles[0]); d < 180*time.Second {
		t.Fatalf("roleStartupTimeout = %v, want >= 180s", d)
	}

	// 1 of 8 pods fails built-in GPU preflight at T+0; at T+1s controller must hold in settle window.
	failMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Class:    runtimehelper.PreflightClassHardware,
		Check:    "gpu",
		ExitCode: 1,
		Detail:   "expected >=8 healthy GPUs, nvidia-smi found 7",
	})
	pods[3].Status.Phase = corev1.PodFailed
	pods[3].Status.ContainerStatuses[0].State = corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{
			ExitCode:   1,
			Message:    failMsg,
			FinishedAt: metav1.NewTime(now),
		},
	}
	_ = c.Status().Update(context.Background(), pods[3])

	now = now.Add(time.Second)
	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("reconcile during settle window: %v", err)
	}
	if res.RequeueAfter <= 0 || res.RequeueAfter > 3*time.Second {
		t.Fatalf("expected settle requeue in (0, 3s], got %v", res.RequeueAfter)
	}
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testPreflightNS, Name: task.Name}, &got)
	if got.Status.Phase != trainingv1alpha1.PhaseStarting || len(got.Status.ExcludedNodes) != 0 {
		t.Fatalf("must not isolate before settle window expires: phase=%s excluded=%v", got.Status.Phase, got.Status.ExcludedNodes)
	}

	// After settle window expires (T+4s), minority node gpu-node-3 is isolated under NodeFailure budget.
	now = now.Add(3 * time.Second)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("reconcile after settle window: %v", err)
	}
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: testPreflightNS, Name: task.Name}, &got)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Reason != trainingv1alpha1.ReasonNodeFailure {
		t.Fatalf("expected Recovering(NodeFailure), got phase=%s reason=%s", got.Status.Phase, got.Status.Reason)
	}
	if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("expected NodeFailureCount=1 RestartCount=0, got node=%d restart=%d", got.Status.NodeFailureCount, got.Status.RestartCount)
	}
	if got.Status.MeteredSeconds != 0 {
		t.Fatalf("failed preflight round must not charge meteredSeconds, got %d", got.Status.MeteredSeconds)
	}
	if !slices.Equal(got.Status.ExcludedNodes, []string{"gpu-node-3"}) {
		t.Fatalf("expected excludedNodes=[gpu-node-3], got %v", got.Status.ExcludedNodes)
	}
	foundSuspected := false
	for _, ev := range rec.events {
		if ev.reason == testSuspectedNodeFaultReason &&
			ev.annotations[EvidenceSourceAnnotation] == EvidenceSourceTenantPod &&
			strings.Contains(ev.message, "node=gpu-node-3") &&
			strings.Contains(ev.message, "reason=PreflightHardwareFault") {
			foundSuspected = true
		}
	}
	if !foundSuspected {
		t.Fatalf("expected SuspectedNodeFault(PreflightHardwareFault, tenant-pod) for gpu-node-3, got events: %+v", rec.events)
	}
}

func TestPreflightMajorityProtectionCrossNodeSuspectsAndFailFast(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	opts := render.Options{RuntimeImage: "ghcr.io/scclabs/training:v0.11.2"}
	opts.Compile()

	t.Run("majority failure protects healthy nodes", func(t *testing.T) {
		task := &trainingv1alpha1.TrainTask{
			Name: "pf-maj", Namespace: testPreflightNS, UID: "uid-maj", Generation: 1,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:     testPreflightImage,
				RunID:     1,
				Preflight: &trainingv1alpha1.PreflightSpec{TimeoutSeconds: 60},
				Roles:     []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 8, Script: testTrainCommand}},
			},
			Status: trainingv1alpha1.TrainTaskStatus{
				Phase: trainingv1alpha1.PhaseStarting, RunID: 1, Round: 1, StartedRound: 1,
				StartingSince: timePtr(now.Add(-10 * time.Second)),
			},
		}
		js := render.JobSet(task, render.Round{RunID: 1, Round: 1}, opts)
		js.UID = "js-maj"
		js.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: trainingv1alpha1.GroupVersion.String(), Kind: testTrainTaskKind,
			Name: task.Name, UID: task.UID, Controller: new(true),
		}}
		failMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
			Class: runtimehelper.PreflightClassComm, Check: "nccl", ExitCode: 1, Detail: "busbw 100GB/s < threshold 999GB/s",
		})
		sch := preflightTestScheme(t)
		objs := make([]any, 0, 10)
		objs = append(objs, task, js)
		// 3 of 8 pods fail (> maxIsolate = 8/4 = 2) -> must NOT exclude any node.
		for i := range 8 {
			var term *corev1.ContainerStateTerminated
			phase := corev1.PodRunning
			if i < 3 {
				phase = corev1.PodFailed
				term = &corev1.ContainerStateTerminated{ExitCode: 1, Message: failMsg, FinishedAt: metav1.NewTime(now)}
			}
			objs = append(objs, makePreflightRoundPod(task, js, testRoleWorker, i, fmt.Sprintf("node-%d", i), phase, nil, term))
		}
		c := preflightFakeBuilder(t, objs...).Build()
		rec := &preflightEventRecorder{}
		r := &TrainTaskReconciler{
			Client: c, Scheme: sch, Recorder: rec, Options: opts,
			PreflightSettleDuration: 3 * time.Second,
			Now:                     func() time.Time { return now },
			BackoffJitter:           func(d time.Duration) time.Duration { return d },
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Namespace: testPreflightNS, Name: task.Name}); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		var got trainingv1alpha1.TrainTask
		_ = c.Get(context.Background(), types.NamespacedName{Namespace: testPreflightNS, Name: task.Name}, &got)
		if got.Status.Reason != trainingv1alpha1.ReasonPreflightFailed || len(got.Status.ExcludedNodes) != 0 ||
			got.Status.NodeFailureCount != 0 || got.Status.RestartCount != 1 {
			t.Fatalf("expected majority PreflightFailed with zero exclusions, got reason=%s excluded=%v nodeFails=%d restarts=%d",
				got.Status.Reason, got.Status.ExcludedNodes, got.Status.NodeFailureCount, got.Status.RestartCount)
		}
		for _, ev := range rec.events {
			if ev.reason == testSuspectedNodeFaultReason {
				t.Fatalf("must not emit SuspectedNodeFault on majority preflight failure: %+v", ev)
			}
		}
	})

	t.Run("cross-node suspects map only round pods and drop spoofed nodes", func(t *testing.T) {
		task := &trainingv1alpha1.TrainTask{
			Name: "pf-mpi-x", Namespace: testPreflightNS, UID: "uid-mpi", Generation: 1,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image: testPreflightImage,
				RunID: 1,
				Preflight: &trainingv1alpha1.PreflightSpec{
					Roles:        []string{testRoleWorker},
					CommandRoles: []string{"launcher"},
					Script:       "mpirun ./nccl",
				},
				Roles: []trainingv1alpha1.RoleSpec{
					{Name: testRoleWorker, Replicas: 4, Script: "sleep infinity"},
					{
						Name:      "launcher",
						Replicas:  1,
						DependsOn: []trainingv1alpha1.RoleDependencySpec{{Role: testRoleWorker, Status: trainingv1alpha1.RoleDependencyReady}},
						Script:    "mpirun ./train",
					},
				},
			},
			Status: trainingv1alpha1.TrainTaskStatus{
				Phase: trainingv1alpha1.PhaseRunning, RunID: 1, Round: 1, StartedRound: 1,
			},
		}
		js := render.JobSet(task, render.Round{RunID: 1, Round: 1}, opts)
		js.UID = "js-mpi"
		js.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: trainingv1alpha1.GroupVersion.String(), Kind: testTrainTaskKind,
			Name: task.Name, UID: task.UID, Controller: new(true),
		}}
		failMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
			Class:    runtimehelper.PreflightClassComm,
			Check:    "nccl-allreduce",
			ExitCode: 1,
			Suspects: []string{"worker:2", "control-plane-spoofed-node"},
			Detail:   "worker:2 degraded busbw 40GB/s",
		})
		sch := preflightTestScheme(t)
		objs := make([]any, 0, 7)
		objs = append(objs, task, js)
		startedTrue := true
		for i := range 4 {
			objs = append(objs, makePreflightRoundPod(task, js, testRoleWorker, i, fmt.Sprintf("gpu-w-%d", i), corev1.PodRunning, &startedTrue, nil))
		}
		objs = append(objs, makePreflightRoundPod(task, js, "launcher", 0, "cpu-launcher-0", corev1.PodFailed, nil,
			&corev1.ContainerStateTerminated{ExitCode: 1, Message: failMsg, FinishedAt: metav1.NewTime(now)}))
		c := preflightFakeBuilder(t, objs...).Build()
		rec := &preflightEventRecorder{}
		r := &TrainTaskReconciler{
			Client: c, Scheme: sch, Recorder: rec, Options: opts,
			PreflightSettleDuration: 3 * time.Second,
			Now:                     func() time.Time { return now },
			BackoffJitter:           func(d time.Duration) time.Duration { return d },
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Namespace: testPreflightNS, Name: task.Name}); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		var got trainingv1alpha1.TrainTask
		_ = c.Get(context.Background(), types.NamespacedName{Namespace: testPreflightNS, Name: task.Name}, &got)
		if got.Status.Reason != trainingv1alpha1.ReasonNodeFailure || !slices.Equal(got.Status.ExcludedNodes, []string{"gpu-w-2"}) {
			t.Fatalf("expected only gpu-w-2 excluded (spoofed node ignored), got reason=%s excluded=%v", got.Status.Reason, got.Status.ExcludedNodes)
		}
		foundComm := false
		for _, ev := range rec.events {
			if ev.reason == testSuspectedNodeFaultReason &&
				strings.Contains(ev.message, "node=gpu-w-2") &&
				strings.Contains(ev.message, "reason=PreflightCommFault") {
				foundComm = true
			}
			if strings.Contains(ev.message, "control-plane-spoofed-node") {
				t.Fatalf("spoofed node leaked into event: %+v", ev)
			}
		}
		if !foundComm {
			t.Fatalf("expected SuspectedNodeFault(PreflightCommFault) for gpu-w-2, got: %+v", rec.events)
		}
	})

	t.Run("FailFast policy fails immediately without retrying", func(t *testing.T) {
		task := &trainingv1alpha1.TrainTask{
			Name: "pf-ff", Namespace: testPreflightNS, UID: "uid-ff", Generation: 1,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image: testPreflightImage,
				RunID: 1,
				Preflight: &trainingv1alpha1.PreflightSpec{
					FailurePolicy: trainingv1alpha1.PreflightFailurePolicyFailFast,
				},
				Roles: []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 1, Script: testTrainCommand}},
			},
			Status: trainingv1alpha1.TrainTaskStatus{
				Phase: trainingv1alpha1.PhaseStarting, RunID: 1, Round: 1, StartedRound: 1,
				StartingSince: timePtr(now.Add(-10 * time.Second)),
			},
		}
		js := render.JobSet(task, render.Round{RunID: 1, Round: 1}, opts)
		js.UID = "js-ff"
		js.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: trainingv1alpha1.GroupVersion.String(), Kind: testTrainTaskKind,
			Name: task.Name, UID: task.UID, Controller: new(true),
		}}
		failMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
			Class: runtimehelper.PreflightClassHardware, Check: "gpu", ExitCode: 1, Detail: "gpu missing",
		})
		sch := preflightTestScheme(t)
		c := preflightFakeBuilder(t,
			task, js,
			makePreflightRoundPod(task, js, testRoleWorker, 0, "gpu-ff-0", corev1.PodFailed, nil,
				&corev1.ContainerStateTerminated{ExitCode: 1, Message: failMsg, FinishedAt: metav1.NewTime(now)}),
		).Build()
		rec := &preflightEventRecorder{}
		r := &TrainTaskReconciler{
			Client: c, Scheme: sch, Recorder: rec, Options: opts,
			Now:           func() time.Time { return now },
			BackoffJitter: func(d time.Duration) time.Duration { return d },
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Namespace: testPreflightNS, Name: task.Name}); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		var got trainingv1alpha1.TrainTask
		_ = c.Get(context.Background(), types.NamespacedName{Namespace: testPreflightNS, Name: task.Name}, &got)
		if got.Status.Phase != trainingv1alpha1.PhaseFailed || got.Status.Reason != trainingv1alpha1.ReasonPreflightFailed {
			t.Fatalf("expected terminal Failed(PreflightFailed), got phase=%s reason=%s", got.Status.Phase, got.Status.Reason)
		}
	})
}
