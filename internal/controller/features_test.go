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
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/adapters/nodehealth"
	"github.com/scclabs/training/internal/render"
)

type fakeLogTimestampReader struct {
	timestamps map[string]time.Time
	err        error
}

func (f *fakeLogTimestampReader) LastLogTimestamp(_ context.Context, _, podName, _ string) (time.Time, bool, error) {
	if f.err != nil {
		return time.Time{}, false, f.err
	}
	ts, ok := f.timestamps[podName]
	return ts, ok, nil
}

const (
	testJobCompletionIndexAnn = "batch.kubernetes.io/job-completion-index"
	testIsoJobName            = "iso-job"
	testFailFastGroupName     = "exp-ff"
	testFeatureBusybox        = "busybox:1.36"
	testFeatureEchoCmd        = "echo hi"
)

func TestStallDetectionLogic(t *testing.T) {
	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	segStart := metav1.NewTime(base)
	task := &trainingv1alpha1.TrainTask{
		Name: "stall-job", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			RunID:   1,
			Workers: 2,
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				StallDetection: &trainingv1alpha1.StallDetectionSpec{
					Enabled:              true,
					LogInactivitySeconds: 120,
				},
			},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:            trainingv1alpha1.PhaseRunning,
			Round:            1,
			SegmentStartedAt: &segStart,
		},
	}
	const (
		pod0 = "stall-pod-0"
		pod1 = "stall-pod-1"
	)
	pods := []corev1.Pod{
		{Name: pod0, Annotations: map[string]string{testJobCompletionIndexAnn: "0"}},
		{Name: pod1, Annotations: map[string]string{testJobCompletionIndexAnn: "1"}},
	}

	// 1. Peer worker active prevents false positive even when rank-0 is quiet.
	r := &TrainTaskReconciler{
		LogTimestampReader: &fakeLogTimestampReader{
			timestamps: map[string]time.Time{
				pod0: base.Add(10 * time.Second),
				pod1: base.Add(170 * time.Second),
			},
		},
	}
	out := r.evaluateStall(context.Background(), task, pods, base.Add(180*time.Second))
	if out.detected || out.requeueAfter <= 0 {
		t.Fatalf("expected peer activity to prevent stall, got detected=%v requeue=%v", out.detected, out.requeueAfter)
	}

	// 2. Both workers silent past threshold triggers stall detection.
	r2 := &TrainTaskReconciler{
		LogTimestampReader: &fakeLogTimestampReader{
			timestamps: map[string]time.Time{
				pod0: base.Add(10 * time.Second),
				pod1: base.Add(20 * time.Second),
			},
		},
	}
	out2 := r2.evaluateStall(context.Background(), task, pods, base.Add(200*time.Second))
	if !out2.detected || out2.reason != trainingv1alpha1.ReasonStallDetected || out2.summary == "" {
		t.Fatalf("expected stall detection to trigger, got detected=%v reason=%q summary=%q", out2.detected, out2.reason, out2.summary)
	}
}

func TestGPUIdleGovernanceAndPrometheusReader(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"value":[1734000000,"2.5"]}]}}`))
	}))
	defer srv.Close()

	reader := &PrometheusGPUReader{BaseURL: srv.URL}
	util, found, err := reader.MaxGPUUtilization(context.Background(), "ml", []string{"gpu-pod-0"})
	if err != nil || !found || util != 2.5 {
		t.Fatalf("PrometheusGPUReader = (%v, %v, %v), want (2.5, true, nil)", util, found, err)
	}

	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	segStart := metav1.NewTime(base)
	tk := &trainingv1alpha1.TrainTask{
		Name: "idle-gpu", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			RunID:   1,
			Workers: 1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				StallDetection: &trainingv1alpha1.StallDetectionSpec{
					Enabled:                  true,
					LogInactivitySeconds:     3600,
					MinGPUUtilizationPercent: new(int32(10)),
					GPUIdleDurationSeconds:   120,
					Action:                   "Restart",
				},
			},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:            trainingv1alpha1.PhaseRunning,
			Round:            1,
			SegmentStartedAt: &segStart,
		},
	}
	pods := []corev1.Pod{{Name: "gpu-pod-0"}}
	r := &TrainTaskReconciler{GPUUtilizationReader: reader}

	// First probe starts idle window.
	out := r.evaluateStall(context.Background(), tk, pods, base.Add(10*time.Second))
	if out.detected || out.requeueAfter <= 0 {
		t.Fatalf("first probe should start idle window, got detected=%v rq=%v", out.detected, out.requeueAfter)
	}
	// After 130s (> 120s threshold) still at 2.5% -> triggers ReasonGPUIdleDetected.
	out2 := r.evaluateStall(context.Background(), tk, pods, base.Add(140*time.Second))
	if !out2.detected || out2.reason != trainingv1alpha1.ReasonGPUIdleDetected || out2.summary == "" {
		t.Fatalf("expected GPUIdleDetected, got detected=%v reason=%q summary=%q", out2.detected, out2.reason, out2.summary)
	}
}

func TestPreflightFailureUsesNodeFailureBudgetAndExcludesNode(t *testing.T) {
	tk := task("pf-job", 1, 0)
	tk.Spec.PreflightCheck = &trainingv1alpha1.PreflightCheckSpec{Enabled: true}
	tk.Status.Phase = trainingv1alpha1.PhaseStarting
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
	}
	pod := &corev1.Pod{
		Name:      tk.Name + "-node-0-0",
		Namespace: tk.Namespace,
		Labels: map[string]string{
			render.TaskLabel:        tk.Name,
			render.RunIDLabel:       "1",
			render.RoundLabel:       "1",
			render.RoleLabel:        render.DefaultRoleName,
			render.TrainerNodeLabel: render.TrainerNodeValue,
		},
		Spec: corev1.PodSpec{NodeName: "gn-bad-rdma"},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name: render.PreflightContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 1,
						Message:  "preflight: no RDMA devices in /sys/class/infiniband",
					},
				},
			}},
		},
	}
	r, c := newReconciler(t, tk, tj, pod, gpuNode("gn-bad-rdma", 8))
	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("preflight failure must charge NodeFailureCount not RestartCount: nodeFail=%d restart=%d",
			got.Status.NodeFailureCount, got.Status.RestartCount)
	}
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-bad-rdma" {
		t.Fatalf("excludedNodes = %v, want [gn-bad-rdma]", got.Status.ExcludedNodes)
	}
	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(reports.Items) != 1 {
		t.Fatalf("expected 1 Suspected NodeReport on preflight failure, got %d", len(reports.Items))
	}
}

func TestDebugHoldingAndDeclarativeRelease(t *testing.T) {
	tk := task("dbg-job", 1, 0)
	tk.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 600}
	tk.Status.Phase = trainingv1alpha1.PhaseRunning
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
	}
	pod := workerPod(tk.Name, 1, "gn-1")
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  render.NodeContainerName,
		Ready: false,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(fixedNow.Add(-time.Minute))}},
	}}
	r, c := newReconciler(t, tk, tj, pod, gpuNode("gn-1", 8))

	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseDebugHolding || got.Status.DebugHoldUntil == nil {
		t.Fatalf("expected DebugHolding with deadline, got phase=%q until=%v", got.Status.Phase, got.Status.DebugHoldUntil)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionDebugHolding)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("expected DebugHolding=True condition, got %+v", cond)
	}

	// Releasing debug hold early ends the round and transitions to Recovering.
	got.Spec.Debug.Release = true
	if err := c.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Round != 2 {
		t.Fatalf("after debug release expected Recovering/round=2, got phase=%q round=%d", got.Status.Phase, got.Status.Round)
	}
}

func TestElasticScaleDownOnNodeFailure(t *testing.T) {
	tk := task("elastic-job", 4, 0)
	tk.Spec.Elastic = &trainingv1alpha1.ElasticSpec{MinWorkers: 2, MaxWorkers: 4}
	tk.Status.Phase = trainingv1alpha1.PhaseRunning
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tk.Status.CurrentWorkers = 4
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
	}
	badNode := gpuNode("gn-dead", 8)
	badNode.Status.Conditions[0].Status = corev1.ConditionFalse
	pod := workerPod(tk.Name, 1, "gn-dead")
	r, c := newReconciler(t, tk, tj, pod, badNode)

	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.CurrentWorkers != 3 {
		t.Fatalf("expected elastic scale-down 4->3 on NodeFailure, got phase=%q currentWorkers=%d",
			got.Status.Phase, got.Status.CurrentWorkers)
	}
}

func TestTaskNetworkPolicyAndEndpointServices(t *testing.T) {
	scheme := testScheme(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	tk := &trainingv1alpha1.TrainTask{
		Name: testIsoJobName, Namespace: "ml", UID: "uid-iso",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureBusybox,
			Command: []string{testFeatureEchoCmd},
			Workers: 1,
			RunID:   1,
			Ports:   []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
		},
	}
	c := withControllerIndexes(fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(tk).WithObjects(tk)).Build()
	r := &TrainTaskReconciler{
		Client:                  c,
		Scheme:                  scheme,
		EnableTaskNetworkPolicy: true,
		Now:                     func() time.Time { return now },
	}
	key := types.NamespacedName{Namespace: "ml", Name: testIsoJobName}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var npList networkingv1.NetworkPolicyList
	if err := c.List(context.Background(), &npList, client.InNamespace("ml")); err != nil {
		t.Fatalf("list netpols: %v", err)
	}
	if len(npList.Items) != 1 || npList.Items[0].Spec.PodSelector.MatchLabels[render.TaskLabel] != testIsoJobName {
		t.Fatalf("expected 1 task NetworkPolicy, got %+v", npList.Items)
	}
	var svcList corev1.ServiceList
	if err := c.List(context.Background(), &svcList, client.InNamespace("ml")); err != nil {
		t.Fatalf("list services: %v", err)
	}
	if len(svcList.Items) != 1 || svcList.Items[0].Spec.Ports[0].Port != 6006 {
		t.Fatalf("expected 1 endpoint Service on port 6006, got %+v", svcList.Items)
	}
	var cur trainingv1alpha1.TrainTask
	if err := c.Get(context.Background(), key, &cur); err != nil {
		t.Fatalf("get task: %v", err)
	}
	if len(cur.Status.Endpoints) != 1 || cur.Status.Endpoints[0].Port != 6006 {
		t.Fatalf("expected status.endpoints populated, got %+v", cur.Status.Endpoints)
	}
}

func TestTrainTaskGroupFailFast(t *testing.T) {
	scheme := testScheme(t)
	maxPar := int32(1)
	grp := &trainingv1alpha1.TrainTaskGroup{
		Name: testFailFastGroupName, Namespace: "ml", UID: "uid-grp",
		Spec: trainingv1alpha1.TrainTaskGroupSpec{
			Template: trainingv1alpha1.TrainTaskSpec{
				Image:   testFeatureBusybox,
				Command: []string{testFeatureEchoCmd},
				Workers: 1,
				RunID:   1,
			},
			Members: []trainingv1alpha1.TrainTaskGroupMember{
				{Name: "m1"},
				{Name: "m2"},
				{Name: "m3"},
			},
			MaxParallelism: &maxPar,
			FailurePolicy:  &trainingv1alpha1.GroupFailurePolicy{FailFast: true},
		},
	}
	failedChild := &trainingv1alpha1.TrainTask{
		Name:      testFailFastGroupName + "-m1",
		Namespace: "ml",
		Labels:    map[string]string{GroupLabel: testFailFastGroupName},
		Spec:      grp.Spec.Template,
		Status:    trainingv1alpha1.TrainTaskStatus{Phase: trainingv1alpha1.PhaseFailed},
	}
	c := withControllerIndexes(fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(grp, failedChild).
		WithObjects(grp, failedChild)).Build()
	r := &TrainTaskGroupReconciler{Client: c, Scheme: scheme}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		Namespace: "ml", Name: testFailFastGroupName,
	}); err != nil {
		t.Fatalf("reconcile fail-fast group: %v", err)
	}
	var updated trainingv1alpha1.TrainTaskGroup
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ml", Name: testFailFastGroupName}, &updated); err != nil {
		t.Fatalf("get group: %v", err)
	}
	if updated.Status.Phase != trainingv1alpha1.GroupPhaseFailed {
		t.Fatalf("expected Failed phase after failFast, got %s", updated.Status.Phase)
	}
	var children trainingv1alpha1.TrainTaskList
	if err := c.List(context.Background(), &children, client.InNamespace("ml")); err != nil {
		t.Fatalf("list children: %v", err)
	}
	if len(children.Items) != 1 {
		t.Fatalf("expected failFast to prevent creating remaining members, got %d children", len(children.Items))
	}
}
