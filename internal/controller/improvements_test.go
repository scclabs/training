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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/adapters/nodehealth"
	"github.com/scclabs/training/internal/render"
)

func TestPrometheusGPUReaderHotReloadTokenAndCustomMetric(t *testing.T) {
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("token-v1\n"), 0o600); err != nil {
		t.Fatalf("write initial token: %v", err)
	}

	var mu sync.Mutex
	var gotAuths []string
	var gotQueries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		gotAuths = append(gotAuths, r.Header.Get("Authorization"))
		gotQueries = append(gotQueries, r.FormValue("query"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"metric":{"namespace":"ml","pod":"p-0"},"value":[1700000000,"72.5"]}]}}`))
	}))
	defer srv.Close()

	reader := &PrometheusGPUReader{
		BaseURL:         srv.URL,
		MetricName:      "rocm_gpu_busy_percent",
		BearerTokenFile: tokFile,
	}

	snap1, err := reader.BatchPodGPUUtilization(context.Background())
	if err != nil {
		t.Fatalf("first batch query: %v", err)
	}
	if snap1["ml/p-0"] != 72.5 {
		t.Fatalf("unexpected utilization: %+v", snap1)
	}

	// Rotate the bearer token with a strictly newer mtime (simulating projected SA token rotation).
	if err := os.WriteFile(tokFile, []byte("token-v2\n"), 0o600); err != nil {
		t.Fatalf("rotate token: %v", err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(tokFile, future, future); err != nil {
		t.Fatalf("chtimes token: %v", err)
	}

	if _, err := reader.BatchPodGPUUtilization(context.Background()); err != nil {
		t.Fatalf("second batch query after rotation: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotAuths) != 2 || gotAuths[0] != "Bearer token-v1" || gotAuths[1] != "Bearer token-v2" {
		t.Fatalf("expected rotated bearer tokens [token-v1, token-v2], got %v", gotAuths)
	}
	if !strings.Contains(gotQueries[0], "rocm_gpu_busy_percent") {
		t.Fatalf("expected custom metric in PromQL, got %q", gotQueries[0])
	}
}

func TestValidateGPUUtilMetricAndExecutionBackend(t *testing.T) {
	for _, valid := range []string{"", "DCGM_FI_DEV_GPU_UTIL", "rocm_gpu_busy_percent", "npu:util_pct"} {
		if err := ValidateGPUUtilMetric(valid); err != nil {
			t.Errorf("ValidateGPUUtilMetric(%q) = %v, want nil", valid, err)
		}
	}
	for _, bad := range []string{"123bad", "metric{pod=\"x\"}", "a;drop", "metric) or vector(1"} {
		if err := ValidateGPUUtilMetric(bad); err == nil {
			t.Errorf("ValidateGPUUtilMetric(%q) = nil, want error", bad)
		}
	}
	for _, valid := range []string{"", "trainer", "jobset", "JobSet"} {
		if err := ValidateExecutionBackend(valid); err != nil {
			t.Errorf("ValidateExecutionBackend(%q) = %v, want nil", valid, err)
		}
	}
	if err := ValidateExecutionBackend("kuberay"); err == nil {
		t.Fatal("ValidateExecutionBackend(kuberay) = nil, want error")
	}
}

func TestFailureBackoffJitterBounds(t *testing.T) {
	r := &TrainTaskReconciler{}
	base := 20 * time.Second
	seen := make(map[time.Duration]bool)
	for range 40 {
		d := r.applyBackoffJitter(base)
		if d < 16*time.Second || d > 24*time.Second {
			t.Fatalf("jittered backoff %v outside +-20%% window [16s, 24s]", d)
		}
		seen[d] = true
	}
	if len(seen) < 3 {
		t.Fatalf("expected randomized jitter spread across samples, got %d unique values", len(seen))
	}
	if capped := r.applyBackoffJitter(60 * time.Second); capped > 60*time.Second {
		t.Fatalf("jittered max backoff exceeded 60s cap: %v", capped)
	}
}

func TestJobSetExecutionBackendLifecycle(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "native-js",
		Namespace: testNamespace,
		UID:       types.UID("uid-native-js"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureBusybox,
			Command: []string{"echo ok"},
			Workers: 1,
			RunID:   1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				AutoRestart: true,
				MaxRestarts: 2,
			},
		},
	}

	r, c := newReconciler(t, tk)
	r.ExecutionBackend = ExecutionBackendJobSet
	r.DefaultQueueName = "default-q"

	// 1. Creates suspended JobSet (zero TrainJob / TrainingRuntime objects).
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseQueued {
		t.Fatalf("phase = %s, want Queued", got.Status.Phase)
	}

	var tjs trainerv1alpha1.TrainJobList
	if err := c.List(t.Context(), &tjs, client.InNamespace(testNamespace)); err != nil {
		t.Fatal(err)
	}
	if len(tjs.Items) != 0 {
		t.Fatalf("jobset backend must not create TrainJobs, found %d", len(tjs.Items))
	}

	roundName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	var js jobsetv1alpha2.JobSet
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: testNamespace, Name: roundName}, &js); err != nil {
		t.Fatalf("expected native JobSet %s: %v", roundName, err)
	}
	if js.Spec.Suspend == nil || !*js.Spec.Suspend {
		t.Fatal("expected JobSet to be created suspended when queue is configured")
	}

	// 2. Simulate Kueue admission + worker Running + JobSet Completed.
	js.Spec.Suspend = new(false)
	js.UID = types.UID("js-uid-1")
	if err := c.Update(t.Context(), &js); err != nil {
		t.Fatal(err)
	}
	pod := workerPod(tk.Name, 1, "gn-a")
	pod.Labels[render.RoleLabel] = render.DefaultRoleName
	pod.Labels[render.RunIDLabel] = "1"
	pod.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if err := c.Create(t.Context(), pod); err != nil {
		t.Fatal(err)
	}

	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRunning {
		t.Fatalf("phase = %s, want Running", got.Status.Phase)
	}

	js.Status.Conditions = []metav1.Condition{{
		Type:   string(jobsetv1alpha2.JobSetCompleted),
		Status: metav1.ConditionTrue,
	}}
	if err := c.Update(t.Context(), &js); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseSucceeded {
		t.Fatalf("phase = %s, want Succeeded", got.Status.Phase)
	}
}

func TestDeleteFinishedTasksAfterSeconds(t *testing.T) {
	completedAt := metav1.NewTime(fixedNow.Add(-5 * time.Minute))
	tk := &trainingv1alpha1.TrainTask{
		Name:      "gc-done",
		Namespace: testNamespace,
		UID:       types.UID("uid-gc-done"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureBusybox,
			Command: []string{"echo done"},
			Workers: 1,
			RunID:   1,
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:          trainingv1alpha1.PhaseSucceeded,
			RunID:          1,
			Round:          1,
			CompletionTime: &completedAt,
		},
	}

	r, c := newReconciler(t, tk)
	gcSec := int32(600) // 10m -> still 5m remaining
	r.DeleteFinishedTasksAfterSeconds = &gcSec

	res := reconcileOnce(t, r, tk.Name)
	if res.RequeueAfter != 5*time.Minute {
		t.Fatalf("requeueAfter = %v, want 5m", res.RequeueAfter)
	}
	_ = getTask(t, c, tk.Name) // must still exist

	// Advance clock past retention window -> CR is deleted.
	r.Now = func() time.Time { return fixedNow.Add(6 * time.Minute) }
	reconcileOnce(t, r, tk.Name)

	var check trainingv1alpha1.TrainTask
	err := c.Get(t.Context(), types.NamespacedName{Namespace: testNamespace, Name: tk.Name}, &check)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected finished TrainTask to be garbage-collected, got err=%v", err)
	}
}

func TestEqualStatusSemanticAndConditionChurn(t *testing.T) {
	t1 := metav1.NewTime(fixedNow)
	t2 := metav1.NewTime(fixedNow.Add(10 * time.Second))
	a := &trainingv1alpha1.TrainTaskStatus{
		Phase:             trainingv1alpha1.PhaseRunning,
		ResolvedTotalGPUs: 8,
		Conditions: []metav1.Condition{{
			Type:               ConditionWorkersReady,
			Status:             metav1.ConditionTrue,
			Reason:             "AllRunning",
			Message:            "ok",
			LastTransitionTime: t1,
		}},
	}
	b := a.DeepCopy()
	b.Conditions[0].LastTransitionTime = t2
	if !equalStatus(a, b) {
		t.Fatal("equalStatus should ignore condition LastTransitionTime-only churn")
	}
	b.ResolvedTotalGPUs = 16
	if equalStatus(a, b) {
		t.Fatal("equalStatus must detect scalar status field changes")
	}
}

func TestStartedRoundCacheLagAvoidsPhantomPreemption(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "cache-lag",
		Namespace: testNamespace,
		UID:       types.UID("uid-cache-lag"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureBusybox,
			Command: []string{"echo hi"},
			Workers: 1,
			RunID:   1,
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:        trainingv1alpha1.PhaseQueued,
			RunID:        1,
			Round:        1,
			StartedRound: 1,
		},
	}

	// Cached client has only the TrainTask (TrainJob not yet synced into informer cache).
	r, c := newReconciler(t, tk)

	// Uncached APIReader sees the owned TrainJob already persisted in apiserver.
	tj := render.TrainJob(tk, render.Round{RunID: 1, Round: 1}, render.Options{DefaultQueueName: "q"})
	tj.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: trainingv1alpha1.GroupVersion.String(),
		Kind:       testTrainTaskKind,
		Name:       tk.Name,
		UID:        tk.UID,
		Controller: new(true),
	}}
	_, apiClient := newReconciler(t, tk.DeepCopy(), tj)
	r.APIReader = apiClient

	res := reconcileOnce(t, r, tk.Name)
	if res.RequeueAfter != 200*time.Millisecond {
		t.Fatalf("expected 200ms cache-sync requeue, got %v", res.RequeueAfter)
	}
	got := getTask(t, c, tk.Name)
	if got.Status.PreemptionCount != 0 || got.Status.Round != 1 || got.Status.Phase != trainingv1alpha1.PhaseQueued {
		t.Fatalf("cache lag caused phantom preemption: phase=%s round=%d preemptions=%d",
			got.Status.Phase, got.Status.Round, got.Status.PreemptionCount)
	}
}

func TestPrometheusGPUReaderExportedLabelsFallbackAndMax(t *testing.T) {
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.FormValue("query")
		queries = append(queries, q)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(q, "max by") {
			// Simulate VictoriaMetrics/Prometheus without honorLabels: true:
			// dcgm-exporter's workload pod/namespace appear in exported_pod/exported_namespace,
			// while multiple GPUs on the same pod produce separate series.
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[` +
				`{"metric":{"namespace":"gpu-operator","pod":"nvidia-dcgm-exporter-a","exported_namespace":"team-a","exported_pod":"train-0"},"value":[1700000000,"0"]},` +
				`{"metric":{"namespace":"gpu-operator","pod":"nvidia-dcgm-exporter-a","exported_namespace":"team-a","exported_pod":"train-0"},"value":[1700000000,"84.5"]},` +
				`{"metric":{"namespace":"gpu-operator","pod":"nvidia-dcgm-exporter-a","exported_namespace":"team-a","exported_pod":"idle-0"},"value":[1700000000,"0"]},` +
				`{"metric":{"namespace":"ml","pod":"direct-0"},"value":[1700000000,"19.2"]}` +
				`]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"value":[1700000000,"0"]}]}}`))
	}))
	defer srv.Close()

	reader := &PrometheusGPUReader{BaseURL: srv.URL}
	snap, err := reader.BatchPodGPUUtilization(context.Background())
	if err != nil {
		t.Fatalf("BatchPodGPUUtilization: %v", err)
	}
	if snap["team-a/train-0"] != 84.5 {
		t.Fatalf("expected max across multi-GPU exported series = 84.5, got %v (full=%+v)", snap["team-a/train-0"], snap)
	}
	if val, ok := snap["team-a/idle-0"]; !ok || val != 0 {
		t.Fatalf("expected exported idle pod = 0, got (%v, %v)", val, ok)
	}
	if snap["ml/direct-0"] != 19.2 {
		t.Fatalf("expected fallback namespace/pod = 19.2, got %v", snap["ml/direct-0"])
	}
	if _, leaked := snap["gpu-operator/nvidia-dcgm-exporter-a"]; leaked {
		t.Fatalf("exporter pod key must not overwrite exported workload key: %+v", snap)
	}

	util, found, err := reader.MaxGPUUtilization(context.Background(), "team-a", []string{"idle-0"})
	if err != nil || !found || util != 0 {
		t.Fatalf("MaxGPUUtilization = (%v, %v, %v), want (0, true, nil)", util, found, err)
	}
	if len(queries) < 2 || !strings.Contains(queries[1], "exported_namespace=") || !strings.Contains(queries[1], "namespace=") {
		t.Fatalf("MaxGPUUtilization PromQL must match both exported and direct labels, got %q", queries[1])
	}
}

func TestMainContainerPreflightFailureAttributionAndRedaction(t *testing.T) {
	tk := task("pf-main", 1, 1)
	tk.Spec.PreflightCheck = &trainingv1alpha1.PreflightCheckSpec{Enabled: true}
	tk.Status.Phase = trainingv1alpha1.PhaseStarting
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}), Namespace: tk.Namespace,
	}
	pod := workerPod(tk.Name, 1, "gn-bad-gpu")
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: render.NodeContainerName,
		State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 1,
				Message:  render.PreflightFailureMarker + "preflight: expected >=1 GPUs, nvidia-smi found 0; token=ghp_1234567890abcdefghijklmnop123456",
			},
		},
	}}
	r, c := newReconciler(t, tk, tj, pod, gpuNode("gn-bad-gpu", 8))
	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.NodeFailureCount != 1 || got.Status.RestartCount != 0 {
		t.Fatalf("main-container preflight failure must charge NodeFailureCount not RestartCount: nodeFail=%d restart=%d",
			got.Status.NodeFailureCount, got.Status.RestartCount)
	}
	if got.Status.Reason != trainingv1alpha1.ReasonPreflightFailed {
		t.Fatalf("reason = %q, want %q", got.Status.Reason, trainingv1alpha1.ReasonPreflightFailed)
	}
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-bad-gpu" {
		t.Fatalf("excludedNodes = %v, want [gn-bad-gpu]", got.Status.ExcludedNodes)
	}
	if strings.Contains(got.Status.LastFailureSummary, "ghp_") || !strings.Contains(got.Status.LastFailureSummary, "[REDACTED]") {
		t.Fatalf("lastFailureSummary was not redacted: %q", got.Status.LastFailureSummary)
	}
	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(reports.Items) != 1 {
		t.Fatalf("expected 1 Suspected NodeReport on main-container preflight failure, got %d", len(reports.Items))
	}
}

func TestRoundPodsIgnoresStaleTerminatingPodsBeforeNewJobSet(t *testing.T) {
	tk := task("recreated-task", 1, 1)
	stalePod := workerPod(tk.Name, 1, "gn-1")
	stalePod.Labels[jobsetv1alpha2.JobSetUIDKey] = "old-deleted-jobset-uid"
	now := metav1.Now()
	stalePod.DeletionTimestamp = &now
	stalePod.Finalizers = []string{"test/hold"}

	r, _ := newReconciler(t, tk, stalePod)
	// Before the recreated TrainTask's new JobSet exists, currentJobSet is "".
	pods, err := r.roundPods(t.Context(), tk, "", render.Round{RunID: 1, Round: 1})
	if err != nil {
		t.Fatalf("roundPods: %v", err)
	}
	if len(pods) != 0 {
		t.Fatalf("stale pod carrying old jobset-uid must be ignored when currentJobSet is empty, got %d pods", len(pods))
	}
}

func TestTelemetryProberDoesNotUseStaleBatchSnapshotDuringPrometheusOutage(t *testing.T) {
	var failProm atomic.Bool
	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if failProm.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[` +
			`{"metric":{"exported_namespace":"training","exported_pod":"stale-guard-node-0-0"},"value":[1734000000,"0.5"]}` +
			`]}}`))
	}))
	defer promSrv.Close()

	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	segStart := metav1.NewTime(base)
	tk := task("stale-guard", 1, 1)
	tk.Spec.FaultTolerance.StallDetection = &trainingv1alpha1.StallDetectionSpec{
		Enabled:                  true,
		LogInactivitySeconds:     3600,
		MinGPUUtilizationPercent: new(int32(10)),
		GPUIdleDurationSeconds:   60,
		Action:                   testStallActionRestart,
	}
	tk.Status.Phase = trainingv1alpha1.PhaseRunning
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tk.Status.SegmentStartedAt = &segStart

	pod := workerPod(tk.Name, 1, "gn-1")
	pod.Name = "stale-guard-node-0-0"
	pod.Labels[render.RunIDLabel] = "1"

	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(tk, pod).Build()
	evCh := make(chan event.GenericEvent, 4)
	now := base.Add(10 * time.Second)
	prober := &TelemetryProber{
		Client:    c,
		GPUReader: &PrometheusGPUReader{BaseURL: promSrv.URL},
		Events:    evCh,
		Now:       func() time.Time { return now },
	}

	// Sweep 1: Prometheus healthy -> records initial idle timestamp (0.5% < 10%).
	prober.sweepOnce(t.Context())
	if len(evCh) != 0 {
		t.Fatalf("first sweep must not emit idle event yet")
	}

	// Sweep 2 & 3: Prometheus goes down past the 60s idle window -> MUST NOT reuse stale 0.5% snapshot.
	failProm.Store(true)
	now = base.Add(90 * time.Second)
	prober.sweepOnce(t.Context())
	now = base.Add(130 * time.Second)
	prober.sweepOnce(t.Context())

	if len(evCh) != 0 {
		t.Fatalf("expected 0 events while Prometheus is unavailable, got %d", len(evCh))
	}
	if snap := prober.Snapshot(tk); snap.detected {
		t.Fatalf("must not falsely detect GPU idle from stale snapshot during Prometheus outage: %+v", snap)
	}
}

func TestTelemetryProberFiltersOutOldRunIDAndTerminatingPods(t *testing.T) {
	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[` +
			`{"metric":{"exported_namespace":"training","exported_pod":"rerun-old-pod"},"value":[1734000000,"0.0"]},` +
			`{"metric":{"exported_namespace":"training","exported_pod":"rerun-term-pod"},"value":[1734000000,"0.0"]},` +
			`{"metric":{"exported_namespace":"training","exported_pod":"rerun-active-pod"},"value":[1734000000,"82.0"]}` +
			`]}}`))
	}))
	defer promSrv.Close()

	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	segStart := metav1.NewTime(base)
	tk := task("rerun-probe", 1, 1)
	tk.Spec.RunID = 2
	tk.Status.RunID = 2
	tk.Spec.FaultTolerance.StallDetection = &trainingv1alpha1.StallDetectionSpec{
		Enabled:                  true,
		LogInactivitySeconds:     3600,
		MinGPUUtilizationPercent: new(int32(10)),
		GPUIdleDurationSeconds:   60,
		Action:                   testStallActionRestart,
	}
	tk.Status.Phase = trainingv1alpha1.PhaseRunning
	tk.Status.Round = 1
	tk.Status.StartedRound = 1
	tk.Status.SegmentStartedAt = &segStart

	// Old runID=1 pod (0% util) and terminating pod (0% util) must both be ignored.
	oldRunPod := workerPod(tk.Name, 1, "gn-1")
	oldRunPod.Name = "rerun-old-pod"
	oldRunPod.Labels[render.RunIDLabel] = "1"

	termPod := workerPod(tk.Name, 1, "gn-1")
	termPod.Name = "rerun-term-pod"
	termPod.Labels[render.RunIDLabel] = "2"
	termPod.DeletionTimestamp = &segStart
	termPod.Finalizers = []string{"test/hold"}

	activePod := workerPod(tk.Name, 1, "gn-2")
	activePod.Name = "rerun-active-pod"
	activePod.Labels[render.RunIDLabel] = "2"

	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(tk, oldRunPod, termPod, activePod).Build()
	evCh := make(chan event.GenericEvent, 4)
	now := base.Add(10 * time.Second)
	prober := &TelemetryProber{
		Client:    c,
		GPUReader: &PrometheusGPUReader{BaseURL: promSrv.URL},
		Events:    evCh,
		Now:       func() time.Time { return now },
	}

	prober.sweepOnce(t.Context())
	now = base.Add(90 * time.Second)
	prober.sweepOnce(t.Context())
	if snap := prober.Snapshot(tk); snap.detected {
		t.Fatalf("active pod at 82%% must not be poisoned by old runID/terminating pods: %+v", snap)
	}
}
