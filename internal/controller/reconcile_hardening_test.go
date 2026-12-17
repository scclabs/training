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
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrl "sigs.k8s.io/controller-runtime/pkg/reconcile"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/metrics"
	"github.com/scclabs/training/internal/render"
)

const testEchoOKCmd = "echo ok"

// TestEqualStatusCoversAllFields enforces by reflection that every field on
// TrainTaskStatus is compared by equalStatus so hand-written zero-alloc
// comparisons can never silently drift when new status fields are added.
func TestEqualStatusCoversAllFields(t *testing.T) {
	base := trainingv1alpha1.TrainTaskStatus{}
	if !equalStatus(&base, &base) {
		t.Fatal("equalStatus(&base, &base) = false")
	}

	st := reflect.TypeFor[trainingv1alpha1.TrainTaskStatus]()
	sampleTime := metav1.NewTime(fixedNow)
	for i := range st.NumField() {
		f := st.Field(i)
		mutated := *base.DeepCopy()
		fv := reflect.ValueOf(&mutated).Elem().Field(i)
		switch fv.Kind() {
		case reflect.String:
			fv.SetString("changed")
		case reflect.Int32:
			fv.SetInt(7)
		case reflect.Int64:
			fv.SetInt(42)
		case reflect.Pointer:
			switch fv.Type() {
			case reflect.TypeFor[*metav1.Time]():
				fv.Set(reflect.ValueOf(&sampleTime))
			case reflect.TypeFor[*trainingv1alpha1.WorkerSummary]():
				fv.Set(reflect.ValueOf(&trainingv1alpha1.WorkerSummary{Total: 1, Succeeded: 1}))
			case reflect.TypeFor[*trainingv1alpha1.WorkerResources]():
				fv.Set(reflect.ValueOf(&trainingv1alpha1.WorkerResources{CPU: qtyPtr("4")}))
			default:
				t.Fatalf("unhandled pointer field %s (%s) in TrainTaskStatus", f.Name, fv.Type())
			}
		case reflect.Slice:
			switch fv.Type() {
			case reflect.TypeFor[[]string]():
				fv.Set(reflect.ValueOf([]string{"node-a"}))
			case reflect.TypeFor[[]trainingv1alpha1.ServiceEndpoint]():
				fv.Set(reflect.ValueOf([]trainingv1alpha1.ServiceEndpoint{{Name: "ui", Port: 6006}}))
			case reflect.TypeFor[[]trainingv1alpha1.RoleResourceSummary]():
				fv.Set(reflect.ValueOf([]trainingv1alpha1.RoleResourceSummary{{Name: testRoleHead, Replicas: 1}}))
			case reflect.TypeFor[[]trainingv1alpha1.ResolvedModelMount]():
				fv.Set(reflect.ValueOf([]trainingv1alpha1.ResolvedModelMount{{ModelCache: "llama"}}))
			case reflect.TypeFor[[]metav1.Condition]():
				fv.Set(reflect.ValueOf([]metav1.Condition{{Type: ConditionAdmitted, Status: metav1.ConditionTrue}}))
			default:
				t.Fatalf("unhandled slice field %s (%s) in TrainTaskStatus", f.Name, fv.Type())
			}
		default:
			t.Fatalf("unhandled field kind %s (%s) in TrainTaskStatus", f.Name, fv.Kind())
		}

		if equalStatus(&base, &mutated) {
			t.Errorf("equalStatus failed to detect change in TrainTaskStatus.%s", f.Name)
		}
	}

	// Sub-field checks for WorkerSummary and WorkerResources.
	wsBase := trainingv1alpha1.TrainTaskStatus{WorkerSummary: &trainingv1alpha1.WorkerSummary{Total: 2}}
	wsDiff := *wsBase.DeepCopy()
	wsDiff.WorkerSummary.Succeeded = 1
	if equalStatus(&wsBase, &wsDiff) {
		t.Error("equalStatus failed to detect WorkerSummary.Succeeded change")
	}
}

func TestRunningRoundImmuneToExternalSPIOutage(t *testing.T) {
	fl := flavorWithSpec("gpu-1x", map[string]any{
		testCPUKey: "4", testMemKey: "16Gi", "gpu": int64(1), "gpuModel": "RTX-5090",
	})
	cache := modelCache("qwen-7b", "Ready", "models-pvc", "")

	tk := &trainingv1alpha1.TrainTask{
		Name:      "spi-immune",
		Namespace: testNamespace,
		UID:       types.UID("uid-spi-immune"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           testFeatureBusybox,
			Command:         []string{"train.sh"},
			Workers:         new(int32(1)),
			RunID:           1,
			InstanceTypeRef: "gpu-1x",
			ModelMounts:     []trainingv1alpha1.ModelMountSpec{{ModelCache: "qwen-7b"}},
		},
	}

	r, c := newReconciler(t, tk, fl, cache, gpuNode("gn-1", 1))
	reconcileOnce(t, r, tk.Name)

	// Move JobSet to Running with a Ready pod.
	roundName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	var js jobsetv1alpha2.JobSet
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: testNamespace, Name: roundName}, &js); err != nil {
		t.Fatalf("get created JobSet: %v", err)
	}
	js.UID = types.UID("js-uid-spi")
	if err := c.Update(t.Context(), &js); err != nil {
		t.Fatal(err)
	}
	pod := workerPod(tk.Name, 1, "gn-1")
	pod.Labels[render.RoleLabel] = render.DefaultRoleName
	pod.Labels[render.RunIDLabel] = "1"
	pod.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if err := c.Create(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)

	// Delete BOTH external CRs while round is running.
	if err := c.Delete(t.Context(), fl); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(t.Context(), cache); err != nil {
		t.Fatal(err)
	}

	// Reconcile while running must NOT fail or regress due to deleted external CRs.
	r.Now = func() time.Time { return fixedNow.Add(30 * time.Second) }
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseRunning {
		t.Fatalf("running round regressed after external CR delete: phase=%s msg=%q", got.Status.Phase, got.Status.Message)
	}

	// Complete the JobSet -> transitions cleanly to Succeeded with WorkersReady=False.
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
		t.Fatalf("phase = %s, want Succeeded despite deleted external CRs", got.Status.Phase)
	}
	wr := meta.FindStatusCondition(got.Status.Conditions, ConditionWorkersReady)
	if wr == nil || wr.Status != metav1.ConditionFalse {
		t.Fatalf("WorkersReady on Succeeded = %+v, want False", wr)
	}
}

func TestStartedRoundSelfHealsAfterCreateConflict(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "heal-started",
		Namespace: testNamespace,
		UID:       types.UID("uid-heal-started"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureBusybox,
			Command: []string{testEchoOKCmd},
			Workers: new(int32(1)),
			RunID:   1,
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:        trainingv1alpha1.PhaseQueued,
			RunID:        1,
			Round:        1,
			StartedRound: 0, // simulates conflict right after JobSet Create
		},
	}
	js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
	r, c := newReconciler(t, tk, js)

	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.StartedRound != 1 {
		t.Fatalf("StartedRound = %d, want 1 self-healed from existing JobSet", got.Status.StartedRound)
	}
}

func TestAdmissionRejectionCreatesZeroOrphanServices(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "quota-reject",
		Namespace: testNamespace,
		UID:       types.UID("uid-quota-reject"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureBusybox,
			Command: []string{testEchoOKCmd},
			Workers: new(int32(1)),
			RunID:   1,
			Ports:   []trainingv1alpha1.ContainerPortSpec{{Name: "ui", ContainerPort: 6006, Expose: true}},
		},
	}

	s := testScheme(t)
	c := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
		WithObjects(tk).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*jobsetv1alpha2.JobSet); ok {
					return apierrors.NewForbidden(
						schema.GroupResource{Group: "jobset.x-k8s.io", Resource: "jobsets"},
						obj.GetName(),
						apierrors.NewBadRequest("exceeded quota"),
					)
				}
				return cl.Create(ctx, obj, opts...)
			},
		})).Build()

	r := &TrainTaskReconciler{
		Client: c,
		Scheme: s,
		Now:    func() time.Time { return fixedNow },
	}

	before := testutil.ToFloat64(metrics.AdmissionRejectionsTotal.WithLabelValues("Forbidden"))
	res := reconcileOnce(t, r, tk.Name)
	if res.RequeueAfter != admissionRetryInterval {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, admissionRetryInterval)
	}

	var svcs corev1.ServiceList
	if err := c.List(t.Context(), &svcs, client.InNamespace(testNamespace)); err != nil {
		t.Fatal(err)
	}
	if len(svcs.Items) != 0 {
		t.Fatalf("expected 0 orphan Services after JobSet admission rejection, got %d", len(svcs.Items))
	}
	after := testutil.ToFloat64(metrics.AdmissionRejectionsTotal.WithLabelValues("Forbidden"))
	if after != before+1 {
		t.Fatalf("AdmissionRejectionsTotal{Forbidden} = %v, want %v", after, before+1)
	}
}

func TestEnrichTerminalFailureClassifiesEvictedAndNodeShutdown(t *testing.T) {
	cases := []struct {
		name           string
		podReason      string
		wantPreempt    int32
		wantNodeFail   int32
		wantRestarts   int32
		wantExcluded   bool
		wantFailureSub string
	}{
		{
			name:         "pod evicted classifies as preemption",
			podReason:    "Evicted",
			wantPreempt:  1,
			wantNodeFail: 0,
			wantRestarts: 0,
		},
		{
			name:         "node shutdown classifies as node failure and excludes node",
			podReason:    "NodeShutdown",
			wantPreempt:  0,
			wantNodeFail: 1,
			wantRestarts: 0,
			wantExcluded: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk := task("classify-task", 1, 1)
			tk.Status.Round = 1
			tk.Status.StartedRound = 1
			js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
			js.UID = types.UID("js-uid-classify")
			js.Status.Conditions = []metav1.Condition{{
				Type:    string(jobsetv1alpha2.JobSetFailed),
				Status:  metav1.ConditionTrue,
				Reason:  "FailedJobs",
				Message: "job failed",
			}}
			pod := workerPod(tk.Name, 1, "gn-bad")
			pod.Labels[render.RunIDLabel] = "1"
			pod.Labels[render.RoleLabel] = render.DefaultRoleName
			pod.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
			pod.Status.Phase = corev1.PodFailed
			pod.Status.Reason = tc.podReason
			pod.Status.Message = "node terminated pod"

			r, c := newReconciler(t, tk, js, pod)
			reconcileOnce(t, r, tk.Name)
			got := getTask(t, c, tk.Name)
			if got.Status.PreemptionCount != tc.wantPreempt ||
				got.Status.NodeFailureCount != tc.wantNodeFail ||
				got.Status.RestartCount != tc.wantRestarts {
				t.Fatalf("counters = (preempt=%d nodeFail=%d restarts=%d), want (%d %d %d)",
					got.Status.PreemptionCount, got.Status.NodeFailureCount, got.Status.RestartCount,
					tc.wantPreempt, tc.wantNodeFail, tc.wantRestarts)
			}
			if slices.Contains(got.Status.ExcludedNodes, "gn-bad") != tc.wantExcluded {
				t.Fatalf("excludedNodes = %v, wantExcluded=%v", got.Status.ExcludedNodes, tc.wantExcluded)
			}
		})
	}
}

func TestDebugHoldingCappedByMaxRuntime(t *testing.T) {
	startedAt := metav1.NewTime(fixedNow)
	holdUntil := metav1.NewTime(fixedNow.Add(600 * time.Second))
	tk := &trainingv1alpha1.TrainTask{
		Name:      "debug-maxrt",
		Namespace: testNamespace,
		UID:       types.UID("uid-debug-maxrt"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:          testFeatureBusybox,
			Command:        []string{"exit 1"},
			Workers:        new(int32(1)),
			RunID:          1,
			FaultTolerance: trainingv1alpha1.FaultTolerance{MaxRuntimeSeconds: new(int64(120))},
			Debug:          &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 600},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:            trainingv1alpha1.PhaseDebugHolding,
			RunID:            1,
			Round:            1,
			StartedRound:     1,
			StartedAt:        &startedAt,
			SegmentStartedAt: &startedAt,
			DebugHoldUntil:   &holdUntil,
		},
	}
	js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
	r, c := newReconciler(t, tk, js)

	// 1. Before MaxRuntimeSeconds expires, requeue is capped at remaining MaxRuntime (120s), not 600s.
	res := reconcileOnce(t, r, tk.Name)
	if res.RequeueAfter != 120*time.Second {
		t.Fatalf("DebugHolding requeue = %v, want 120s (capped by MaxRuntimeSeconds)", res.RequeueAfter)
	}

	// 2. Once MaxRuntimeSeconds elapses, task exits DebugHolding into Failed(MaxRuntimeExceeded).
	r.Now = func() time.Time { return fixedNow.Add(125 * time.Second) }
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseFailed || got.Status.Reason != trainingv1alpha1.ReasonMaxRuntimeExceeded {
		t.Fatalf("phase=%s reason=%s, want Failed/MaxRuntimeExceeded", got.Status.Phase, got.Status.Reason)
	}
}

func TestTerminalOrphanSelfHealingOnTransientDeleteError(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "orphan-heal",
		Namespace: testNamespace,
		UID:       types.UID("uid-orphan-heal"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   testFeatureBusybox,
			Command: []string{testEchoOKCmd},
			Workers: new(int32(1)),
			RunID:   1,
			Ports:   []trainingv1alpha1.ContainerPortSpec{{Name: "ui", ContainerPort: 6006, Expose: true}},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:        trainingv1alpha1.PhaseRunning,
			RunID:        1,
			Round:        1,
			StartedRound: 1,
		},
	}
	js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
	js.Status.Conditions = []metav1.Condition{{
		Type:   string(jobsetv1alpha2.JobSetCompleted),
		Status: metav1.ConditionTrue,
	}}
	svcs, _ := render.TaskServices(tk, render.Round{RunID: 1, Round: 1})
	svc := svcs[0]
	svc.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: trainingv1alpha1.GroupVersion.String(),
		Kind:       testTrainTaskKind,
		Name:       tk.Name,
		UID:        tk.UID,
		Controller: new(true),
	}}
	ownRoundJobs([]client.Object{tk, js})

	var failDeletes atomic.Bool
	failDeletes.Store(true)

	s := testScheme(t)
	c := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
		WithObjects(tk, js, svc).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if failDeletes.Load() {
					return apierrors.NewServiceUnavailable("apiserver busy")
				}
				return cl.Delete(ctx, obj, opts...)
			},
		})).Build()

	r := &TrainTaskReconciler{
		Client: c,
		Scheme: s,
		Now:    func() time.Time { return fixedNow },
	}

	// First reconcile transitions status to Succeeded but returns the transient delete error so workqueue retries.
	if _, err := r.Reconcile(t.Context(), ctrl.Request{Namespace: testNamespace, Name: tk.Name}); err == nil {
		t.Fatal("expected transient delete error to be surfaced for retry")
	}
	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseSucceeded {
		t.Fatalf("phase = %s, want Succeeded", got.Status.Phase)
	}

	// Recover apiserver; next reconcile sweeps orphan Service via sweepTerminalOrphans.
	failDeletes.Store(false)
	reconcileOnce(t, r, tk.Name)

	var remSvcs corev1.ServiceList
	if err := c.List(t.Context(), &remSvcs, client.InNamespace(testNamespace)); err != nil {
		t.Fatal(err)
	}
	if len(remSvcs.Items) != 0 {
		t.Fatalf("expected 0 remaining endpoint Services after self-heal, got %d", len(remSvcs.Items))
	}
}

func TestWorkerSummaryCountsSucceededAndSparseActiveIndexes(t *testing.T) {
	tk := task("summary-task", 2, 0)
	tk.Spec.InstanceTypeRef = "cpu-4c"
	tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: "m1"}}
	tk.Status.Round = 1
	tk.Status.StartedRound = 1

	// Active task must be indexed across all three sparse indexes.
	if refs := ExtractInstanceTypeRef(tk); len(refs) != 1 || refs[0] != "cpu-4c" {
		t.Fatalf("active ExtractInstanceTypeRef = %v", refs)
	}
	if refs := ExtractModelCacheRefs(tk); len(refs) != 1 || refs[0] != testNamespace+"/m1" {
		t.Fatalf("active ExtractModelCacheRefs = %v", refs)
	}
	if ns := ExtractActiveNamespace(tk); len(ns) != 1 || ns[0] != testNamespace {
		t.Fatalf("active ExtractActiveNamespace = %v", ns)
	}

	// Terminal task must be excluded from all sparse active indexes.
	done := tk.DeepCopy()
	done.Status.Phase = trainingv1alpha1.PhaseSucceeded
	if refs := ExtractInstanceTypeRef(done); len(refs) != 0 {
		t.Fatalf("terminal ExtractInstanceTypeRef = %v, want empty", refs)
	}
	if refs := ExtractModelCacheRefs(done); len(refs) != 0 {
		t.Fatalf("terminal ExtractModelCacheRefs = %v, want empty", refs)
	}
	if ns := ExtractActiveNamespace(done); len(ns) != 0 {
		t.Fatalf("terminal ExtractActiveNamespace = %v, want empty", ns)
	}

	// WorkerSummary counts Succeeded pods alongside Running/Ready.
	pods := []corev1.Pod{
		{Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}},
		{Status: corev1.PodStatus{Phase: corev1.PodSucceeded}},
	}
	(&TrainTaskReconciler{}).refreshWorkers(tk, pods)
	summary := tk.Status.WorkerSummary
	if summary == nil || summary.Running != 1 || summary.Ready != 1 || summary.Succeeded != 1 || summary.Pending != 0 || summary.Failed != 0 {
		t.Fatalf("refreshWorkers = %+v, want running=1 ready=1 succeeded=1", summary)
	}
}

func withEventFieldIndexes(b *fake.ClientBuilder) *fake.ClientBuilder {
	return withControllerIndexes(b).
		WithIndex(&corev1.Event{}, "involvedObject.name", func(obj client.Object) []string {
			if ev, ok := obj.(*corev1.Event); ok && ev.InvolvedObject.Name != "" {
				return []string{ev.InvolvedObject.Name}
			}
			return nil
		}).
		WithIndex(&corev1.Event{}, "involvedObject.kind", func(obj client.Object) []string {
			if ev, ok := obj.(*corev1.Event); ok && ev.InvolvedObject.Kind != "" {
				return []string{ev.InvolvedObject.Kind}
			}
			return nil
		})
}

func TestDownstreamJobCreationFailureFastFailAndTransientSurfacing(t *testing.T) {
	t.Run("deterministic JobSet ValidatingAdmissionPolicy fast-fails and redacts secrets", func(t *testing.T) {
		tk := task("vap-reject", 1, 0)
		tk.Spec.FaultTolerance = trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))}
		tk.Status.Round = 1
		tk.Status.StartedRound = 1
		tk.Status.Phase = trainingv1alpha1.PhaseStarting
		tk.Status.StartingSince = timePtr(fixedNow.Add(-10 * time.Second))

		jsName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
		js := &jobsetv1alpha2.JobSet{
			Name:      jsName,
			Namespace: testNamespace,
			UID:       types.UID("uid-js-vap"),
			Labels:    render.ObjectLabels(tk.Name, render.Round{RunID: 1, Round: 1}),
		}
		ev := &corev1.Event{
			Name:      "js-vap-ev",
			Namespace: testNamespace,
			Type:      corev1.EventTypeWarning,
			Reason:    reasonJobCreationFailed,
			Message: `job "` + jsName + `-node-0" creation failed with error: jobs.batch "` + jsName +
				`-node-0" is forbidden: ValidatingAdmissionPolicy 'workspace-workload-image-policy' ` +
				`denied request Authorization: Bearer secret-vap-tok`,
			InvolvedObject: corev1.ObjectReference{
				Kind: "JobSet", Namespace: testNamespace, Name: jsName, UID: js.UID,
			},
			LastTimestamp: metav1.NewTime(fixedNow.Add(-2 * time.Second)),
		}
		ownRoundJobs([]client.Object{tk, js})
		s := testScheme(t)
		c := withEventFieldIndexes(fake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
			WithObjects(tk, js, ev)).Build()
		r := &TrainTaskReconciler{
			Client:    c,
			APIReader: c,
			Scheme:    s,
			Now:       func() time.Time { return fixedNow },
		}

		reconcileOnce(t, r, tk.Name)
		got := getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseFailed ||
			got.Status.Reason != trainingv1alpha1.ReasonRestartsExhausted {
			t.Fatalf("got phase=%s reason=%s, want Failed(RestartsExhausted)", got.Status.Phase, got.Status.Reason)
		}
		if len(got.Status.ExcludedNodes) != 0 || got.Status.NodeFailureCount != 0 {
			t.Fatalf("must not blacklist nodes on policy rejection: excluded=%v nf=%d",
				got.Status.ExcludedNodes, got.Status.NodeFailureCount)
		}
		if got.Status.LastFailureSummary == "" ||
			!containsAll(got.Status.LastFailureSummary, "ValidatingAdmissionPolicy", "[REDACTED]") ||
			containsAll(got.Status.LastFailureSummary, "secret-vap-tok") {
			t.Fatalf("unexpected LastFailureSummary: %q", got.Status.LastFailureSummary)
		}
		var jsCheck jobsetv1alpha2.JobSet
		if err := c.Get(t.Context(), types.NamespacedName{Namespace: testNamespace, Name: jsName}, &jsCheck); !apierrors.IsNotFound(err) {
			t.Fatalf("expected JobSet to be deleted on terminal fast-fail, got err=%v", err)
		}
	})

	t.Run("deterministic child Job PodSecurity FailedCreate fast-fails", func(t *testing.T) {
		tk := task("psa-reject", 1, 0)
		tk.Spec.FaultTolerance = trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))}
		tk.Status.Round = 1
		tk.Status.StartedRound = 1
		tk.Status.Phase = trainingv1alpha1.PhaseStarting
		tk.Status.StartingSince = timePtr(fixedNow.Add(-10 * time.Second))

		jsName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
		js := &jobsetv1alpha2.JobSet{
			Name:      jsName,
			Namespace: testNamespace,
			UID:       types.UID("uid-js-psa"),
			Labels:    render.ObjectLabels(tk.Name, render.Round{RunID: 1, Round: 1}),
		}
		job := &batchv1.Job{
			Name:      jsName + "-node-0",
			Namespace: testNamespace,
			UID:       types.UID("uid-job-psa"),
			Labels:    map[string]string{jobsetv1alpha2.JobSetNameKey: jsName},
		}
		ev := &corev1.Event{
			Name:      "job-psa-ev",
			Namespace: testNamespace,
			Type:      corev1.EventTypeWarning,
			Reason:    reasonFailedCreate,
			Message:   `Error creating: pods "psa-reject-r1-1-node-0-" is forbidden: violates PodSecurity "baseline:latest"`,
			InvolvedObject: corev1.ObjectReference{
				Kind: "Job", Namespace: testNamespace, Name: job.Name, UID: job.UID,
			},
			LastTimestamp: metav1.NewTime(fixedNow.Add(-1 * time.Second)),
		}
		ownRoundJobs([]client.Object{tk, js})
		s := testScheme(t)
		c := withEventFieldIndexes(fake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
			WithObjects(tk, js, job, ev)).Build()
		r := &TrainTaskReconciler{
			Client:    c,
			APIReader: c,
			Scheme:    s,
			Now:       func() time.Time { return fixedNow },
		}

		reconcileOnce(t, r, tk.Name)
		got := getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseFailed ||
			got.Status.Reason != trainingv1alpha1.ReasonRestartsExhausted {
			t.Fatalf("got phase=%s reason=%s, want Failed(RestartsExhausted)", got.Status.Phase, got.Status.Reason)
		}
		if !containsAll(got.Status.LastFailureSummary, "violates PodSecurity") {
			t.Fatalf("unexpected LastFailureSummary: %q", got.Status.LastFailureSummary)
		}
	})

	t.Run("transient quota error surfaces in Starting without fast-failing", func(t *testing.T) {
		tk := task("quota-wait", 1, 0)
		tk.Spec.FaultTolerance = trainingv1alpha1.FaultTolerance{AutoRestart: new(false), MaxRestarts: new(int32(0))}
		tk.Status.Round = 1
		tk.Status.StartedRound = 1
		tk.Status.Phase = trainingv1alpha1.PhaseStarting
		tk.Status.StartingSince = timePtr(fixedNow.Add(-10 * time.Second))

		jsName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
		js := &jobsetv1alpha2.JobSet{
			Name:      jsName,
			Namespace: testNamespace,
			UID:       types.UID("uid-js-quota"),
			Labels:    render.ObjectLabels(tk.Name, render.Round{RunID: 1, Round: 1}),
		}
		ev := &corev1.Event{
			Name:      "js-quota-ev",
			Namespace: testNamespace,
			Type:      corev1.EventTypeWarning,
			Reason:    reasonJobCreationFailed,
			Message:   `job "` + jsName + `-node-0" creation failed with error: jobs.batch "` + jsName + `-node-0" is forbidden: exceeded quota: namespace-quota`,
			InvolvedObject: corev1.ObjectReference{
				Kind: "JobSet", Namespace: testNamespace, Name: jsName, UID: js.UID,
			},
			LastTimestamp: metav1.NewTime(fixedNow.Add(-2 * time.Second)),
		}
		ownRoundJobs([]client.Object{tk, js})
		s := testScheme(t)
		c := withEventFieldIndexes(fake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
			WithObjects(tk, js, ev)).Build()
		r := &TrainTaskReconciler{
			Client:    c,
			APIReader: c,
			Scheme:    s,
			Now:       func() time.Time { return fixedNow },
		}

		res := reconcileOnce(t, r, tk.Name)
		got := getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseStarting {
			t.Fatalf("phase = %s, want Starting (transient quota error must not fast-fail)", got.Status.Phase)
		}
		if !containsAll(got.Status.Message, "exceeded quota") || !containsAll(got.Status.LastFailureSummary, "exceeded quota") {
			t.Fatalf("expected quota message surfaced, got msg=%q summary=%q", got.Status.Message, got.Status.LastFailureSummary)
		}
		if res.RequeueAfter != jobCreationCheckInterval {
			t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, jobCreationCheckInterval)
		}
	})

	t.Run("events RBAC forbidden degrades gracefully", func(t *testing.T) {
		tk := task("rbac-degrade", 1, 0)
		tk.Status.Round = 1
		tk.Status.StartedRound = 1
		tk.Status.Phase = trainingv1alpha1.PhaseStarting
		tk.Status.StartingSince = timePtr(fixedNow.Add(-10 * time.Second))

		jsName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
		js := &jobsetv1alpha2.JobSet{
			Name:      jsName,
			Namespace: testNamespace,
			UID:       types.UID("uid-js-rbac"),
			Labels:    render.ObjectLabels(tk.Name, render.Round{RunID: 1, Round: 1}),
		}
		ownRoundJobs([]client.Object{tk, js})
		s := testScheme(t)
		c := withEventFieldIndexes(fake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
			WithObjects(tk, js).
			WithInterceptorFuncs(interceptor.Funcs{
				List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, isEv := list.(*corev1.EventList); isEv {
						return apierrors.NewForbidden(schema.GroupResource{Resource: "events"}, "", nil)
					}
					return cl.List(ctx, list, opts...)
				},
			})).Build()
		r := &TrainTaskReconciler{
			Client:    c,
			APIReader: c,
			Scheme:    s,
			Now:       func() time.Time { return fixedNow },
		}

		res := reconcileOnce(t, r, tk.Name)
		got := getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseStarting {
			t.Fatalf("phase = %s, want Starting on RBAC degrade", got.Status.Phase)
		}
		if res.RequeueAfter != jobCreationCheckInterval {
			t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, jobCreationCheckInterval)
		}
	})
}

func containsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		if !strings.Contains(s, sub) {
			return false
		}
	}
	return true
}
