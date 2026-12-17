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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrl "sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/adapters/workspace"
	"github.com/scclabs/training/internal/render"
)

const (
	testFlavorName       = "h100-8x"
	testFlavorMem512     = "512Gi"
	testFlavorH100       = "h100"
	testGPUKey           = "nvidia.com/gpu"
	testNameKey          = "name"
	testModeKey          = "mode"
	testCPUKey           = "cpu"
	testMemKey           = "memory"
	testSpecKey          = "spec"
	testMem1Gi           = "1Gi"
	testPriorityOnDemand = "ws-ondemand"
	testRoleLeader       = "leader"
	testRoleCompute      = "compute"
)

// freshTask is a TrainTask that has not started a round yet.
func freshTask(name string, workers, gpus int32) *trainingv1alpha1.TrainTask {
	tk := task(name, workers, gpus)
	tk.Status = trainingv1alpha1.TrainTaskStatus{RunID: 1, Round: 1}
	return tk
}

func flavorWithSpec(name string, spec map[string]any) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "InstanceType",
		"metadata":   map[string]any{testNameKey: name},
		"spec":       spec,
	}}
	obj.SetGroupVersionKind(workspace.InstanceTypeGVK)
	return obj
}

// flavor builds the cluster-scoped workspace InstanceType the tests reference,
// matching workspace.scclabs.dev/v1alpha1 InstanceTypeSpec.
func flavor(name string) *unstructured.Unstructured {
	return flavorWithSpec(name, map[string]any{
		"cpu":              "64",
		"memory":           testFlavorMem512,
		"gpu":              int64(8),
		"gpuModel":         testFlavorH100,
		"ephemeralStorage": "2Ti",
		"rdma": map[string]any{
			testModeKey: render.RDMAModeHostNetwork,
			"resources": map[string]any{
				"rdma/hca": "1",
			},
		},
		"nodeSelector": map[string]any{"scclabs.dev/pool": "bare-metal"},
		"tolerations": []any{
			map[string]any{
				"key": testGPUKey, "operator": "Exists", "effect": "NoSchedule",
			},
		},
	})
}

func cpuFlavor(name string) *unstructured.Unstructured {
	return flavorWithSpec(name, map[string]any{
		"cpu":    "16",
		"memory": "61Gi",
	})
}

// The flavor seeds the rendered worker pod and is recorded in status, while the
// stored spec keeps the user's bytes.
func TestInstanceTypeRefSeedsWorkerShape(t *testing.T) {
	tk := freshTask("flavored", 2, 1)
	tk.Spec.InstanceTypeRef = testFlavorName
	tk.Spec.NodeSelector = map[string]string{"topology.kubernetes.io/zone": "z1"}
	r, c := newReconciler(t, tk, flavor(testFlavorName))

	reconcileOnce(t, r, tk.Name)

	var rt trainerv1alpha1.TrainingRuntime
	err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt)
	if err != nil {
		t.Fatalf("get training runtime: %v", err)
	}
	pod := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	container := pod.Containers[0]
	if got := container.Resources.Requests.Cpu().String(); got != "64" {
		t.Fatalf("cpu request = %q, want the flavor's 64", got)
	}
	if got := container.Resources.Requests.Memory().String(); got != testFlavorMem512 {
		t.Fatalf("memory request = %q", got)
	}
	if gpu := container.Resources.Requests[corev1.ResourceName(testGPUKey)]; gpu.Value() != 8 {
		t.Fatalf("gpu request = %d, want 8", gpu.Value())
	}
	if pod.NodeSelector["scclabs.dev/pool"] != "bare-metal" || pod.NodeSelector["topology.kubernetes.io/zone"] != "z1" {
		t.Fatalf("nodeSelector = %v", pod.NodeSelector)
	}
	if pod.NodeSelector["nvidia.com/gpu.product"] != testFlavorH100 {
		t.Fatalf("nodeSelector = %v, want the flavor gpuType", pod.NodeSelector)
	}
	if len(pod.Tolerations) == 0 || pod.Tolerations[0].Key != testGPUKey {
		t.Fatalf("tolerations = %+v", pod.Tolerations)
	}
	podMeta := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	if podMeta.Labels[render.LabelInstanceType] != testFlavorName {
		t.Fatalf("labels = %v", podMeta.Labels)
	}

	got := getTask(t, c, tk.Name)
	if got.Status.InstanceType != testFlavorName {
		t.Fatalf("status.instanceType = %q", got.Status.InstanceType)
	}
	if got.Status.Resources == nil || got.Status.Resources.GPUsPerWorker != 8 ||
		got.Status.Resources.CPU != "64" || got.Status.Resources.Memory != testFlavorMem512 {
		t.Fatalf("status.resources = %+v, want resolved 64C/512Gi/8GPU", got.Status.Resources)
	}
	if got.Status.GPUType != testFlavorH100 {
		t.Fatalf("status.gpuType = %q, want %s", got.Status.GPUType, testFlavorH100)
	}
	if got.Spec.Resources.CPU != "4" || got.Spec.Resources.GPUsPerWorker != 1 {
		t.Fatalf("stored spec = %+v, want the user's bytes untouched", got.Spec.Resources)
	}
	if got.Status.Phase != trainingv1alpha1.PhaseStarting && got.Status.Phase != trainingv1alpha1.PhaseQueued {
		t.Fatalf("phase = %q, want the task to start", got.Status.Phase)
	}
}

func TestInstanceTypeRefCPUOnlyOverridesDefaultGPU(t *testing.T) {
	tk := freshTask("cpu-flavored", 1, 1)
	tk.Spec.InstanceTypeRef = "cpu-16c61g"
	r, c := newReconciler(t, tk, cpuFlavor("cpu-16c61g"))

	reconcileOnce(t, r, tk.Name)

	var rt trainerv1alpha1.TrainingRuntime
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt); err != nil {
		t.Fatalf("get training runtime: %v", err)
	}
	container := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0]
	if _, hasGPU := container.Resources.Requests[corev1.ResourceName(testGPUKey)]; hasGPU {
		t.Fatalf("CPU-only flavor unexpectedly requested GPU: %+v", container.Resources.Requests)
	}
	if got := container.Resources.Requests.Cpu().String(); got != "16" {
		t.Fatalf("cpu request = %q, want 16", got)
	}
	got := getTask(t, c, tk.Name)
	if got.Status.Resources == nil || got.Status.Resources.GPUsPerWorker != 0 {
		t.Fatalf("status.resources = %+v, want gpusPerWorker=0", got.Status.Resources)
	}
}

// A reference that does not resolve holds the task instead of starting workers
// with the wrong hardware, and resumes once the flavor exists.
func TestInstanceTypeRefMissingHoldsTask(t *testing.T) {
	tk := freshTask("unflavored", 1, 1)
	tk.Spec.InstanceTypeRef = testFlavorName
	r, c := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase == trainingv1alpha1.PhaseStarting || got.Status.StartedRound != 0 {
		t.Fatalf("phase = %q startedRound = %d, want the task held", got.Status.Phase, got.Status.StartedRound)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionInstanceTypeReady)
	if cond == nil || cond.Reason != "InstanceTypeUnavailable" {
		t.Fatalf("condition = %+v", cond)
	}
	var rt trainerv1alpha1.TrainingRuntime
	err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("training runtime exists (%v), want none", err)
	}

	if err := c.Create(context.Background(), flavor(testFlavorName)); err != nil {
		t.Fatalf("create flavor: %v", err)
	}
	reconcileOnce(t, r, tk.Name)

	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt); err != nil {
		t.Fatalf("training runtime not created after the flavor appeared: %v", err)
	}
	got = getTask(t, c, tk.Name)
	if got.Status.InstanceType != testFlavorName || got.Status.StartedRound != 1 {
		t.Fatalf("status = %+v", got.Status)
	}
	if cond := meta.FindStatusCondition(got.Status.Conditions, ConditionInstanceTypeReady); cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("condition = %+v", cond)
	}
}

// The cluster-wide mapping only enqueues tasks that reference the changed flavor.
func TestTasksForInstanceType(t *testing.T) {
	tk := freshTask("mapped", 1, 1)
	tk.Spec.InstanceTypeRef = testFlavorName
	r, c := newReconciler(t, tk)

	reqs := r.tasksForFlavor(context.Background(), flavor(testFlavorName))
	if len(reqs) != 1 || reqs[0].Name != tk.Name || reqs[0].Namespace != testNamespace {
		t.Fatalf("requests = %+v", reqs)
	}
	if reqs := r.tasksForFlavor(context.Background(), flavor("other")); len(reqs) != 0 {
		t.Fatalf("requests = %+v, want none for an unreferenced flavor", reqs)
	}
	_ = c
}

func testWorkspace(defaultIT string) *unstructured.Unstructured {
	compute := map[string]any{"instanceTypePolicy": "Strict"}
	if defaultIT != "" {
		compute["defaultInstanceType"] = defaultIT
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		testSpecKey: map[string]any{"compute": compute},
		"status":    map[string]any{"namespace": testNamespace},
	}}
	obj.SetGroupVersionKind(workspace.WorkspaceGVK)
	obj.SetName(testNamespace)
	return obj
}

func pinnedCPUFlavor(name, host string) *unstructured.Unstructured {
	return flavorWithSpec(name, map[string]any{
		testCPUKey:         "2",
		testMemKey:         "4Gi",
		"ephemeralStorage": "20Gi",
		"nodeSelector": map[string]any{
			"kubernetes.io/hostname":          host,
			"workspace.scclabs.dev/gpu-model": "5090",
		},
		"tolerations": []any{
			map[string]any{"key": "scclabs.dev/vgpu", "operator": "Exists", "effect": "NoSchedule"},
		},
	})
}

// A Plain-framework TrainTask omitting spec.instanceTypeRef in a Workspace with
// defaultInstanceType must expand the flavor into TrainingRuntime upfront (including
// hostname nodeSelector and resources) and skip conflicting default priority-class
// injection on Workspace-managed queues.
func TestWorkspaceDefaultInstanceTypePlainFrameworkAndQueuePriority(t *testing.T) {
	const defaultIT = "cpu-2c4g"
	const pinnedHost = "gn-10-243-145-103"

	tk := freshTask("plain-default-it", 1, 0)
	tk.Labels = map[string]string{render.QueueNameLabel: "reserved"}
	tk.Spec.Framework = trainingv1alpha1.FrameworkPlain
	tk.Spec.Resources = trainingv1alpha1.WorkerResources{GPUsPerWorker: 0, CPU: "1", Memory: testMem1Gi}

	r, c := newReconciler(t, tk, testWorkspace(defaultIT), pinnedCPUFlavor(defaultIT, pinnedHost))
	r.GuaranteedPriorityClass = testPriorityOnDemand
	r.SpotPriorityClass = "ws-spot"

	reconcileOnce(t, r, tk.Name)

	roundName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	var rt trainerv1alpha1.TrainingRuntime
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: roundName}, &rt); err != nil {
		t.Fatalf("get training runtime: %v", err)
	}
	podMeta := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	podSpec := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if podSpec.NodeSelector[render.HostnameLabel] != pinnedHost {
		t.Fatalf("TrainingRuntime nodeSelector = %v, want pinned host %s", podSpec.NodeSelector, pinnedHost)
	}
	if got := podSpec.Containers[0].Resources.Requests.Cpu().String(); got != "2" {
		t.Fatalf("TrainingRuntime cpu = %q, want default flavor 2", got)
	}
	if got := podSpec.Containers[0].Resources.Requests.Memory().String(); got != "4Gi" {
		t.Fatalf("TrainingRuntime memory = %q, want default flavor 4Gi", got)
	}
	if got := podSpec.Containers[0].Resources.Requests[corev1.ResourceEphemeralStorage]; got.String() != "20Gi" {
		t.Fatalf("TrainingRuntime ephemeralStorage = %q, want 20Gi", got.String())
	}
	if podMeta.Labels[render.LabelInstanceType] != defaultIT {
		t.Fatalf("TrainingRuntime pod labels = %v, want %s=%s", podMeta.Labels, render.LabelInstanceType, defaultIT)
	}

	var tj trainerv1alpha1.TrainJob
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: roundName}, &tj); err != nil {
		t.Fatalf("get train job: %v", err)
	}
	if tj.Labels[render.LabelInstanceType] != defaultIT {
		t.Fatalf("TrainJob labels = %v, want instance-type %s", tj.Labels, defaultIT)
	}
	if _, hasPC := tj.Labels[render.KueueWorkloadPriorityClassLabel]; hasPC {
		t.Fatalf("Workspace-managed queue must not stamp conflicting priority-class label: %v", tj.Labels)
	}

	got := getTask(t, c, tk.Name)
	if got.Spec.InstanceTypeRef != "" {
		t.Fatalf("stored spec.instanceTypeRef mutated to %q, want empty", got.Spec.InstanceTypeRef)
	}
	if got.Status.InstanceType != defaultIT || got.Status.Resources == nil || got.Status.Resources.CPU != "2" {
		t.Fatalf("status = %+v, want resolved defaultInstanceType %s", got.Status, defaultIT)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionInstanceTypeReady)
	if cond == nil || cond.Status != metav1.ConditionTrue || !strings.Contains(cond.Message, "default InstanceType") {
		t.Fatalf("InstanceTypeReady condition = %+v", cond)
	}
}

func TestWorkspaceDefaultInstanceTypeMultiRoleFallback(t *testing.T) {
	const defaultIT = "cpu-2c4g"
	const pinnedHost = "gn-10-243-145-103"

	tk := freshTask("multirole-default-it", 1, 0)
	tk.Spec.Framework = trainingv1alpha1.FrameworkRay
	tk.Spec.Roles = []trainingv1alpha1.RoleSpec{
		{
			Name:      testRoleLeader,
			Replicas:  1,
			Command:   []string{"echo leader"},
			Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: 0, CPU: "1", Memory: testMem1Gi},
		},
		{
			Name:            testRoleCompute,
			Replicas:        1,
			Command:         []string{"echo compute"},
			InstanceTypeRef: testFlavorName,
		},
	}

	r, c := newReconciler(t, tk, testWorkspace(defaultIT), pinnedCPUFlavor(defaultIT, pinnedHost), flavor(testFlavorName))
	reconcileOnce(t, r, tk.Name)

	roundName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	var rt trainerv1alpha1.TrainingRuntime
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: roundName}, &rt); err != nil {
		t.Fatalf("get training runtime: %v", err)
	}
	leaderPod := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	computePod := rt.Spec.Template.Spec.ReplicatedJobs[1].Template.Spec.Template.Spec
	if leaderPod.NodeSelector[render.HostnameLabel] != pinnedHost || leaderPod.Containers[0].Resources.Requests.Cpu().String() != "2" {
		t.Fatalf("leader pod did not receive default flavor: selector=%v req=%v", leaderPod.NodeSelector, leaderPod.Containers[0].Resources.Requests)
	}
	if computePod.Containers[0].Resources.Requests.Cpu().String() != "64" {
		t.Fatalf("compute pod did not keep explicit role flavor: req=%v", computePod.Containers[0].Resources.Requests)
	}
}

func TestNonWorkspaceNamespaceInjectsStandardKueuePriorityClass(t *testing.T) {
	tk := freshTask("standalone-kueue", 1, 1)
	tk.Labels = map[string]string{render.QueueNameLabel: "gpu-small"}
	r, c := newReconciler(t, tk)
	r.GuaranteedPriorityClass = testPriorityOnDemand

	reconcileOnce(t, r, tk.Name)

	roundName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	var tj trainerv1alpha1.TrainJob
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: roundName}, &tj); err != nil {
		t.Fatalf("get train job: %v", err)
	}
	if got := tj.Labels[render.KueueWorkloadPriorityClassLabel]; got != testPriorityOnDemand {
		t.Fatalf("priority-class label = %q (all=%v), want %s", got, tj.Labels, testPriorityOnDemand)
	}
}

func TestAdmissionRejectionSurfacedInStatusAndReplacesStaleRuntime(t *testing.T) {
	const defaultIT = "cpu-2c4g"
	const pinnedHost = "gn-10-243-145-103"

	tk := &trainingv1alpha1.TrainTask{
		Name:      "admission-denied",
		Namespace: testNamespace,
		UID:       "uid-admission-denied",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Framework: trainingv1alpha1.FrameworkPlain,
			Image:     "example/train:latest",
			Command:   []string{"echo hi"},
			Workers:   1,
			RunID:     1,
			Resources: trainingv1alpha1.WorkerResources{
				GPUsPerWorker: 0, CPU: "1", Memory: testMem1Gi,
			},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				QueueTimeoutSeconds: 3600,
			},
		},
	}

	rejectCreate := true
	rtDeletes := 0
	ws := testWorkspace("")
	s := testScheme(t)
	c := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
		WithObjects(tk, ws, pinnedCPUFlavor(defaultIT, pinnedHost)).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, isTJ := obj.(*trainerv1alpha1.TrainJob); isTJ && rejectCreate {
					return apierrors.NewForbidden(
						schema.GroupResource{Group: "trainer.kubeflow.org", Resource: "trainjobs"},
						obj.GetName(),
						apierrors.NewBadRequest(`admission webhook "00-mworkload.workspace.scclabs.dev" denied the request: TrainJob must specify workspace.scclabs.dev/instance-type in labels`),
					)
				}
				return cl.Create(ctx, obj, opts...)
			},
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, isRT := obj.(*trainerv1alpha1.TrainingRuntime); isRT {
					rtDeletes++
				}
				return cl.Delete(ctx, obj, opts...)
			},
		})).Build()

	rec := events.NewFakeRecorder(10)
	r := &TrainTaskReconciler{
		Client:         c,
		Scheme:         s,
		Recorder:       rec,
		FlavorResolver: &workspace.Resolver{Client: c},
		Now:            func() time.Time { return fixedNow },
		BackoffJitter:  func(d time.Duration) time.Duration { return d },
	}

	req := ctrl.Request{Namespace: testNamespace, Name: tk.Name}
	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("admission rejection must not return unhandled reconcile error: %v", err)
	}
	if res.RequeueAfter != admissionRetryInterval {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, admissionRetryInterval)
	}

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseQueued {
		t.Fatalf("phase = %q, want Queued", got.Status.Phase)
	}
	if !strings.HasPrefix(got.Status.Message, "Admission rejected: ") ||
		!strings.Contains(got.Status.Message, "workspace.scclabs.dev/instance-type") {
		t.Fatalf("status.message = %q, want admission rejection detail", got.Status.Message)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionQueued)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != ConditionReasonAdmissionRejected {
		t.Fatalf("Queued condition = %+v, want False/%s", cond, ConditionReasonAdmissionRejected)
	}

	// TrainingRuntime is retained with its spec hash so retries do not trigger a Delete watch hot-loop.
	roundName := render.Names(tk.Name, render.Round{RunID: 1, Round: 1})
	var rt trainerv1alpha1.TrainingRuntime
	if getErr := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: roundName}, &rt); getErr != nil {
		t.Fatalf("expected owned TrainingRuntime to remain intact, got err=%v", getErr)
	}
	initialHash := rt.Annotations[runtimeSpecHashAnnotation]
	if initialHash == "" {
		t.Fatal("expected TrainingRuntime to carry runtimeSpecHashAnnotation")
	}

	// One Warning event emitted; repeat reconcile with unchanged spec must not delete runtime or duplicate events.
	if len(rec.Events) != 1 {
		t.Fatalf("events count = %d, want 1", len(rec.Events))
	}
	ev := <-rec.Events
	if !strings.Contains(ev, ConditionReasonAdmissionRejected) {
		t.Fatalf("event = %q, want %s", ev, ConditionReasonAdmissionRejected)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("repeat reconcile: %v", err)
	}
	if rtDeletes != 0 {
		t.Fatalf("unchanged retry unexpectedly deleted TrainingRuntime %d time(s)", rtDeletes)
	}
	if len(rec.Events) != 0 {
		t.Fatalf("expected duplicate rejection event to be suppressed, got %d", len(rec.Events))
	}

	// Once the Workspace gains defaultInstanceType and admission succeeds, the stale TrainingRuntime
	// must be replaced with the new flavor shape before TrainJob creation.
	updatedWS := testWorkspace(defaultIT)
	updatedWS.SetResourceVersion(ws.GetResourceVersion())
	if err := c.Update(context.Background(), updatedWS); err != nil {
		t.Fatalf("update workspace: %v", err)
	}
	rejectCreate = false
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("recovery reconcile: %v", err)
	}
	if rtDeletes != 1 {
		t.Fatalf("stale TrainingRuntime deletes = %d, want 1 replacement", rtDeletes)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: roundName}, &rt); err != nil {
		t.Fatalf("get replaced TrainingRuntime: %v", err)
	}
	if rt.Annotations[runtimeSpecHashAnnotation] == initialHash {
		t.Fatalf("replaced TrainingRuntime hash did not change: %q", initialHash)
	}
	podSpec := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if podSpec.NodeSelector[render.HostnameLabel] != pinnedHost || podSpec.Containers[0].Resources.Requests.Cpu().String() != "2" {
		t.Fatalf("replaced TrainingRuntime missing defaultInstanceType shape: sel=%v req=%v",
			podSpec.NodeSelector, podSpec.Containers[0].Resources.Requests)
	}
	got = getTask(t, c, tk.Name)
	if got.Status.Phase != trainingv1alpha1.PhaseStarting || got.Status.StartedRound != 1 || got.Status.InstanceType != defaultIT {
		t.Fatalf("recovered status = phase:%q startedRound:%d it:%q, want Starting/1/%s",
			got.Status.Phase, got.Status.StartedRound, got.Status.InstanceType, defaultIT)
	}
}
