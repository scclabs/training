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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

// capturingRecorder captures related object references and annotations on Events for assertion.
type capturedEvent struct {
	related     runtime.Object
	eventType   string
	reason      string
	message     string
	annotations map[string]string
}

type capturingRecorder struct {
	events []capturedEvent
}

func (c *capturingRecorder) Eventf(regarding, related runtime.Object, eventtype, reason, _ string, note string, args ...any) {
	_ = regarding
	c.events = append(c.events, capturedEvent{
		related:   related,
		eventType: eventtype,
		reason:    reason,
		message:   fmt.Sprintf(note, args...),
	})
}

func (c *capturingRecorder) AnnotatedEventf(regarding, related runtime.Object, annotations map[string]string, eventtype, reason, action, note string, args ...any) {
	_ = regarding
	c.events = append(c.events, capturedEvent{
		related:     related,
		eventType:   eventtype,
		reason:      reason,
		message:     fmt.Sprintf(note, args...),
		annotations: annotations,
	})
}

// TestSyncRoleSpecsFromMutatedJobSet verifies zero-coupling readback after an external
// Mutating Webhook expands role.podLabels into container resources & nodeSelector,
// and confirms 0-GPU CPU tasks never churn status patches on repeated reconciles.
func TestSyncRoleSpecsFromMutatedJobSet(t *testing.T) {
	tk := &trainingv1alpha1.TrainTask{
		Name:      "webhook-mutated",
		Namespace: testNamespace,
		UID:       types.UID("uid-webhook-mutated"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: testTrainImage,
			RunID: 1,
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      testRoleActor,
					Replicas:  2,
					Script:    "echo actor",
					PodLabels: map[string]string{"platform.example.com/flavor": "gpu-h800-8x"},
				},
				{
					Name:      testRoleSandbox,
					Replicas:  4,
					Script:    "echo sandbox",
					PodLabels: map[string]string{"platform.example.com/flavor": "cpu-16c"},
				},
			},
		},
	}

	var statusPatchCount atomic.Int32
	s := testScheme(t)
	c := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
		WithObjects(tk).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if js, ok := obj.(*jobsetv1alpha2.JobSet); ok {
					// Simulate an external Mutating Webhook reading each ReplicatedJob's podLabels.
					for i := range js.Spec.ReplicatedJobs {
						rj := &js.Spec.ReplicatedJobs[i]
						flavor := rj.Template.Spec.Template.Labels["platform.example.com/flavor"]
						switch flavor {
						case "gpu-h800-8x":
							res := corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("64"),
								corev1.ResourceMemory: resource.MustParse("512Gi"),
								render.GPUKey:         resource.MustParse("8"),
							}
							rj.Template.Spec.Template.Spec.Containers[0].Resources = corev1.ResourceRequirements{
								Requests: res, Limits: res,
							}
							rj.Template.Spec.Template.Spec.NodeSelector = map[string]string{
								"platform.example.com/gpu-model": "NVIDIA-H800",
							}
						case "cpu-16c":
							res := corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("16"),
								corev1.ResourceMemory: resource.MustParse("64Gi"),
							}
							rj.Template.Spec.Template.Spec.Containers[0].Resources = corev1.ResourceRequirements{
								Requests: res, Limits: res,
							}
						}
					}
				}
				return cl.Create(ctx, obj, opts...)
			},
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if _, ok := obj.(*trainingv1alpha1.TrainTask); ok && sub == "status" {
					statusPatchCount.Add(1)
				}
				return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
			},
		})).Build()

	r := &TrainTaskReconciler{
		Client:                   c,
		Scheme:                   s,
		PassthroughLabelPrefixes: []string{"platform.example.com/"},
		GPUResourceNames:         []string{string(render.GPUKey)},
		GPULabels:                []string{"platform.example.com/gpu-model", render.GPULabel},
		DefaultWorkerCPU:         "",
		DefaultWorkerMemory:      "",
		Now:                      func() time.Time { return fixedNow },
	}

	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.ResolvedTotalGPUs != 16 {
		t.Fatalf("ResolvedTotalGPUs = %d, want 16 (2x8)", got.Status.ResolvedTotalGPUs)
	}
	if len(got.Status.Roles) != 2 {
		t.Fatalf("len(status.roles) = %d, want 2", len(got.Status.Roles))
	}
	if got.Status.Roles[0].Name != "actor" || got.Status.Roles[0].GPUs != 8 || got.Status.Roles[0].GPUType != "NVIDIA-H800" {
		t.Fatalf("actor role status = %+v, want GPUs=8 GPUType=NVIDIA-H800", got.Status.Roles[0])
	}
	if got.Status.Roles[1].Name != "sandbox" || got.Status.Roles[1].GPUs != 0 || got.Status.Roles[1].GPUType != "" {
		t.Fatalf("sandbox role status = %+v, want GPUs=0 GPUType=''", got.Status.Roles[1])
	}
	cpuQty := got.Status.Roles[1].Resources[corev1.ResourceCPU]
	if cpuQty.String() != "16" {
		t.Fatalf("sandbox cpu = %v, want 16", cpuQty.String())
	}

	// Verify 0-GPU pure CPU task does not issue redundant status patches on repeated reconciles.
	cpuTask := &trainingv1alpha1.TrainTask{
		Name:      "pure-cpu-idempotent",
		Namespace: testNamespace,
		UID:       types.UID("uid-pure-cpu"),
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  "example/train:v1",
			Script: "echo cpu",
			RunID:  1,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      testRoleWorker,
				Replicas:  1,
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")},
			}},
		},
	}
	if err := c.Create(context.Background(), cpuTask); err != nil {
		t.Fatal(err)
	}
	statusPatchCount.Store(0)
	reconcileOnce(t, r, cpuTask.Name) // 1: create JobSet -> Starting
	reconcileOnce(t, r, cpuTask.Name) // 2: observe Starting (WorkerSummary populated)
	patchesAfterObserve := statusPatchCount.Load()
	reconcileOnce(t, r, cpuTask.Name) // 3: steady state -> must be 0 extra patches
	reconcileOnce(t, r, cpuTask.Name) // 4: steady state -> must be 0 extra patches
	if statusPatchCount.Load() != patchesAfterObserve {
		t.Fatalf("0-GPU task issued %d extra status patches in steady state, want 0", statusPatchCount.Load()-patchesAfterObserve)
	}
}

// TestDebugHoldingStartupProbeAndCustomStartupTimeout verifies that an active startupProbe
// (cs.Started == false) never falsely triggers DebugHolding, and that custom
// faultTolerance.startupTimeoutSeconds + readyCheck adaptive startup windows work cleanly.
func TestDebugHoldingStartupProbeAndCustomStartupTimeout(t *testing.T) {
	t.Run("startupProbe in progress never triggers DebugHolding", func(t *testing.T) {
		tk := task("probe-debug", 1, 0)
		tk.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
		tk.Spec.Roles[0].ReadyCheck = &trainingv1alpha1.ReadyCheckSpec{
			TCPSocket:           &trainingv1alpha1.TCPSocketProbeSpec{Port: 6379},
			InitialDelaySeconds: 10,
			PeriodSeconds:       10,
			FailureThreshold:    30,
		}
		tk.Status.Phase = trainingv1alpha1.PhaseStarting
		tk.Status.Round = 1
		tk.Status.StartedRound = 1
		tk.Status.StartingSince = timePtr(fixedNow.Add(-30 * time.Second))

		js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
		js.UID = types.UID("js-probe-dbg")
		pod := workerPod(tk.Name, 1, "gn-1")
		pod.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
		pod.Annotations = map[string]string{render.DebugHoldAnnotation: testBoolTrue}
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:    render.NodeContainerName,
			Ready:   false,
			Started: new(false), // startupProbe still running
			State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(fixedNow.Add(-20 * time.Second))}},
		}}

		r, c := newReconciler(t, tk, js, pod, gpuNode("gn-1", 8))
		reconcileOnce(t, r, tk.Name)
		got := getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseStarting {
			t.Fatalf("startupProbe in progress must remain Starting (not DebugHolding), got %s", got.Status.Phase)
		}

		// Once startupProbe passes (Started=true) and container fails (Ready=false), DebugHolding engages.
		pod.Status.ContainerStatuses[0].Started = new(true)
		if err := c.Status().Update(context.Background(), pod); err != nil {
			t.Fatal(err)
		}
		reconcileOnce(t, r, tk.Name)
		got = getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseDebugHolding {
			t.Fatalf("after Started=true and Ready=false expected DebugHolding, got %s", got.Status.Phase)
		}
	})

	t.Run("custom startupTimeoutSeconds and adaptive readyCheck window", func(t *testing.T) {
		tk := task("custom-timeout", 1, 0)
		tk.Spec.FaultTolerance.StartupTimeoutSeconds = new(int64(120))
		tk.Status.Phase = trainingv1alpha1.PhaseStarting
		tk.Status.Round = 1
		tk.Status.StartedRound = 1
		tk.Status.StartingSince = timePtr(fixedNow.Add(-150 * time.Second))

		js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
		pod := workerPod(tk.Name, 1, "gn-slow")
		pod.Status.Phase = corev1.PodPending
		r, c := newReconciler(t, tk, js, pod, gpuNode("gn-slow", 8))
		reconcileOnce(t, r, tk.Name)
		got := getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Reason != trainingv1alpha1.ReasonStartupCheckFailed {
			t.Fatalf("custom 120s timeout after 150s: got phase=%s reason=%s, want Recovering/StartupCheckFailed",
				got.Status.Phase, got.Status.Reason)
		}

		// Adaptive readyCheck window: initial(60) + period(15)*threshold(80) + 60 = 1320s > base 120s.
		tk2 := task("adaptive-timeout", 1, 0)
		tk2.Spec.FaultTolerance.StartupTimeoutSeconds = new(int64(120))
		tk2.Spec.Roles[0].ReadyCheck = &trainingv1alpha1.ReadyCheckSpec{
			TCPSocket:           &trainingv1alpha1.TCPSocketProbeSpec{Port: 8000},
			InitialDelaySeconds: 60,
			PeriodSeconds:       15,
			FailureThreshold:    80,
		}
		tk2.Status.Phase = trainingv1alpha1.PhaseStarting
		tk2.Status.Round = 1
		tk2.Status.StartedRound = 1
		tk2.Status.StartingSince = timePtr(fixedNow.Add(-1000 * time.Second))

		js2 := render.JobSet(tk2, render.Round{RunID: 1, Round: 1}, render.Options{})
		pod2 := workerPod(tk2.Name, 1, "gn-vllm")
		pod2.Status.Phase = corev1.PodRunning
		pod2.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		pod2.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:    render.NodeContainerName,
			Ready:   false,
			Started: new(false),
			State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(fixedNow.Add(-900 * time.Second))}},
		}}
		r2, c2 := newReconciler(t, tk2, js2, pod2, gpuNode("gn-vllm", 8))
		reconcileOnce(t, r2, tk2.Name)
		got2 := getTask(t, c2, tk2.Name)
		if got2.Status.Phase != trainingv1alpha1.PhaseStarting {
			t.Fatalf("adaptive readyCheck window (1320s) must keep Starting at 1000s, got %s", got2.Status.Phase)
		}
	})
}

// TestDependsOnCompletePodRestartFastFailAndSuccessPolicyAny covers staged dependsOn
// lifecycle + downstream timeout, Pod-level self-healing + latestPodsPerIndex,
// fastFailExitCodes immediate terminal failure, and SuccessPolicy: Any convergence.
func TestDependsOnCompletePodRestartFastFailAndSuccessPolicyAny(t *testing.T) {
	t.Run("dependsOn Complete enters Running on root ready and guards downstream pod timeout", func(t *testing.T) {
		tk := &trainingv1alpha1.TrainTask{
			Name: "dag-task", Namespace: testNamespace, UID: types.UID("uid-dag"),
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image: testTrainImage,
				RunID: 1,
				FaultTolerance: trainingv1alpha1.FaultTolerance{
					AutoRestart:           new(true),
					MaxRestarts:           new(int32(2)),
					StartupTimeoutSeconds: new(int64(120)),
				},
				Roles: []trainingv1alpha1.RoleSpec{
					{Name: testRolePrep, Replicas: 1, Script: "echo prep"},
					{
						Name:      "train",
						Replicas:  1,
						Script:    "echo train",
						DependsOn: []trainingv1alpha1.RoleDependencySpec{{Role: testRolePrep, Status: trainingv1alpha1.RoleDependencyComplete}},
					},
				},
			},
			Status: trainingv1alpha1.TrainTaskStatus{
				Phase:         trainingv1alpha1.PhaseStarting,
				RunID:         1,
				Round:         1,
				StartedRound:  1,
				StartingSince: timePtr(fixedNow.Add(-10 * time.Second)),
			},
		}
		js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
		js.UID = types.UID("uid-js-dag")

		prepPod := workerPod(tk.Name, 1, "gn-1")
		prepPod.Name = tk.Name + "-prep-0-0"
		prepPod.Labels[render.RoleLabel] = testRolePrep
		prepPod.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
		prepPod.Status.Phase = corev1.PodSucceeded

		r, c := newReconciler(t, tk, js, prepPod, gpuNode("gn-1", 8))
		reconcileOnce(t, r, tk.Name)
		got := getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseRunning {
			t.Fatalf("root role complete should transition dependsOn task to Running, got %s", got.Status.Phase)
		}

		// Downstream train pod sits Pending past its 120s startup timeout (anchored on CreationTimestamp).
		trainPod := workerPod(tk.Name, 1, "gn-2")
		trainPod.Name = tk.Name + "-train-0-0"
		trainPod.Labels[render.RoleLabel] = "train"
		trainPod.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
		trainPod.CreationTimestamp = metav1.NewTime(fixedNow.Add(-180 * time.Second))
		trainPod.Status.Phase = corev1.PodPending
		if err := c.Create(context.Background(), trainPod); err != nil {
			t.Fatal(err)
		}
		if err := c.Create(context.Background(), gpuNode("gn-2", 8)); err != nil {
			t.Fatal(err)
		}

		reconcileOnce(t, r, tk.Name)
		got = getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseRecovering || got.Status.Reason != trainingv1alpha1.ReasonStartupCheckFailed {
			t.Fatalf("downstream pod timeout in Running: got phase=%s reason=%s, want Recovering/StartupCheckFailed",
				got.Status.Phase, got.Status.Reason)
		}
	})

	t.Run("restartPolicy Pod exempts transient PodFailed and normalizes duplicate index pods", func(t *testing.T) {
		tk := &trainingv1alpha1.TrainTask{
			Name: "pod-restart", Namespace: testNamespace, UID: types.UID("uid-pod-restart"),
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image: testTrainImage,
				RunID: 1,
				Roles: []trainingv1alpha1.RoleSpec{
					{Name: testRoleActor, Replicas: 1, Script: "echo actor"},
					{Name: testRoleSandbox, Replicas: 1, Script: "echo sb", RestartPolicy: trainingv1alpha1.RoleRestartPolicyPod, MaxPodFailures: new(int32(5))},
				},
			},
			Status: trainingv1alpha1.TrainTaskStatus{Phase: trainingv1alpha1.PhaseRunning, RunID: 1, Round: 1, StartedRound: 1},
		}
		js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
		js.UID = types.UID("uid-js-pod-restart")

		actorPod := workerPod(tk.Name, 1, "gn-1")
		actorPod.Name = tk.Name + "-actor-0-0"
		actorPod.Labels[render.RoleLabel] = testRoleActor
		actorPod.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
		actorPod.Labels[batchv1.JobCompletionIndexAnnotation] = "0"
		actorPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}

		failedSandbox := workerPod(tk.Name, 1, "gn-2")
		failedSandbox.Name = tk.Name + "-sandbox-0-0-aaa"
		failedSandbox.UID = types.UID("uid-sb-old")
		failedSandbox.CreationTimestamp = metav1.NewTime(fixedNow.Add(-30 * time.Second))
		failedSandbox.Labels[render.RoleLabel] = testRoleSandbox
		failedSandbox.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
		failedSandbox.Labels[batchv1.JobCompletionIndexAnnotation] = "0"
		failedSandbox.Status.Phase = corev1.PodFailed
		failedSandbox.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  render.NodeContainerName,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
		}}

		// Window 1: before replacement pod exists, PodFailed on Pod-restart role must NOT abort the round.
		r, c := newReconciler(t, tk, js, actorPod, failedSandbox, gpuNode("gn-1", 8), gpuNode("gn-2", 8))
		reconcileOnce(t, r, tk.Name)
		got := getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseRunning || got.Status.RestartCount != 0 {
			t.Fatalf("transient PodFailed on restartPolicy=Pod role aborted round: phase=%s restarts=%d",
				got.Status.Phase, got.Status.RestartCount)
		}

		// Window 2: replacement pod arrives for same (sandbox, 0) -> latestPodsPerIndex picks the healthy pod.
		healedSandbox := workerPod(tk.Name, 1, "gn-2")
		healedSandbox.Name = tk.Name + "-sandbox-0-0-bbb"
		healedSandbox.UID = types.UID("uid-sb-new")
		healedSandbox.CreationTimestamp = metav1.NewTime(fixedNow.Add(-5 * time.Second))
		healedSandbox.Labels[render.RoleLabel] = testRoleSandbox
		healedSandbox.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
		healedSandbox.Labels[batchv1.JobCompletionIndexAnnotation] = "0"
		healedSandbox.Status.Phase = corev1.PodRunning
		healedSandbox.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		if err := c.Create(context.Background(), healedSandbox); err != nil {
			t.Fatal(err)
		}
		reconcileOnce(t, r, tk.Name)
		got = getTask(t, c, tk.Name)
		if got.Status.WorkerSummary == nil || got.Status.WorkerSummary.Total != 2 || got.Status.WorkerSummary.Ready != 2 || got.Status.WorkerSummary.Failed != 0 {
			t.Fatalf("latestPodsPerIndex failed to deduplicate sandbox pods: %+v", got.Status.WorkerSummary)
		}
	})

	t.Run("fastFailExitCodes transitions directly to Failed without burning RestartCount", func(t *testing.T) {
		tk := task("fast-fail", 1, 0)
		tk.Spec.FaultTolerance.MaxRestarts = new(int32(5))
		tk.Spec.FaultTolerance.FastFailExitCodes = []int32{2, 127}
		tk.Status.StartedRound = 2
		js := render.JobSet(tk, render.Round{RunID: 1, Round: 2}, render.Options{})
		pod := workerPod(tk.Name, 2, "gn-ok")
		pod.Status = corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 2, Message: "SyntaxError: bad config"},
				},
			}},
		}
		r, c := newReconciler(t, tk, js, pod, gpuNode("gn-ok", 8))
		reconcileOnce(t, r, tk.Name)
		got := getTask(t, c, tk.Name)
		if got.Status.Phase != trainingv1alpha1.PhaseFailed || got.Status.Reason != trainingv1alpha1.ReasonFastFailExitCode {
			t.Fatalf("got phase=%s reason=%s, want Failed/FastFailExitCode", got.Status.Phase, got.Status.Reason)
		}
		if got.Status.RestartCount != 0 {
			t.Fatalf("fast-fail must not increment RestartCount, got %d", got.Status.RestartCount)
		}
	})

	t.Run("successPolicy Any prevents Preemption misclassification while non-winning role terminates", func(t *testing.T) {
		tk := &trainingv1alpha1.TrainTask{
			Name: "any-win", Namespace: testNamespace, UID: types.UID("uid-any-win"),
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image: testTrainImage,
				RunID: 1,
				SuccessPolicy: &trainingv1alpha1.SuccessPolicySpec{
					Operator:    trainingv1alpha1.SuccessPolicyOperatorAny,
					TargetRoles: []string{testRoleDriverA, testRoleDriverB},
				},
				Roles: []trainingv1alpha1.RoleSpec{
					{Name: testRoleDriverA, Replicas: 1, Script: "echo a"},
					{Name: testRoleDriverB, Replicas: 1, Script: "echo b"},
				},
			},
			Status: trainingv1alpha1.TrainTaskStatus{Phase: trainingv1alpha1.PhaseRunning, RunID: 1, Round: 1, StartedRound: 1},
		}
		js := render.JobSet(tk, render.Round{RunID: 1, Round: 1}, render.Options{})
		js.UID = types.UID("uid-js-any")

		podA := workerPod(tk.Name, 1, "gn-1")
		podA.Name = tk.Name + "-driver-a-0-0"
		podA.Labels[render.RoleLabel] = testRoleDriverA
		podA.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
		podA.Status.Phase = corev1.PodSucceeded

		delNow := metav1.NewTime(fixedNow)
		podB := workerPod(tk.Name, 1, "gn-2")
		podB.Name = tk.Name + "-driver-b-0-0"
		podB.Labels[render.RoleLabel] = testRoleDriverB
		podB.Labels[jobsetv1alpha2.JobSetUIDKey] = string(js.UID)
		podB.DeletionTimestamp = &delNow
		podB.Finalizers = []string{testHoldFinalizer}
		podB.Status.Phase = corev1.PodRunning

		r, c := newReconciler(t, tk, js, podA, podB, gpuNode("gn-1", 8), gpuNode("gn-2", 8))
		reconcileOnce(t, r, tk.Name)
		got := getTask(t, c, tk.Name)
		if got.Status.PreemptionCount != 0 || got.Status.Phase == trainingv1alpha1.PhaseRecovering {
			t.Fatalf("SuccessPolicy Any teardown misclassified as Preemption: phase=%s preemptions=%d",
				got.Status.Phase, got.Status.PreemptionCount)
		}
	})
}

// TestExtraNodeFaultPatternsAndStandardSuspectedNodeEvent verifies operator-supplied
// --extra-node-fault-patterns matching, Related: Node event emission, and transactional
// deferral across status patch conflicts.
func TestExtraNodeFaultPatternsAndStandardSuspectedNodeEvent(t *testing.T) {
	extra, err := ParseNodeFaultPatterns([]string{`(?i)xpu-fabric-fatal:\s*link down`})
	if err != nil {
		t.Fatalf("ParseNodeFaultPatterns: %v", err)
	}
	if _, err := ParseNodeFaultPatterns([]string{"[invalid-regex"}); err == nil {
		t.Fatal("expected error for invalid regex")
	}

	tk := task("xpu-fault", 1, 0)
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-xpu-7")
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: render.NodeContainerName,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 1,
					Message:  "FATAL: xpu-fabric-fatal: link down on port 3",
				},
			},
		}},
	}
	js := &jobsetv1alpha2.JobSet{
		Name: render.JobSetName(tk, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}

	// Use conflictClient so first status patch conflicts: SuspectedNodeFault must NOT fire until retry commits.
	c := conflictClient(t, tk, pod, js, gpuNode("gn-xpu-7", 8))
	r := reconcilerFor(t, c)
	rec := &capturingRecorder{}
	r.Recorder = rec
	r.ExtraNodeFaultPatterns = extra

	// Reconcile 1 conflicts -> 0 SuspectedNodeFault events emitted prematurely.
	reconcileOnce(t, r, tk.Name)
	for _, ev := range rec.events {
		if ev.reason == testSuspectedNodeFaultReason {
			t.Fatalf("SuspectedNodeFault must not be emitted before status patch commits: %+v", ev)
		}
	}

	// Reconcile 2 commits -> node excluded and exactly 1 SuspectedNodeFault event with Related: Node.
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-xpu-7" {
		t.Fatalf("excludedNodes = %v, want [gn-xpu-7]", got.Status.ExcludedNodes)
	}
	var matched []capturedEvent
	for _, ev := range rec.events {
		if ev.reason == testSuspectedNodeFaultReason {
			matched = append(matched, ev)
		}
	}
	if len(matched) != 1 {
		t.Fatalf("SuspectedNodeFault events = %d, want 1", len(matched))
	}
	relNode, ok := matched[0].related.(*corev1.Node)
	if !ok || relNode.Name != "gn-xpu-7" || !strings.Contains(matched[0].message, "xpu-fabric-fatal") {
		t.Fatalf("unexpected SuspectedNodeFault event: related=%T(%v) msg=%q",
			matched[0].related, matched[0].related, matched[0].message)
	}
}
