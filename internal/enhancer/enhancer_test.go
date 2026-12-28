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

package enhancer

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/diagnosis"
	"github.com/scclabs/training/internal/inject"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/policy"
)

const (
	testNS              = "ml-team"
	testDefaultNS       = "default"
	testJSName          = "kf-train-1"
	testNodeName        = "node"
	testHostfileOpenMPI = "OpenMPI"
	testImageBusybox    = "busybox"
	testWorkerRole      = "worker"
	testTrainerName     = "trainer"
	valEnforce          = "enforce"
	testAPIVersion      = "training.scclabs.dev/v1alpha1"
	testKindTrainTask   = "TrainTask"
	testTaskName        = "task-1"
)

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := batchv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := jobsetv1alpha2.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestResolvePolicyPrecedenceAndValidation(t *testing.T) {
	nsLabels := map[string]string{
		AnnEnabled:          valTrue,
		AnnPreflight:        "auto",
		AnnPreflightTimeout: "120",
		AnnGuardrails:       valEnforce,
	}
	meta := metav1.ObjectMeta{
		Name: "job-1",
		Annotations: map[string]string{
			AnnPreflightTimeout:         "240",
			AnnHostfile:                 testHostfileOpenMPI,
			AnnSSH:                      "builtin",
			AnnFastFailExitCodes:        "2,126,127",
			AnnIgnorePreemptionRestarts: valTrue,
			AnnExposePorts:              "head:8265:Leader:dash:http,worker:6006:All",
		},
	}
	pol, err := ResolvePolicy(meta, nsLabels, Options{DefaultPreflightTimeoutSeconds: 180}, false)
	if err != nil {
		t.Fatalf("ResolvePolicy: %v", err)
	}
	if !pol.Enabled || pol.PreflightMode != PreflightModeAuto || pol.PreflightTimeoutSeconds != 240 ||
		pol.HostfileFormat != testHostfileOpenMPI || !pol.SSHBuiltin || !pol.IgnorePreemptionRestarts ||
		len(pol.FastFailExitCodes) != 3 || len(pol.ExposePorts) != 2 || !pol.EnforceGuardrails {
		t.Fatalf("unexpected resolved policy: %+v", pol)
	}

	// Explicit enabled=false on object disables mutations while preserving namespace guardrails.
	optOut := metav1.ObjectMeta{Name: "job-2", Annotations: map[string]string{AnnEnabled: valFalse}}
	pol2, err := ResolvePolicy(optOut, nsLabels, Options{}, false)
	if err != nil || pol2.Enabled || !pol2.EnforceGuardrails {
		t.Fatalf("expected enabled=false to disable mutation while preserving guardrails, got pol=%+v err=%v", pol2, err)
	}

	// Operator-enforced guardrails apply even when the namespace is not opted in and the object opts out.
	polOp, err := ResolvePolicy(optOut, nil, Options{EnforceGuardrails: true}, false)
	if err != nil || polOp.Enabled || !polOp.EnforceGuardrails {
		t.Fatalf("expected operator guardrails to apply on enabled=false object, got pol=%+v err=%v", polOp, err)
	}

	// Object cannot downgrade namespace/operator guardrails to off.
	downgrade := metav1.ObjectMeta{Name: "job-dg", Annotations: map[string]string{AnnGuardrails: "off"}}
	if _, err := ResolvePolicy(downgrade, nsLabels, Options{}, false); err == nil {
		t.Fatal("expected guardrails=off downgrade under enforced namespace to be rejected")
	}

	// Unknown enhancer keys must fail validation; pod-enabled=false must not opt in.
	badKey := metav1.ObjectMeta{Name: "job-bad-key", Annotations: map[string]string{Prefix + "typo-key": "true"}}
	if _, err := ResolvePolicy(badKey, nil, Options{}, false); err == nil {
		t.Fatal("expected unknown enhancer key to fail validation")
	}
	podDisabledNS := map[string]string{LabelPodEnabled: "false"}
	if polOff, err := ResolvePolicy(metav1.ObjectMeta{Name: "pod-off"}, podDisabledNS, Options{}, true); err != nil || polOff.Enabled {
		t.Fatalf("expected pod-enabled=false not to opt in, got pol=%+v err=%v", polOff, err)
	}

	// TrainTask-owned JobSet (with authoritative TrainTask OwnerReference) is always skipped.
	ttMeta := metav1.ObjectMeta{
		Name:   "job-3",
		Labels: map[string]string{render.TaskLabel: "my-task"},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: testAPIVersion,
			Kind:       testKindTrainTask,
			Name:       "my-task",
			UID:        types.UID("tt-uid-1"),
		}},
	}
	pol3, err := ResolvePolicy(ttMeta, nsLabels, Options{}, false)
	if err != nil || pol3.Enabled || pol3.EnforceGuardrails {
		t.Fatalf("expected TrainTask-owned object to be skipped, got pol=%+v err=%v", pol3, err)
	}

	// Unsorted fast-fail-exit-codes are sorted ascending; duplicate exposed port names are rejected.
	unsorted := metav1.ObjectMeta{Name: "job-unsorted", Annotations: map[string]string{
		AnnEnabled:           valTrue,
		AnnFastFailExitCodes: "127,2,126",
	}}
	polSort, err := ResolvePolicy(unsorted, nil, Options{}, false)
	if err != nil || len(polSort.FastFailExitCodes) != 3 || polSort.FastFailExitCodes[0] != 2 || polSort.FastFailExitCodes[2] != 127 {
		t.Fatalf("expected sorted fast-fail-exit-codes [2 126 127], got pol=%+v err=%v", polSort, err)
	}
	if _, err := ParseExposePorts("head:8265:Leader:http,head:8266:Leader:http"); err == nil {
		t.Fatal("expected duplicate exposed port name within same Service to be rejected")
	}
	if _, err := ParseExposePorts("head:8265:Leader:dash:BAD PROTO"); err == nil {
		t.Fatal("expected invalid appProtocol to be rejected")
	}
}

func TestJobSetMutatorCreateAndSSAReconcilePreservation(t *testing.T) {
	s := newTestScheme(t)
	ns := &corev1.Namespace{
		Name: testNS,
		Labels: map[string]string{
			AnnEnabled:   valTrue,
			AnnPreflight: "auto",
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns).Build()

	mutator := &JobSetMutator{
		Client: c,
		Options: Options{
			RuntimeImage:     "ghcr.io/scclabs/training:test",
			AutoSSHSecret:    true,
			GPUResourceNames: []string{"nvidia.com/gpu"},
		},
	}

	// Simulate Kubeflow Trainer v2 creating a JobSet for torch-distributed TrainJob.
	rawJS := &jobsetv1alpha2.JobSet{
		Name:      "pytorch-demo",
		Namespace: testNS,
		Annotations: map[string]string{
			AnnHostfile:                 testHostfileOpenMPI,
			AnnSSH:                      "builtin",
			AnnDebugHoldSeconds:         "600",
			AnnFastFailExitCodes:        "2,127",
			AnnIgnorePreemptionRestarts: valTrue,
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			Suspend: new(true),
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name:     testNodeName,
				Replicas: 1,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Completions: new(int32(2)),
						Parallelism: new(int32(2)),
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyNever,
								Containers: []corev1.Container{{
									Name:    testNodeName,
									Image:   "pytorch/pytorch:2.4.0",
									Command: []string{"torchrun", "--nnodes=2", "train.py"},
									Resources: corev1.ResourceRequirements{
										Limits: corev1.ResourceList{
											corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
										},
									},
								}},
							},
						},
					},
				},
			}},
		},
	}

	mutated := rawJS.DeepCopy()
	warnings, err := mutator.mutateJobSet(mutated, testNS, func() ResolvedPolicy {
		p, err := ResolvePolicy(rawJS.ObjectMeta, ns.Labels, mutator.Options, false)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}())
	if err != nil || len(warnings) != 0 {
		t.Fatalf("mutateJobSet failed: warnings=%v err=%v", warnings, err)
	}
	if mutated.Labels[render.ManagedByLabel] != ManagedByValue ||
		mutated.Annotations[EnhancerAppliedAnnotation] != valTrue ||
		mutated.Annotations[AutoSSHSecretAnnotation] == "" {
		t.Fatalf("missing enhancer metadata on mutated JobSet: labels=%v anns=%v", mutated.Labels, mutated.Annotations)
	}
	rj := mutated.Spec.ReplicatedJobs[0]
	if rj.Template.Spec.Template.Labels[render.ManagedByLabel] != ManagedByValue ||
		rj.Template.Spec.Template.Annotations[PreflightEnabledAnnotation] != valTrue ||
		rj.Template.Spec.Template.Annotations[inject.DebugHoldAnnotation] != valTrue {
		t.Fatalf("missing podTemplate labels/annotations: %+v %+v",
			rj.Template.Spec.Template.Labels, rj.Template.Spec.Template.Annotations)
	}
	if len(rj.Template.Spec.Template.Spec.InitContainers) != 1 ||
		rj.Template.Spec.Template.Spec.InitContainers[0].Name != naming.ReservedContainerBootstrap {
		t.Fatalf("expected training-bootstrap initContainer, got %+v", rj.Template.Spec.Template.Spec.InitContainers)
	}
	mainC := rj.Template.Spec.Template.Spec.Containers[0]
	if mainC.Command[0] != runtimehelper.RuntimeBinaryPath || mainC.Command[1] != "preflight-run" {
		t.Fatalf("expected preflight-run wrapper, got %v", mainC.Command)
	}
	if mainC.StartupProbe == nil || mainC.ReadinessProbe == nil {
		t.Fatalf("expected both StartupProbe (preflight+sshd) and ReadinessProbe (debug hold)")
	}
	if mutated.Spec.FailurePolicy == nil || len(mutated.Spec.FailurePolicy.Rules) != 2 {
		t.Fatalf("expected injected FailurePolicy rules, got %+v", mutated.Spec.FailurePolicy)
	}

	// Simulate Kubeflow Trainer v2 Server-Side Apply UPDATE that strips enhancer mutations
	// while Kueue simultaneously toggles spec.suspend=false.
	ssaIncoming := rawJS.DeepCopy()
	ssaIncoming.Spec.Suspend = new(false)
	oldBytes, _ := json.Marshal(mutated)
	newBytes, _ := json.Marshal(ssaIncoming)
	resp := mutator.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Update,
		Namespace: testNS,
		OldObject: runtime.RawExtension{Raw: oldBytes},
		Object:    runtime.RawExtension{Raw: newBytes},
	})
	if !resp.Allowed || len(resp.Patches) == 0 {
		t.Fatalf("expected SSA UPDATE preservation patch, got allowed=%v patches=%d result=%+v",
			resp.Allowed, len(resp.Patches), resp.Result)
	}

	// Verify restoreJobSetEnhancements preserves spec.suspend=false AND restores all injected fields.
	restored := ssaIncoming.DeepCopy()
	if !restoreJobSetEnhancements(mutated, restored) {
		t.Fatal("expected restoreJobSetEnhancements to report changes")
	}
	if restored.Spec.Suspend == nil || *restored.Spec.Suspend {
		t.Fatal("restoreJobSetEnhancements must preserve Kueue spec.suspend=false")
	}
	if restored.Labels[render.ManagedByLabel] != ManagedByValue ||
		restored.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.InitContainers[0].Name != naming.ReservedContainerBootstrap ||
		len(restored.Spec.FailurePolicy.Rules) != 2 {
		t.Fatalf("restoreJobSetEnhancements failed to restore injected fields: %+v", restored)
	}

	// Explicit tampering with internal markers must NOT be masked by mutator; validator must deny.
	tampered := mutated.DeepCopy()
	tampered.Labels[render.ManagedByLabel] = "attacker"
	tampered.Annotations[AutoSSHSecretAnnotation] = "stolen-secret"
	if restoreJobSetEnhancements(mutated, tampered) {
		t.Fatal("restoreJobSetEnhancements must not silently overwrite explicit non-empty tampering")
	}
	jsVal := &JobSetValidator{Client: c, APIReader: c, Options: mutator.Options}
	tamperBytes, _ := json.Marshal(tampered)
	valResp := jsVal.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Update,
		Namespace: testNS,
		OldObject: runtime.RawExtension{Raw: oldBytes},
		Object:    runtime.RawExtension{Raw: tamperBytes},
	})
	if valResp.Allowed {
		t.Fatal("expected JobSetValidator to deny explicit managed-by/auto-ssh-secret tampering on UPDATE")
	}
}

func TestJobSetAndPodValidatorsEnforceGuardrailsAndSkipTrainTask(t *testing.T) {
	s := newTestScheme(t)
	c := fake.NewClientBuilder().WithScheme(s).Build()
	opts := Options{
		EnforceGuardrails: true,
		Guardrails: policy.GuardrailOptions{
			RequireNonRoot:        true,
			DeniedPriorityClasses: []string{"system-cluster-critical"},
		},
	}

	podVal := &PodValidator{Client: c, Options: opts}
	badPod := &corev1.Pod{
		Name:      "bad-volcano-pod",
		Namespace: testDefaultNS,
		Labels:    map[string]string{AnnEnabled: valTrue},
		Spec: corev1.PodSpec{
			PriorityClassName: "system-cluster-critical",
			Containers:        []corev1.Container{{Name: testTrainerName, Image: testImageBusybox}},
		},
	}
	rawBad, _ := json.Marshal(badPod)
	resp := podVal.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testDefaultNS,
		Object:    runtime.RawExtension{Raw: rawBad},
	})
	if resp.Allowed || !strings.Contains(resp.Result.Message, "system-cluster-critical") {
		t.Fatalf("expected PodValidator to deny bad Pod, got allowed=%v res=%+v", resp.Allowed, resp.Result)
	}

	// Operator-enforced guardrails must also deny an opt-out object in a non-opted-in namespace.
	optOutPod := badPod.DeepCopy()
	delete(optOutPod.Labels, AnnEnabled)
	optOutPod.Annotations = map[string]string{AnnEnabled: valFalse}
	rawOptOut, _ := json.Marshal(optOutPod)
	respOptOut := podVal.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testDefaultNS,
		Object:    runtime.RawExtension{Raw: rawOptOut},
	})
	if respOptOut.Allowed || !strings.Contains(respOptOut.Result.Message, "system-cluster-critical") {
		t.Fatalf("expected PodValidator to deny guardrail violation on enabled=false Pod, got allowed=%v res=%+v", respOptOut.Allowed, respOptOut.Result)
	}

	// Genuine TrainTask-owned Pod (backed by batch/v1 Job OwnerReference) must be skipped untouched.
	ttPod := badPod.DeepCopy()
	ttPod.Labels[render.TaskLabel] = testTaskName
	ttPod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Name:       "task-1-r1-1-worker-0",
		UID:        types.UID("job-uid-1"),
	}}
	rawTT, _ := json.Marshal(ttPod)
	respTT := podVal.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testDefaultNS,
		Object:    runtime.RawExtension{Raw: rawTT},
	})
	if !respTT.Allowed {
		t.Fatalf("expected TrainTask-owned Pod to be skipped by Enhancer PodValidator, got %+v", respTT.Result)
	}

	// Spoofed TrainTask label on a bare Pod without Job OwnerReference must be DENIED.
	spoofPod := badPod.DeepCopy()
	spoofPod.Labels[render.TaskLabel] = "fake-task"
	rawSpoof, _ := json.Marshal(spoofPod)
	respSpoof := podVal.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testDefaultNS,
		Object:    runtime.RawExtension{Raw: rawSpoof},
	})
	if respSpoof.Allowed {
		t.Fatal("expected bare Pod spoofing training.scclabs.dev/task without Job OwnerReference to be denied")
	}

	// JobSetValidator must deny UPDATE tampering with auto-ssh-secret or managed-by markers.
	jsVal := &JobSetValidator{Client: c, Options: opts}
	oldJS := &jobsetv1alpha2.JobSet{
		Name:      "ext-js",
		Namespace: testDefaultNS,
		Labels:    map[string]string{render.ManagedByLabel: ManagedByValue},
		Annotations: map[string]string{
			EnhancerAppliedAnnotation: valTrue,
			AutoSSHSecretAnnotation:   "ext-js-ssh-11112222",
		},
	}
	tamperedJS := oldJS.DeepCopy()
	tamperedJS.Annotations[AutoSSHSecretAnnotation] = "squatted-secret"
	oldRaw, _ := json.Marshal(oldJS)
	newRaw, _ := json.Marshal(tamperedJS)
	respUpd := jsVal.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Update,
		Namespace: testDefaultNS,
		OldObject: runtime.RawExtension{Raw: oldRaw},
		Object:    runtime.RawExtension{Raw: newRaw},
	})
	if respUpd.Allowed {
		t.Fatal("expected JobSetValidator UPDATE to deny tampering with auto-ssh-secret annotation")
	}
}

func TestEnhancerReconcilerSecretServicesPreflightAndGreyFault(t *testing.T) {
	s := newTestScheme(t)
	now := time.Now()
	finished := metav1.NewTime(now.Add(-5 * time.Second))

	js := &jobsetv1alpha2.JobSet{
		Name:      testJSName,
		Namespace: testNS,
		UID:       types.UID("js-uid-1"),
		Labels:    map[string]string{render.ManagedByLabel: ManagedByValue},
		Annotations: map[string]string{
			EnhancerAppliedAnnotation: valTrue,
			AutoSSHSecretAnnotation:   "kf-train-1-ssh-abcd1234",
			AnnExposePorts:            "worker:8265:Leader:dash:http",
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name:     testWorkerRole,
				Replicas: 1,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Completions: new(int32(4)),
					},
				},
			}},
		},
	}

	pfFailMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Check: "gpu", Class: runtimehelper.PreflightClassHardware, ExitCode: 10, Detail: "GPU 2 ECC failure",
	})
	pod0 := &corev1.Pod{
		Name:      "kf-train-1-worker-0-0",
		Namespace: testNS,
		Labels: map[string]string{
			render.ManagedByLabel:                ManagedByValue,
			jobsetv1alpha2.JobSetNameKey:         testJSName,
			jobsetv1alpha2.ReplicatedJobNameKey:  testWorkerRole,
			batchv1.JobCompletionIndexAnnotation: "0",
		},
		Annotations: map[string]string{TargetContainerAnnotation: testNodeName},
		Spec:        corev1.PodSpec{NodeName: "gpu-node-bad"},
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: testNodeName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:   10,
						Message:    pfFailMsg,
						FinishedAt: finished,
					},
				},
			}},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(js, pod0).
		WithIndex(&corev1.Pod{}, PodJobSetNameIndexField, extractEnhancedPodJobSet).
		WithIndex(&corev1.Service{}, ServiceEnhancedJobSetIndexField, extractEnhancedServiceJobSet).
		Build()

	rec := events.NewFakeRecorder(16)
	r := &Reconciler{
		Client:   c,
		Scheme:   s,
		Recorder: rec,
		Options: Options{
			AutoSSHSecret:           true,
			PreflightSettleDuration: 3 * time.Second,
		},
		Now: func() time.Time { return now },
	}

	res, err := r.Reconcile(context.Background(), ctrl.Request{
		Namespace: testNS, Name: testJSName,
	})
	if err != nil || res.RequeueAfter != 0 {
		t.Fatalf("Reconcile: res=%+v err=%v", res, err)
	}

	// Verify auto SSH Secret was blind-created with OwnerReference to JobSet.
	var sec corev1.Secret
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNS, Name: "kf-train-1-ssh-abcd1234",
	}, &sec); err != nil {
		t.Fatalf("expected auto SSH Secret created: %v", err)
	}
	if sec.Immutable == nil || !*sec.Immutable || len(sec.OwnerReferences) != 1 || sec.OwnerReferences[0].UID != js.UID {
		t.Fatalf("unexpected auto SSH Secret metadata: %+v", sec)
	}

	// Verify endpoint ClusterIP Service was created targeting Leader index 0.
	var svc corev1.Service
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNS, Name: "kf-train-1-worker-svc",
	}, &svc); err != nil {
		t.Fatalf("expected endpoint Service created: %v", err)
	}
	if svc.Spec.Selector[batchv1.JobCompletionIndexAnnotation] != "0" || svc.Spec.Ports[0].Port != 8265 {
		t.Fatalf("unexpected endpoint Service spec: %+v", svc.Spec)
	}

	// Verify standardized SuspectedNodeFault Warning Event was emitted once (deduped on 2nd reconcile).
	select {
	case ev := <-rec.Events:
		if !strings.Contains(ev, diagnosis.SuspectedNodeFaultReason) || !strings.Contains(ev, "node=gpu-node-bad") {
			t.Fatalf("unexpected event: %s", ev)
		}
	default:
		t.Fatal("expected SuspectedNodeFault Warning Event to be emitted")
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		Namespace: testNS, Name: testJSName,
	}); err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}
	select {
	case ev := <-rec.Events:
		t.Fatalf("expected duplicate SuspectedNodeFault to be suppressed, got %s", ev)
	default:
	}

	// Mark JobSet Completed=True and verify enhancer endpoint Service is cleaned up.
	js.Status.Conditions = []metav1.Condition{{
		Type: string(jobsetv1alpha2.JobSetCompleted), Status: metav1.ConditionTrue,
	}}
	if err := c.Update(context.Background(), js); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		Namespace: testNS, Name: testJSName,
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNS, Name: "kf-train-1-worker-svc",
	}, &svc); err == nil {
		t.Fatal("expected enhancer endpoint Service to be deleted once JobSet completes")
	}
}

func TestEnhancerDeepReviewRegressions(t *testing.T) {
	const (
		roleTrainer  = "trainer"
		imgAlpine    = "alpine:3.20"
		containerApp = "app"
	)

	// 1. ParseExposePorts rejects numeric-only and "--" port names (RFC 6335 / IANA).
	for _, bad := range []string{"trainer:8080:Leader:1234", "trainer:8080:Leader:a--b"} {
		if _, err := ParseExposePorts(bad); err == nil {
			t.Fatalf("expected ParseExposePorts(%q) to fail", bad)
		}
	}

	// 2. ContainerResources merges Requests and Limits (Limits override Requests per key).
	cRes := ContainerResources(&corev1.Container{
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("8Gi"),
			},
			Limits: corev1.ResourceList{
				"nvidia.com/gpu": resource.MustParse("8"),
			},
		},
	})
	gpuQty := cRes["nvidia.com/gpu"]
	if cRes.Cpu().Value() != 4 || gpuQty.Value() != 8 {
		t.Fatalf("ContainerResources merge failed: %+v", cRes)
	}

	// 3. ResolvePolicy respects pod-enabled=true combined with enabled=false on Namespace.
	nsPol, err := ResolvePolicy(
		metav1.ObjectMeta{},
		map[string]string{LabelPodEnabled: valTrue, AnnEnabled: valFalse},
		Options{}, true,
	)
	if err != nil || !nsPol.Enabled {
		t.Fatalf("expected pod-enabled=true namespace to enable Pod enhancement even when enabled=false, got err=%v enabled=%v",
			err, nsPol.Enabled)
	}

	// 4. Leader vs All Service names never collide (-svc vs -svc-all).
	js := &jobsetv1alpha2.JobSet{
		Name: "js-svc", Namespace: testNS, UID: "js-uid-svc",
		Annotations: map[string]string{AnnExposePorts: "trainer:8080:Leader:http,trainer:9090:All:metrics"},
		Spec: jobsetv1alpha2.JobSetSpec{
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{Name: roleTrainer}},
		},
	}
	svcs := BuildJobSetServices(js, MustParseExposePorts(t, js.Annotations[AnnExposePorts]))
	if len(svcs) != 2 || svcs[0].Name == svcs[1].Name {
		t.Fatalf("expected 2 distinct Services (Leader vs All), got: %+v", svcs)
	}

	// 5. restoreReplicatedJobTemplate clears nil scheduling fields and replaces deleted labels.
	oldRJ := &jobsetv1alpha2.ReplicatedJob{
		Name: testTrainerName,
		Template: batchv1.JobTemplateSpec{
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							render.ManagedByLabel: ManagedByValue,
							"user-lbl":            "old",
						},
					},
					Spec: corev1.PodSpec{
						NodeSelector: map[string]string{"gpu": "h100"},
						Containers:   []corev1.Container{{Name: "node", Image: "img:1", Command: []string{"sh"}}},
					},
				},
			},
		},
	}
	newRJ := oldRJ.DeepCopy()
	newRJ.Template.Spec.Template.Labels = map[string]string{"new-lbl": "v2"}
	newRJ.Template.Spec.Template.Spec.NodeSelector = nil
	restoreReplicatedJobTemplate(oldRJ, newRJ)
	if newRJ.Template.Spec.Template.Spec.NodeSelector != nil {
		t.Fatalf("expected nil NodeSelector preserved on UPDATE, got %+v", newRJ.Template.Spec.Template.Spec.NodeSelector)
	}
	if _, resurrected := newRJ.Template.Spec.Template.Labels["user-lbl"]; resurrected {
		t.Fatalf("deleted user label must not be resurrected on UPDATE: %+v", newRJ.Template.Spec.Template.Labels)
	}
	if newRJ.Template.Spec.Template.Labels[render.ManagedByLabel] != ManagedByValue {
		t.Fatalf("managed-by label must be preserved on UPDATE: %+v", newRJ.Template.Spec.Template.Labels)
	}

	// 6. PodValidator rejects UPDATE tampering with managed-by marker and CREATE spoofing jobset-name.
	s := newTestScheme(t)
	_ = trainingv1alpha1.AddToScheme(s)
	nsObj := &corev1.Namespace{
		Name:   testNS,
		Labels: map[string]string{LabelPodEnabled: valTrue, AnnGuardrails: valEnforce},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nsObj).Build()
	pv := &PodValidator{
		Client:    cl,
		APIReader: cl,
		Options:   Options{EnforceGuardrails: true},
	}
	spoofPod := &corev1.Pod{
		Name: "spoof-pod", Namespace: testNS,
		Labels: map[string]string{
			jobsetv1alpha2.JobSetNameKey: "nonexistent-js",
			AnnEnabled:                   valTrue,
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: containerApp, Image: imgAlpine,
			SecurityContext: &corev1.SecurityContext{Privileged: new(true)},
		}}},
	}
	rawSpoof, _ := json.Marshal(spoofPod)
	resp := pv.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testNS,
		Object:    runtime.RawExtension{Raw: rawSpoof},
	})
	if resp.Allowed {
		t.Fatal("expected privileged pod spoofing nonexistent jobset-name to be DENIED")
	}

	oldPod := &corev1.Pod{
		Name: "p-upd", Namespace: testNS,
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: containerApp, Image: imgAlpine}}},
	}
	newPod := oldPod.DeepCopy()
	newPod.Labels = map[string]string{render.ManagedByLabel: ManagedByValue}
	rawOld, _ := json.Marshal(oldPod)
	rawNew, _ := json.Marshal(newPod)
	updResp := pv.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Update,
		Namespace: testNS,
		OldObject: runtime.RawExtension{Raw: rawOld},
		Object:    runtime.RawExtension{Raw: rawNew},
	})
	if updResp.Allowed {
		t.Fatal("expected Pod UPDATE injecting managed-by=training-enhancer to be DENIED")
	}

	// 7. Hardening regressions:
	// - Forged non-controller Job OwnerReference + jobset-name or TrainTask label is DENIED;
	// - JobSet UPDATE and Pod UPDATE (including ephemeralContainers) enforce PodSpec guardrails;
	// - PodGroupReconciler attaches SuspectedNodeFault to the actual failing Pod, not a healthy sibling.
	realTT := &trainingv1alpha1.TrainTask{
		Name: "real-tt", Namespace: testNS, UID: "tt-uid-real",
	}
	realJS := &jobsetv1alpha2.JobSet{
		Name: "real-js", Namespace: testNS, UID: "js-uid-real",
		Annotations: map[string]string{AnnEnabled: valTrue},
		Spec: jobsetv1alpha2.JobSetSpec{
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name: testTrainerName,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: containerApp, Image: imgAlpine}}},
						},
					},
				},
			}},
		},
	}
	clHard := fake.NewClientBuilder().WithScheme(s).
		WithObjects(nsObj, realTT, realJS).
		WithIndex(&corev1.Pod{}, PodWorkloadGroupIndexField, extractStandalonePodGroup).
		WithIndex(&corev1.Pod{}, EnhancerPodNodeNameIndexField, extractEnhancedPodNodeName).
		Build()
	pvHard := &PodValidator{
		Client:    clHard,
		APIReader: clHard,
		Options:   Options{EnforceGuardrails: true},
	}

	// Forged TrainTask pod without owned JobSet / controller Job ref is DENIED.
	forgedTTPod := &corev1.Pod{
		Name: "forged-tt-pod", Namespace: testNS,
		Labels: map[string]string{render.TaskLabel: "real-tt"},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "batch/v1", Kind: "Job", Name: "arbitrary-job", UID: "fake-uid",
		}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: containerApp, Image: imgAlpine,
			SecurityContext: &corev1.SecurityContext{Privileged: new(true)},
		}}},
	}
	rawForgedTT, _ := json.Marshal(forgedTTPod)
	if r := pvHard.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create, Namespace: testNS, Object: runtime.RawExtension{Raw: rawForgedTT},
	}); r.Allowed {
		t.Fatal("expected forged TrainTask Pod without verified owned JobSet to be DENIED")
	}

	// EphemeralContainer with privileged=true on Pod UPDATE is DENIED.
	basePod := &corev1.Pod{
		Name: "dbg-pod", Namespace: testNS,
		Labels: map[string]string{AnnEnabled: valTrue},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: containerApp, Image: imgAlpine}}},
	}
	ephemPod := basePod.DeepCopy()
	ephemPod.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		Name: "evil-dbg", Image: imgAlpine,
		SecurityContext: &corev1.SecurityContext{Privileged: new(true)},
	}}
	rawBasePod, _ := json.Marshal(basePod)
	rawEphemPod, _ := json.Marshal(ephemPod)
	if r := pvHard.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Update, Namespace: testNS,
		OldObject: runtime.RawExtension{Raw: rawBasePod},
		Object:    runtime.RawExtension{Raw: rawEphemPod},
	}); r.Allowed {
		t.Fatal("expected privileged ephemeralContainer on Pod UPDATE to be DENIED")
	}

	// JobSet UPDATE adding privileged container is DENIED by JobSetValidator.
	jvHard := &JobSetValidator{
		Client:    clHard,
		APIReader: clHard,
		Options:   Options{EnforceGuardrails: true},
	}
	mutatedJS := realJS.DeepCopy()
	mutatedJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
		Privileged: new(true),
	}
	rawOldJS, _ := json.Marshal(realJS)
	rawNewJS, _ := json.Marshal(mutatedJS)
	if r := jvHard.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Update, Namespace: testNS,
		OldObject: runtime.RawExtension{Raw: rawOldJS},
		Object:    runtime.RawExtension{Raw: rawNewJS},
	}); r.Allowed {
		t.Fatal("expected JobSet UPDATE introducing privileged container to be DENIED")
	}

	// PodGroupReconciler attaches SuspectedNodeFault to badPod even when reconciling healthyPod.
	healthyPod := &corev1.Pod{
		Name: "ray-worker-0", Namespace: testNS, UID: "p-good",
		Labels:      map[string]string{render.ManagedByLabel: ManagedByValue, "ray.io/cluster": "rc1"},
		Annotations: map[string]string{TargetContainerAnnotation: containerApp},
		Spec:        corev1.PodSpec{NodeName: "node-good", Containers: []corev1.Container{{Name: containerApp, Image: imgAlpine}}},
		Status:      corev1.PodStatus{Phase: corev1.PodRunning},
	}
	badGroupPod := &corev1.Pod{
		Name: "ray-worker-1", Namespace: testNS, UID: "p-bad",
		Labels:      map[string]string{render.ManagedByLabel: ManagedByValue, "ray.io/cluster": "rc1"},
		Annotations: map[string]string{TargetContainerAnnotation: containerApp},
		Spec:        corev1.PodSpec{NodeName: "node-xid79", Containers: []corev1.Container{{Name: containerApp, Image: imgAlpine}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: containerApp,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   1,
					Message:    "NVRM: Xid (PCI:0000:3b:00): 79, pid=123, GPU has fallen off the bus",
					FinishedAt: metav1.NewTime(time.Now()),
				}},
			}},
		},
	}
	_ = clHard.Create(context.Background(), healthyPod)
	_ = clHard.Create(context.Background(), badGroupPod)
	rec := events.NewFakeRecorder(8)
	pgr := &PodGroupReconciler{parent: &Reconciler{
		Client:   clHard,
		Scheme:   s,
		Recorder: rec,
		Options:  Options{PreflightSettleDuration: -1},
	}}
	if _, err := pgr.Reconcile(context.Background(), ctrl.Request{
		Namespace: testNS, Name: healthyPod.Name,
	}); err != nil {
		t.Fatalf("PodGroupReconciler.Reconcile: %v", err)
	}
	select {
	case ev := <-rec.Events:
		if !strings.Contains(ev, "pod="+testNS+"/ray-worker-1") || !strings.Contains(ev, "node=node-xid79") {
			t.Fatalf("expected SuspectedNodeFault attributed to ray-worker-1 on node-xid79, got: %s", ev)
		}
	default:
		t.Fatal("expected SuspectedNodeFault event from PodGroupReconciler")
	}
}

func MustParseExposePorts(t *testing.T, raw string) []ExposedPortSpec {
	t.Helper()
	ports, err := ParseExposePorts(raw)
	if err != nil {
		t.Fatalf("ParseExposePorts(%q): %v", raw, err)
	}
	return ports
}

func TestMutatorsSetTerminationPolicyWithoutPreflight(t *testing.T) {
	s := newTestScheme(t)
	c := fake.NewClientBuilder().WithScheme(s).Build()
	opts := Options{RuntimeImage: "ghcr.io/scclabs/training:test"}
	nsLabels := map[string]string{AnnEnabled: valTrue, AnnPreflight: string(PreflightModeDisabled)}

	js := &jobsetv1alpha2.JobSet{
		Name: "no-pf-js", Namespace: testNS,
		Spec: jobsetv1alpha2.JobSetSpec{ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
			Name: testWorkerRole,
			Template: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: testTrainerName, Image: testImageBusybox, Command: []string{"/bin/sh"}}},
			}}}},
		}}},
	}
	pol, err := ResolvePolicy(js.ObjectMeta, nsLabels, opts, false)
	if err != nil {
		t.Fatalf("ResolvePolicy JobSet: %v", err)
	}
	jsMut := &JobSetMutator{Client: c, Options: opts}
	if _, err := jsMut.mutateJobSet(js, testNS, pol); err != nil {
		t.Fatalf("mutateJobSet: %v", err)
	}
	if got := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0].TerminationMessagePolicy; got != corev1.TerminationMessageFallbackToLogsOnError {
		t.Fatalf("JobSet terminationMessagePolicy = %q, want FallbackToLogsOnError", got)
	}

	pod := &corev1.Pod{
		Name: "no-pf-pod", Namespace: testNS,
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: testTrainerName, Image: testImageBusybox, Command: []string{"/bin/sh"}}}},
	}
	podPol, err := ResolvePolicy(pod.ObjectMeta, nsLabels, opts, true)
	if err != nil {
		t.Fatalf("ResolvePolicy Pod: %v", err)
	}
	podMut := &PodMutator{Client: c, Options: opts}
	if _, err := podMut.mutatePod(pod, podPol); err != nil {
		t.Fatalf("mutatePod: %v", err)
	}
	if got := pod.Spec.Containers[0].TerminationMessagePolicy; got != corev1.TerminationMessageFallbackToLogsOnError {
		t.Fatalf("Pod terminationMessagePolicy = %q, want FallbackToLogsOnError", got)
	}
}

func TestForgedTrainTaskOwnerReferenceDoesNotBypassGuardrails(t *testing.T) {
	s := newTestScheme(t)
	_ = trainingv1alpha1.AddToScheme(s)
	nsObj := &corev1.Namespace{
		Name:   testNS,
		Labels: map[string]string{AnnEnabled: valTrue, AnnGuardrails: valEnforce},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nsObj).Build()
	opts := Options{
		EnforceGuardrails: true,
		Guardrails:        policy.GuardrailOptions{RequireNonRoot: true},
	}

	privilegedPodSpec := corev1.PodSpec{Containers: []corev1.Container{{
		Name: "trainer", Image: "busybox",
		SecurityContext: &corev1.SecurityContext{RunAsUser: new(int64(0))},
	}}}
	forgedJS := &jobsetv1alpha2.JobSet{
		Name: "forged-js", Namespace: testNS,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: testAPIVersion,
			Kind:       testKindTrainTask,
			Name:       "ghost-task",
			UID:        types.UID("00000000-0000-0000-0000-000000000000"),
		}},
		Spec: jobsetv1alpha2.JobSetSpec{ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
			Name:     testWorkerRole,
			Template: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: privilegedPodSpec}}},
		}}},
	}
	rawForged, _ := json.Marshal(forgedJS)

	jsVal := &JobSetValidator{Client: cl, APIReader: cl, Options: opts}
	resp := jsVal.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testNS,
		Object:    runtime.RawExtension{Raw: rawForged},
	})
	if resp.Allowed || !strings.Contains(resp.Result.Message, "runAsUser=0") {
		t.Fatalf("expected forged TrainTask ownerReference JobSet to be denied by guardrails, got allowed=%v res=%+v", resp.Allowed, resp.Result)
	}

	jsMut := &JobSetMutator{Client: cl, APIReader: cl, Options: opts}
	mutResp := jsMut.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testNS,
		Object:    runtime.RawExtension{Raw: rawForged},
	})
	if !mutResp.Allowed || len(mutResp.Patches) == 0 {
		t.Fatalf("expected forged TrainTask ownerReference JobSet to be mutated as external workload, got allowed=%v patches=%d", mutResp.Allowed, len(mutResp.Patches))
	}

	// A genuinely verified TrainTask-owned JobSet remains skipped by both mutator and validator.
	realTT := &trainingv1alpha1.TrainTask{
		Name: testTaskName, Namespace: testNS, UID: types.UID("tt-uid-1"),
	}
	clReal := fake.NewClientBuilder().WithScheme(s).WithObjects(nsObj, realTT).Build()
	verifiedJS := forgedJS.DeepCopy()
	verifiedJS.Name = "verified-js"
	verifiedJS.Labels = map[string]string{
		render.TaskLabel:      testTaskName,
		render.ManagedByLabel: render.ManagedByValue,
	}
	verifiedJS.OwnerReferences[0].Name = testTaskName
	verifiedJS.OwnerReferences[0].UID = "tt-uid-1"
	rawVerified, _ := json.Marshal(verifiedJS)

	verifiedVal := &JobSetValidator{Client: clReal, APIReader: clReal, Options: opts}
	if vResp := verifiedVal.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testNS,
		Object:    runtime.RawExtension{Raw: rawVerified},
	}); !vResp.Allowed {
		t.Fatalf("expected verified TrainTask-owned JobSet to be skipped by validator, got %+v", vResp.Result)
	}
	verifiedMut := &JobSetMutator{Client: clReal, APIReader: clReal, Options: opts}
	if vResp := verifiedMut.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testNS,
		Object:    runtime.RawExtension{Raw: rawVerified},
	}); !vResp.Allowed || len(vResp.Patches) != 0 {
		t.Fatalf("expected verified TrainTask-owned JobSet to be skipped by mutator, got allowed=%v patches=%d", vResp.Allowed, len(vResp.Patches))
	}

	// Pure Enhancer mode (TrainTask controller disabled) preserves mutator skip semantics for
	// labeled TrainTask-owned objects, but forged ownerReferences without labels stay guarded.
	pureOpts := opts
	pureOpts.DisableTrainTaskOwnership = true
	pureMut := &JobSetMutator{Client: clReal, APIReader: clReal, Options: pureOpts}
	if vResp := pureMut.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testNS,
		Object:    runtime.RawExtension{Raw: rawVerified},
	}); !vResp.Allowed || len(vResp.Patches) != 0 {
		t.Fatalf("expected TrainTask-owned JobSet to be skipped by mutator in pure Enhancer mode, got allowed=%v patches=%d", vResp.Allowed, len(vResp.Patches))
	}
	pureVal := &JobSetValidator{Client: cl, APIReader: cl, Options: pureOpts}
	if vResp := pureVal.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testNS,
		Object:    runtime.RawExtension{Raw: rawForged},
	}); vResp.Allowed {
		t.Fatalf("expected forged ownerReference JobSet to be denied in pure Enhancer mode, got allowed=%v", vResp.Allowed)
	}
	pureMutForged := &JobSetMutator{Client: cl, APIReader: cl, Options: pureOpts}
	if vResp := pureMutForged.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testNS,
		Object:    runtime.RawExtension{Raw: rawForged},
	}); !vResp.Allowed || len(vResp.Patches) == 0 {
		t.Fatalf("expected forged ownerReference JobSet to be mutated in pure Enhancer mode, got allowed=%v patches=%d", vResp.Allowed, len(vResp.Patches))
	}

	// Forged TrainTask ownerReference on a bare Pod must also be subject to Pod guardrails.
	forgedPod := &corev1.Pod{
		Name: "forged-pod", Namespace: testNS,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: testAPIVersion,
			Kind:       testKindTrainTask,
			Name:       "ghost-task",
			UID:        types.UID("00000000-0000-0000-0000-000000000000"),
		}},
		Spec: privilegedPodSpec,
	}
	rawPod, _ := json.Marshal(forgedPod)
	podVal := &PodValidator{Client: cl, APIReader: cl, Options: opts}
	if pResp := podVal.Handle(context.Background(), admission.Request{
		Operation: admissionv1.Create,
		Namespace: testNS,
		Object:    runtime.RawExtension{Raw: rawPod},
	}); pResp.Allowed {
		t.Fatalf("expected forged TrainTask ownerReference Pod to be denied by guardrails, got allowed=%v", pResp.Allowed)
	}
}
