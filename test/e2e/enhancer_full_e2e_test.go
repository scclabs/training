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
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/diagnosis"
	"github.com/scclabs/training/internal/enhancer"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
)

const (
	enhTestImage       = "registry.local/training:e2e"
	enhValFalse        = "false"
	enhGuardrailEnf    = "enforce"
	enhRoleTrainer     = "trainer"
	enhRayClusterLabel = "ray.io/cluster"
	enhVolcanoJobLabel = "volcano.sh/job-name"
)

func setNamespaceLabels(t *testing.T, ns string, labels map[string]string) {
	t.Helper()
	var obj corev1.Namespace
	if err := e2eClient.Get(testCtx(t), types.NamespacedName{Name: ns}, &obj); err != nil {
		t.Fatalf("get namespace %s: %v", ns, err)
	}
	if obj.Labels == nil {
		obj.Labels = map[string]string{}
	}
	maps.Copy(obj.Labels, labels)
	if err := e2eClient.Update(testCtx(t), &obj); err != nil {
		t.Fatalf("update namespace %s labels: %v", ns, err)
	}
}

func enhJobOwnerRef(jsName string) []metav1.OwnerReference {
	return []metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Name:       jsName + "-" + enhRoleTrainer + "-0",
		UID:        types.UID("job-uid-" + jsName),
		Controller: new(true),
	}}
}

func makeEnhancerJobSet(
	ns, name, generateName string,
	anns map[string]string,
	roleName string,
	replicas int32,
	cmd, args []string,
) *jobsetv1alpha2.JobSet {
	return &jobsetv1alpha2.JobSet{
		Name:         name,
		GenerateName: generateName,
		Namespace:    ns,
		Annotations:  anns,
		Spec: jobsetv1alpha2.JobSetSpec{
			FailurePolicy: &jobsetv1alpha2.FailurePolicy{MaxRestarts: 3},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name:     roleName,
				Replicas: 1,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Completions: new(replicas),
						Parallelism: new(replicas),
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyNever,
								Containers: []corev1.Container{{
									Name:    render.NodeContainerName,
									Image:   e2eTestImage,
									Command: cmd,
									Args:    args,
									Resources: corev1.ResourceRequirements{
										Limits: corev1.ResourceList{render.GPUKey: resource.MustParse("8")},
									},
								}},
							},
						},
					},
				},
			}},
		},
	}
}

func countSuspectedNodeEvents(t *testing.T, ns, nodeName, reasonSubstr string) int {
	t.Helper()
	var evList corev1.EventList
	if err := e2eClient.List(testCtx(t), &evList, client.InNamespace(ns)); err != nil {
		t.Fatalf("list events in %s: %v", ns, err)
	}
	n := 0
	for i := range evList.Items {
		ev := &evList.Items[i]
		if ev.Reason != diagnosis.SuspectedNodeFaultReason {
			continue
		}
		if nodeName != "" && (ev.Related == nil || ev.Related.Name != nodeName) {
			continue
		}
		if reasonSubstr != "" && !strings.Contains(ev.Message, reasonSubstr) {
			continue
		}
		n++
	}
	return n
}

func assertNoEnhancerServices(t *testing.T, ns string) {
	t.Helper()
	waitFor(t, "zero enhancer Services in "+ns, func() (bool, error) {
		var list corev1.ServiceList
		if err := e2eClient.List(testCtx(t), &list,
			client.InNamespace(ns), client.MatchingLabels{render.ManagedByLabel: enhancer.ManagedByValue}); err != nil {
			return false, err
		}
		if len(list.Items) != 0 {
			return false, fmt.Errorf("remaining enhancer Services: %d", len(list.Items))
		}
		return true, nil
	})
}

// TestE2E_Enhancer_PureMode_GenerateName_Services_PodGroup_And_SSA verifies all
// positive Enhancer workflows under pure-enhancer mode (--enable-traintask=false):
//   - Namespace pod-enabled=true + enabled=false opt-in isolation & mpod-ns/vpod-ns
//   - generateName JobSet with auto-SSH Secret, UID 65532 bootstrap, DisruptionTarget-first FailurePolicy
//   - Leader (-svc) + All (-svc-all) Services, NonIndexed selector, live expose-ports update & GC
//   - Trainer SSA UPDATE preserving nil scheduling clears & deleted labels while retaining enhancements
//   - Args-only ReplicatedJob falling back to native training-sshd sidecar
//   - PodGroupReconciler full lifecycle (preflight pass metric, peer grey-fault attribution, NodeHealth watch)
//   - JobSet preflight passed metric, grey-fault, NodeHealth watch, and zero-orphan cleanup on completion.
func TestE2E_Enhancer_PureMode_GenerateName_Services_PodGroup_And_SSA(t *testing.T) {
	ctx := testCtx(t)
	ns := newTestNamespace(t, "enh-pure")
	setNamespaceLabels(t, ns, map[string]string{
		enhancer.AnnEnabled:      enhValFalse,
		enhancer.LabelPodEnabled: e2eValTrue,
		enhancer.AnnGuardrails:   enhGuardrailEnf,
	})

	proc := startManager(t, managerOpts{
		watchNamespaces: []string{ns},
		enableWebhook:   true,
		runtimeImage:    enhTestImage,
		extraArgs: []string{
			"--enable-traintask=false",
			"--enable-enhancer=true",
			"--enhancer-default-preflight=true",
			"--enhancer-enforce-guardrails=true",
			"--preflight-settle-seconds=0",
		},
	})
	registerEnhancerWebhooks(t, ns, proc.webhookPort, proc.webhookCAPEM)

	// --- A. Namespace pod-enabled=true + enabled=false isolation ---
	// 1. Unlabeled standalone Pod in pod-enabled=true namespace IS enhanced by mpod-ns/vpod-ns.
	nsPod := &corev1.Pod{
		Name:      "vc-pass-0",
		Namespace: ns,
		Labels:    map[string]string{enhVolcanoJobLabel: "vc-pass"},
		Annotations: map[string]string{
			enhancer.AnnPreflightScript: "echo ok",
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			NodeName:      e2eNode0,
			Containers: []corev1.Container{{
				Name:    enhRoleTrainer,
				Image:   e2eTestImage,
				Command: []string{"python3", "train.py"},
			}},
		},
	}
	if err := e2eClient.Create(ctx, nsPod); err != nil {
		t.Fatalf("create unlabeled Pod in pod-enabled namespace: %v", err)
	}
	var gotNSPod corev1.Pod
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: nsPod.Name}, &gotNSPod); err != nil {
		t.Fatal(err)
	}
	if gotNSPod.Labels[render.ManagedByLabel] != enhancer.ManagedByValue ||
		gotNSPod.Annotations[enhancer.PreflightEnabledAnnotation] != e2eValTrue ||
		len(gotNSPod.Spec.InitContainers) != 1 {
		t.Fatalf("mpod-ns failed to mutate unlabeled Pod: labels=%v anns=%v inits=%d",
			gotNSPod.Labels, gotNSPod.Annotations, len(gotNSPod.Spec.InitContainers))
	}

	// 2. External JobSet without explicit opt-in is NOT mutated when namespace enabled=false.
	unoptedJS := makeEnhancerJobSet(ns, "unopted-js", "", nil, enhRoleTrainer, 1, []string{"true"}, nil)
	if err := e2eClient.Create(ctx, unoptedJS); err != nil {
		t.Fatalf("create unopted JobSet: %v", err)
	}
	var gotUnopted jobsetv1alpha2.JobSet
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: unoptedJS.Name}, &gotUnopted); err != nil {
		t.Fatal(err)
	}
	if gotUnopted.Labels[render.ManagedByLabel] != "" || gotUnopted.Annotations[enhancer.EnhancerAppliedAnnotation] != "" {
		t.Fatalf("unopted JobSet must not be mutated when ns enabled=false: labels=%v anns=%v",
			gotUnopted.Labels, gotUnopted.Annotations)
	}

	// 3. Pod with enabled=false opts out of mutation yet STILL enforces guardrails.
	optOutPod := &corev1.Pod{
		Name:        "optout-pod",
		Namespace:   ns,
		Annotations: map[string]string{enhancer.AnnEnabled: enhValFalse},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:    enhRoleTrainer,
				Image:   e2eTestImage,
				Command: []string{"true"},
			}},
		},
	}
	if err := e2eClient.Create(ctx, optOutPod); err != nil {
		t.Fatalf("create opt-out Pod: %v", err)
	}
	var gotOptOut corev1.Pod
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: optOutPod.Name}, &gotOptOut); err != nil {
		t.Fatal(err)
	}
	if gotOptOut.Labels[render.ManagedByLabel] != "" {
		t.Fatalf("opt-out Pod must not be mutated: labels=%v", gotOptOut.Labels)
	}
	optOutEvil := optOutPod.DeepCopy()
	optOutEvil.Name = "optout-evil-pod"
	optOutEvil.ResourceVersion = ""
	optOutEvil.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: new(true)}
	if err := e2eClient.Create(ctx, optOutEvil); err == nil {
		t.Fatal("opt-out Pod in guardrails=enforce namespace must still be denied when privileged")
	}

	// --- B. generateName JobSet + Leader/All Services + NonIndexed + dynamic expose-ports GC ---
	genJS := makeEnhancerJobSet(ns, "", "enh-gen-", map[string]string{
		enhancer.AnnEnabled:                  e2eValTrue,
		enhancer.AnnPreflight:                "auto",
		enhancer.AnnSSH:                      "builtin",
		enhancer.AnnHostfile:                 "OpenMPI",
		enhancer.AnnFastFailExitCodes:        "2,127",
		enhancer.AnnIgnorePreemptionRestarts: e2eValTrue,
		enhancer.AnnExposePorts:              "trainer:8080:Leader:http:http,trainer:9090:All:metrics",
	}, enhRoleTrainer, 2, []string{"torchrun", "train.py"}, nil)
	if err := e2eClient.Create(ctx, genJS); err != nil {
		t.Fatalf("create generateName JobSet: %v", err)
	}
	if genJS.Name == "" || !strings.HasPrefix(genJS.Name, "enh-gen-") {
		t.Fatalf("expected generated JobSet name, got %q", genJS.Name)
	}
	sshSecName := genJS.Annotations[enhancer.AutoSSHSecretAnnotation]
	if !strings.Contains(sshSecName, "-ssh-") {
		t.Fatalf("expected valid -ssh- secret name for generateName JobSet, got %q", sshSecName)
	}
	// Verify training-bootstrap pins UID/GID 65532 and DisruptionTarget precedes FastFail.
	bootC := genJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.InitContainers[0]
	if bootC.Name != naming.ReservedContainerBootstrap ||
		bootC.SecurityContext == nil || bootC.SecurityContext.RunAsUser == nil ||
		*bootC.SecurityContext.RunAsUser != 65532 || *bootC.SecurityContext.RunAsGroup != 65532 {
		t.Fatalf("training-bootstrap must pin UID/GID 65532, got %+v", bootC.SecurityContext)
	}
	if len(genJS.Spec.FailurePolicy.Rules) != 2 ||
		genJS.Spec.FailurePolicy.Rules[0].Action != jobsetv1alpha2.RestartJobSetAndIgnoreMaxRestarts ||
		genJS.Spec.FailurePolicy.Rules[1].Action != jobsetv1alpha2.FailJobSet {
		t.Fatalf("DisruptionTarget must precede FastFail: %+v", genJS.Spec.FailurePolicy.Rules)
	}

	leaderSvcName := genJS.Name + "-" + enhRoleTrainer + "-svc"
	allSvcName := genJS.Name + "-" + enhRoleTrainer + "-svc-all"
	waitFor(t, "auto SSH Secret + Leader and All Services created", func() (bool, error) {
		var sec corev1.Secret
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: sshSecName}, &sec); err != nil {
			return false, err
		}
		if len(sec.OwnerReferences) != 1 || sec.OwnerReferences[0].UID != genJS.UID {
			return false, fmt.Errorf("unexpected secret owner refs: %+v", sec.OwnerReferences)
		}
		var lSvc, aSvc corev1.Service
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: leaderSvcName}, &lSvc); err != nil {
			return false, err
		}
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: allSvcName}, &aSvc); err != nil {
			return false, err
		}
		if lSvc.Spec.Selector[batchv1.JobCompletionIndexAnnotation] != "0" ||
			lSvc.Spec.Selector[jobsetv1alpha2.JobIndexKey] != "0" ||
			aSvc.Spec.Selector[batchv1.JobCompletionIndexAnnotation] != "" {
			return false, fmt.Errorf("unexpected selectors leader=%v all=%v", lSvc.Spec.Selector, aSvc.Spec.Selector)
		}
		return true, nil
	})

	// Live UPDATE expose-ports: change Leader port 8080->8081 and drop All port -> All Service GC'd.
	waitFor(t, "update expose-ports on generateName JobSet", func() (bool, error) {
		var latest jobsetv1alpha2.JobSet
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: genJS.Name}, &latest); err != nil {
			return false, err
		}
		latest.Annotations[enhancer.AnnExposePorts] = "trainer:8081:Leader:http:http"
		return e2eClient.Update(ctx, &latest) == nil, nil
	})
	waitFor(t, "Leader Service patched to 8081 and All Service GCed", func() (bool, error) {
		var lSvc corev1.Service
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: leaderSvcName}, &lSvc); err != nil {
			return false, err
		}
		if len(lSvc.Spec.Ports) != 1 || lSvc.Spec.Ports[0].Port != 8081 {
			return false, fmt.Errorf("leader port=%+v, want 8081", lSvc.Spec.Ports)
		}
		var aSvc corev1.Service
		err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: allSvcName}, &aSvc)
		return apierrors.IsNotFound(err), nil
	})

	// NonIndexed JobSet omits batch.kubernetes.io/job-completion-index selector on Leader Service.
	nonIdx := batchv1.NonIndexedCompletion
	niJS := makeEnhancerJobSet(ns, "nonidx-js", "", map[string]string{
		enhancer.AnnEnabled:     e2eValTrue,
		enhancer.AnnExposePorts: "trainer:7070:Leader:dash",
	}, enhRoleTrainer, 1, []string{"true"}, nil)
	niJS.Spec.ReplicatedJobs[0].Template.Spec.CompletionMode = &nonIdx
	if err := e2eClient.Create(ctx, niJS); err != nil {
		t.Fatalf("create NonIndexed JobSet: %v", err)
	}
	waitFor(t, "NonIndexed Leader Service omits completion index", func() (bool, error) {
		var svc corev1.Service
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "nonidx-js-trainer-svc"}, &svc); err != nil {
			return false, err
		}
		if _, hasIdx := svc.Spec.Selector[batchv1.JobCompletionIndexAnnotation]; hasIdx {
			return false, fmt.Errorf("NonIndexed Service must omit completion-index selector: %v", svc.Spec.Selector)
		}
		return true, nil
	})

	// --- C. Trainer SSA UPDATE nil-clear & label deletion + Args-only SSH sidecar ---
	ssaJS := makeEnhancerJobSet(ns, "ssa-args-js", "", map[string]string{
		enhancer.AnnEnabled: e2eValTrue,
		enhancer.AnnSSH:     "builtin",
	}, enhRoleTrainer, 1, nil, []string{"--serve"})
	ssaJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Labels = map[string]string{"user-old": "v1"}
	ssaJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.NodeSelector = map[string]string{"pool": "gpu-a"}
	if err := e2eClient.Create(ctx, ssaJS); err != nil {
		t.Fatalf("create args-only SSA JobSet: %v", err)
	}
	hasSSHDSidecar := slices.ContainsFunc(
		ssaJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.InitContainers,
		func(c corev1.Container) bool { return c.Name == naming.ReservedContainerSSHD },
	)
	if !hasSSHDSidecar {
		t.Fatalf("args-only SSH JobSet must inject native training-sshd sidecar")
	}
	// Simulate SSA UPDATE clearing NodeSelector to nil and replacing user-old label with user-new.
	updSSA := ssaJS.DeepCopy()
	updSSA.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.NodeSelector = nil
	updSSA.Spec.ReplicatedJobs[0].Template.Spec.Template.Labels = map[string]string{"user-new": "v2"}
	updSSA.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.InitContainers = nil
	if err := e2eClient.Update(ctx, updSSA); err != nil {
		t.Fatalf("SSA UPDATE with nil NodeSelector and deleted label failed: %v", err)
	}
	tplMeta := updSSA.Spec.ReplicatedJobs[0].Template.Spec.Template
	if tplMeta.Spec.NodeSelector != nil {
		t.Fatalf("nil NodeSelector was resurrected across SSA UPDATE: %v", tplMeta.Spec.NodeSelector)
	}
	if _, resurrected := tplMeta.Labels["user-old"]; resurrected || tplMeta.Labels["user-new"] != "v2" {
		t.Fatalf("SSA label deletion/replacement broken: %v", tplMeta.Labels)
	}
	if tplMeta.Labels[render.ManagedByLabel] != enhancer.ManagedByValue || len(tplMeta.Spec.InitContainers) < 2 {
		t.Fatalf("enhancer initContainers/labels lost across SSA UPDATE: labels=%v inits=%d",
			tplMeta.Labels, len(tplMeta.Spec.InitContainers))
	}

	// --- D. PodGroupReconciler + JobSet preflight pass, peer grey-fault & NodeHealth ---
	// 1. Mark vc-pass-0 Ready -> training_enhancer_preflight_results_total{kind="Pod",result="passed",class="all"}.
	gotNSPod.Status = corev1.PodStatus{
		Phase:      corev1.PodRunning,
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:    enhRoleTrainer,
			Ready:   true,
			Started: new(true),
			State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
		}},
	}
	if err := e2eClient.Status().Update(ctx, &gotNSPod); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "Pod preflight passed metric exported", func() (bool, error) {
		v, ok := extractMetricValue(
			proc.scrapeMetrics(t),
			`training_enhancer_preflight_results_total{class="all",kind="Pod",result="passed"}`,
		)
		return ok && v >= 1, nil
	})

	// 2. Ray peer group grey-fault: pod 0 fails earliest (Xid 79 on e2eNode1), pod 1 fails later (NCCL on e2eNode2)
	// -> ONLY e2eNode1 blamed!
	tEarly := metav1.NewTime(time.Now().Add(-5 * time.Second))
	tLate := metav1.NewTime(time.Now().Add(-1 * time.Second))
	for _, spec := range []struct {
		name, node, msg string
		fin             metav1.Time
	}{
		{"ray-grey-0", e2eNode1, "NVRM: Xid 79 GPU has fallen off the bus", tEarly},
		{"ray-grey-1", e2eNode2, "NCCL error: unhandled system error timeout", tLate},
	} {
		p := &corev1.Pod{
			Name:      spec.name,
			Namespace: ns,
			Labels:    map[string]string{enhRayClusterLabel: "ray-grey"},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				NodeName:      spec.node,
				Containers:    []corev1.Container{{Name: enhRoleTrainer, Image: e2eTestImage, Command: []string{"true"}}},
			},
		}
		if err := e2eClient.Create(ctx, p); err != nil {
			t.Fatalf("create ray pod %s: %v", spec.name, err)
		}
		p.Status = corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: enhRoleTrainer,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 134, Message: spec.msg, FinishedAt: spec.fin},
				},
			}},
		}
		if err := e2eClient.Status().Update(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "Ray peer group blames earliest failing node e2eNode1", func() (bool, error) {
		return countSuspectedNodeEvents(t, ns, e2eNode1, "SuspectedHardwareOrCommFault") == 1, nil
	})
	if n2 := countSuspectedNodeEvents(t, ns, e2eNode2, "SuspectedHardwareOrCommFault"); n2 != 0 {
		t.Fatalf("cascading victim node e2eNode2 must NOT be blamed, got %d events", n2)
	}

	// 3. Dedicated test node turns NodeReady=False -> proactive NodeUnhealthy events for active Pod & JobSet.
	badWatchNode := createTestNode(t, "enh-watch-bad")
	// Active Pod on badWatchNode
	activePod := &corev1.Pod{
		Name:      "watch-pod-0",
		Namespace: ns,
		Labels:    map[string]string{enhVolcanoJobLabel: "vc-watch"},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			NodeName:      badWatchNode,
			Containers:    []corev1.Container{{Name: enhRoleTrainer, Image: e2eTestImage, Command: []string{"true"}}},
		},
	}
	if err := e2eClient.Create(ctx, activePod); err != nil {
		t.Fatal(err)
	}
	activePod.Status = corev1.PodStatus{
		Phase:      corev1.PodRunning,
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
	}
	if err := e2eClient.Status().Update(ctx, activePod); err != nil {
		t.Fatal(err)
	}
	// Active JobSet Pods (both replicas Ready to satisfy expected=2 for preflight passed metric;
	// replica 0 sits on badWatchNode so NodeReady=False triggers NodeUnhealthy on the JobSet).
	for idx, nodeName := range []string{badWatchNode, e2eNode0} {
		jsPod := &corev1.Pod{
			Name:            fmt.Sprintf("%s-trainer-0-%d", genJS.Name, idx),
			Namespace:       ns,
			OwnerReferences: enhJobOwnerRef(genJS.Name),
			Labels: map[string]string{
				render.ManagedByLabel:                enhancer.ManagedByValue,
				jobsetv1alpha2.JobSetNameKey:         genJS.Name,
				jobsetv1alpha2.ReplicatedJobNameKey:  enhRoleTrainer,
				batchv1.JobCompletionIndexAnnotation: strconv.Itoa(idx),
			},
			Annotations: map[string]string{
				enhancer.TargetContainerAnnotation:  render.NodeContainerName,
				enhancer.PreflightEnabledAnnotation: e2eValTrue,
			},
			Spec: corev1.PodSpec{
				NodeName:   nodeName,
				Containers: []corev1.Container{{Name: render.NodeContainerName, Image: e2eTestImage}},
			},
		}
		if err := e2eClient.Create(ctx, jsPod); err != nil {
			t.Fatal(err)
		}
		jsPod.Status = corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: render.NodeContainerName, Ready: true, Started: new(true),
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
			}},
		}
		if err := e2eClient.Status().Update(ctx, jsPod); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "JobSet preflight passed metric exported", func() (bool, error) {
		v, ok := extractMetricValue(
			proc.scrapeMetrics(t),
			`training_enhancer_preflight_results_total{class="all",kind="JobSet",result="passed"}`,
		)
		return ok && v >= 1, nil
	})

	setNodeConditions(t, badWatchNode, []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}})
	waitFor(t, "NodeUnhealthy events emitted for active Pod & JobSet on badWatchNode", func() (bool, error) {
		return countSuspectedNodeEvents(t, ns, badWatchNode, "NodeUnhealthy") >= 2, nil
	})

	// 4. Complete all active JobSets -> verify zero orphan enhancer Services remain.
	completeJobSet(t, ns, genJS.Name, true)
	completeJobSet(t, ns, niJS.Name, true)
	completeJobSet(t, ns, ssaJS.Name, true)
	assertNoEnhancerServices(t, ns)
}

// TestE2E_Enhancer_SecurityMatrix_AntiSpoofing_And_AntiPoisoning verifies:
//   - Full PodSpec security guardrail matrix on BOTH JobSets and Pods
//   - Anti-spoofing and marker-tamper rejections on CREATE and UPDATE
//   - Safe FailurePolicy skips for OnFailure & TerminatingOrFailed
//   - Majority vs minority preflight anti-poisoning (zero false bad-node events on 2/4 failure)
//   - Non-isolatable classes (config, single-replica storage) never poison nodes or fall through to grey-fault.
func TestE2E_Enhancer_SecurityMatrix_AntiSpoofing_And_AntiPoisoning(t *testing.T) {
	ctx := testCtx(t)
	ns := newTestNamespace(t, "enh-sec")
	setNamespaceLabels(t, ns, map[string]string{
		enhancer.AnnEnabled:      e2eValTrue,
		enhancer.LabelPodEnabled: e2eValTrue,
		enhancer.AnnGuardrails:   enhGuardrailEnf,
	})

	proc := startManager(t, managerOpts{
		watchNamespaces:  []string{ns},
		enableWebhook:    true,
		webhookNamespace: ns,
		runtimeImage:     enhTestImage,
		requireNonRoot:   true,
		extraArgs: []string{
			"--enable-traintask=true",
			"--enable-enhancer=true",
			"--enhancer-default-preflight=true",
			"--enhancer-enforce-guardrails=true",
			"--preflight-settle-seconds=1",
		},
	})
	registerEnhancerWebhooks(t, ns, proc.webhookPort, proc.webhookCAPEM)

	validNonRootSC := &corev1.PodSecurityContext{
		RunAsNonRoot: new(true),
		RunAsUser:    new(int64(1000)),
	}
	basePod := func(name string) *corev1.Pod {
		return &corev1.Pod{
			Name:      name,
			Namespace: ns,
			Spec: corev1.PodSpec{
				RestartPolicy:   corev1.RestartPolicyNever,
				SecurityContext: validNonRootSC.DeepCopy(),
				Containers: []corev1.Container{{
					Name:    enhRoleTrainer,
					Image:   e2eTestImage,
					Command: []string{"true"},
				}},
			},
		}
	}

	// --- A. Full Pod guardrail rejection matrix ---
	badPodCases := []struct {
		name   string
		mutate func(*corev1.Pod)
	}{
		{"lower-cap-sys-admin", func(p *corev1.Pod) {
			p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
				Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"cap_sys_admin"}},
			}
		}},
		{"mixed-cap-all", func(p *corev1.Pod) {
			p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
				Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"Cap_ALL"}},
			}
		}},
		{"cap-setuid", func(p *corev1.Pod) {
			p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
				Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"SETUID"}},
			}
		}},
		{"host-port", func(p *corev1.Pod) {
			p.Spec.Containers[0].Ports = []corev1.ContainerPort{{ContainerPort: 8080, HostPort: 18080}}
		}},
		{"allow-privesc", func(p *corev1.Pod) {
			p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{AllowPrivilegeEscalation: new(true)}
		}},
		{"selinux-spct", func(p *corev1.Pod) {
			p.Spec.SecurityContext.SELinuxOptions = &corev1.SELinuxOptions{Type: "spc_t"}
		}},
		{"host-network", func(p *corev1.Pod) { p.Spec.HostNetwork = true }},
		{"host-pid", func(p *corev1.Pod) { p.Spec.HostPID = true }},
		{"host-ipc", func(p *corev1.Pod) { p.Spec.HostIPC = true }},
		{"host-path", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: "hp", HostPath: &corev1.HostPathVolumeSource{Path: "/tmp"}}}
		}},
		{"unmasked-proc", func(p *corev1.Pod) {
			unm := corev1.UnmaskedProcMount
			p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{ProcMount: &unm}
		}},
		{"mount-var-run", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: "v", EmptyDir: &corev1.EmptyDirVolumeSource{}}}
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "v", MountPath: "/var/run"}}
		}},
		{"hijack-runtime-bin", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: naming.RuntimeVolumeName, EmptyDir: &corev1.EmptyDirVolumeSource{}}}
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: naming.RuntimeVolumeName, MountPath: "/var/run/training/bin"}}
		}},
		{"writable-ssh-keys", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: naming.SSHKeyVolumeName, Secret: &corev1.SecretVolumeSource{SecretName: "k"}}}
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: naming.SSHKeyVolumeName, MountPath: "/var/run/training/ssh-keys"}}
		}},
		{"root-user-denied", func(p *corev1.Pod) {
			p.Spec.SecurityContext = &corev1.PodSecurityContext{RunAsUser: new(int64(0))}
		}},
		{"spoof-jobset-name", func(p *corev1.Pod) {
			p.Labels = map[string]string{jobsetv1alpha2.JobSetNameKey: "nonexistent-js", enhancer.AnnEnabled: e2eValTrue}
			p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: new(true)}
		}},
		{"unknown-enhancer-ann", func(p *corev1.Pod) {
			p.Annotations = map[string]string{enhancer.Prefix + "bogus-key": e2eValTrue}
		}},
	}
	for _, tc := range badPodCases {
		t.Run("pod-deny/"+tc.name, func(t *testing.T) {
			p := basePod("deny-" + tc.name)
			tc.mutate(p)
			if err := e2eClient.Create(ctx, p); err == nil {
				t.Fatalf("expected Pod %s to be denied by PodValidator", tc.name)
			}
		})
	}

	// --- B. JobSet guardrail, spoofed OwnerRef, UPDATE marker tamper & bad expose-ports ---
	makeNonRootJS := func(name string, anns map[string]string) *jobsetv1alpha2.JobSet {
		js := makeEnhancerJobSet(ns, name, "", anns, enhRoleTrainer, 1, []string{"true"}, nil)
		js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.SecurityContext = validNonRootSC.DeepCopy()
		return js
	}
	// 1. JobSet with forged TrainTask OwnerRef + privileged container -> DENIED!
	spoofJS := makeNonRootJS("spoof-tt-owner", nil)
	spoofJS.Labels = map[string]string{render.TaskLabel: "fake-tt"}
	spoofJS.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: trainingv1alpha1.GroupVersion.String(),
		Kind:       "TrainTask",
		Name:       "fake-tt",
		UID:        types.UID("00000000-0000-0000-0000-000000000099"),
		Controller: new(true),
	}}
	spoofJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
		Privileged: new(true),
	}
	if err := e2eClient.Create(ctx, spoofJS); err == nil {
		t.Fatal("expected JobSet with forged TrainTask OwnerRef + privileged container to be DENIED")
	}

	// 2. JobSet with bad expose-ports (numeric-only / double-hyphen) -> DENIED!
	for _, badPort := range []string{"trainer:8080:Leader:1234", "trainer:8080:Leader:a--b"} {
		badPJS := makeNonRootJS("bad-port-"+strings.ReplaceAll(badPort[20:], "-", "x"), map[string]string{
			enhancer.AnnExposePorts: badPort,
		})
		if err := e2eClient.Create(ctx, badPJS); err == nil {
			t.Fatalf("expected bad expose-ports %q to be DENIED", badPort)
		}
	}

	// 3. Valid JobSet UPDATE tampering with managed-by, auto-ssh-secret, or adding TrainTask OwnerRef -> DENIED!
	validJS := makeNonRootJS("tamper-target-js", map[string]string{enhancer.AnnSSH: "builtin"})
	if err := e2eClient.Create(ctx, validJS); err != nil {
		t.Fatalf("create valid JobSet: %v", err)
	}
	tamper1 := validJS.DeepCopy()
	tamper1.Labels[render.ManagedByLabel] = "attacker"
	if err := e2eClient.Update(ctx, tamper1); err == nil {
		t.Fatal("expected JobSet UPDATE mutating managed-by to be DENIED")
	}
	tamper2 := validJS.DeepCopy()
	tamper2.Annotations[enhancer.AutoSSHSecretAnnotation] = "stolen-secret"
	if err := e2eClient.Update(ctx, tamper2); err == nil {
		t.Fatal("expected JobSet UPDATE mutating auto-ssh-secret to be DENIED")
	}
	tamper3 := validJS.DeepCopy()
	tamper3.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: trainingv1alpha1.GroupVersion.String(),
		Kind:       "TrainTask",
		Name:       "fake-tt",
		UID:        types.UID("fake-uid"),
		Controller: new(true),
	}}
	if err := e2eClient.Update(ctx, tamper3); err == nil {
		t.Fatal("expected JobSet UPDATE adding TrainTask OwnerRef to be DENIED")
	}

	// 4. Valid Pod UPDATE tampering with managed-by label -> DENIED!
	validPod := basePod("tamper-target-pod")
	validPod.Annotations = map[string]string{enhancer.AnnEnabled: enhValFalse}
	if err := e2eClient.Create(ctx, validPod); err != nil {
		t.Fatalf("create valid Pod: %v", err)
	}
	podTamper := validPod.DeepCopy()
	podTamper.Labels = map[string]string{render.ManagedByLabel: enhancer.ManagedByValue}
	if err := e2eClient.Update(ctx, podTamper); err == nil {
		t.Fatal("expected Pod UPDATE injecting managed-by=training-enhancer to be DENIED")
	}

	// 5. Safe FailurePolicy skip on RestartPolicy=OnFailure and PodReplacementPolicy=TerminatingOrFailed.
	onFailJS := makeNonRootJS("onfail-skip-js", map[string]string{
		enhancer.AnnFastFailExitCodes:        "2",
		enhancer.AnnIgnorePreemptionRestarts: e2eValTrue,
	})
	onFailJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyOnFailure
	if err := e2eClient.Create(ctx, onFailJS); err != nil {
		t.Fatalf("OnFailure JobSet should be accepted with FailurePolicy skipped: %v", err)
	}
	if onFailJS.Spec.ReplicatedJobs[0].Template.Spec.PodFailurePolicy != nil {
		t.Fatal("OnFailure JobSet must NOT have PodFailurePolicy injected")
	}
	termPolicy := batchv1.TerminatingOrFailed
	termJS := makeNonRootJS("term-skip-js", map[string]string{enhancer.AnnFastFailExitCodes: "2"})
	termJS.Spec.ReplicatedJobs[0].Template.Spec.PodReplacementPolicy = &termPolicy
	if err := e2eClient.Create(ctx, termJS); err != nil {
		t.Fatalf("TerminatingOrFailed JobSet should be accepted with FailurePolicy skipped: %v", err)
	}
	if termJS.Spec.ReplicatedJobs[0].Template.Spec.PodFailurePolicy != nil {
		t.Fatal("TerminatingOrFailed JobSet must NOT have PodFailurePolicy injected")
	}

	// --- C. Majority preflight anti-poisoning & non-isolatable classes (no grey-fault fallthrough) ---
	majNode0 := createTestNode(t, "maj0")
	majNode1 := createTestNode(t, "maj1")
	majNode2 := createTestNode(t, "maj2")
	majNode3 := createTestNode(t, "maj3")
	majJS := makeNonRootJS("maj-pf-js", map[string]string{enhancer.AnnPreflight: "auto"})
	majJS.Spec.ReplicatedJobs[0].Template.Spec.Completions = new(int32(4))
	majJS.Spec.ReplicatedJobs[0].Template.Spec.Parallelism = new(int32(4))
	if err := e2eClient.Create(ctx, majJS); err != nil {
		t.Fatalf("create 4-replica majority preflight JobSet: %v", err)
	}
	// Include "NCCL error" in preflight detail to also verify NO fallthrough to grey-fault on majority preflight failure!
	majFailMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Class: runtimehelper.PreflightClassComm, Check: "nccl", ExitCode: 10, Detail: "NCCL error: global switch outage",
	})
	finAt := metav1.Now()
	for i, n := range []string{majNode0, majNode1, majNode2, majNode3} {
		p := &corev1.Pod{
			Name:            fmt.Sprintf("maj-pf-js-trainer-0-%d", i),
			Namespace:       ns,
			OwnerReferences: enhJobOwnerRef(majJS.Name),
			Labels: map[string]string{
				render.ManagedByLabel:                enhancer.ManagedByValue,
				jobsetv1alpha2.JobSetNameKey:         majJS.Name,
				jobsetv1alpha2.ReplicatedJobNameKey:  enhRoleTrainer,
				batchv1.JobCompletionIndexAnnotation: strconv.Itoa(i),
			},
			Annotations: map[string]string{
				enhancer.TargetContainerAnnotation:  render.NodeContainerName,
				enhancer.PreflightEnabledAnnotation: e2eValTrue,
			},
			Spec: corev1.PodSpec{
				NodeName:        n,
				SecurityContext: validNonRootSC.DeepCopy(),
				Containers:      []corev1.Container{{Name: render.NodeContainerName, Image: e2eTestImage}},
			},
		}
		if err := e2eClient.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
		if i < 2 {
			// 2 of 4 distinct nodes fail (50% > 25% anti-poisoning bound)
			p.Status = corev1.PodStatus{
				Phase: corev1.PodFailed,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: render.NodeContainerName,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{ExitCode: 10, Message: majFailMsg, FinishedAt: finAt},
					},
				}},
			}
		} else {
			p.Status = corev1.PodStatus{Phase: corev1.PodRunning}
		}
		if err := e2eClient.Status().Update(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "majority preflight failure metric recorded", func() (bool, error) {
		v, ok := extractMetricValue(
			proc.scrapeMetrics(t),
			`training_enhancer_preflight_results_total{class="comm",kind="JobSet",result="failed"}`,
		)
		return ok && v >= 1, nil
	})
	// Settle window elapsed + metric recorded: confirm ZERO SuspectedNodeFault events for any majority node!
	time.Sleep(1500 * time.Millisecond)
	for _, n := range []string{majNode0, majNode1, majNode2, majNode3} {
		if cnt := countSuspectedNodeEvents(t, ns, n, ""); cnt != 0 {
			t.Fatalf("majority preflight failure must emit ZERO SuspectedNodeFault for %s (and never fall through to grey-fault), got %d",
				n, cnt)
		}
	}
}

// TestE2E_Enhancer_APIDisconnect_RestartRecovery_Concurrency_And_Cleanup verifies:
//   - Transient HTTP 503 on Service POST does NOT block Pod preflight fault diagnosis
//   - Full TCP API server cut/heal recovers Service cleanup and grey-fault emission
//   - Hard SIGKILL manager restart sweeps Services completed during downtime & handles existing SSH Secrets
//   - Concurrent JobSet SSA updates + 8-pod peer-group burst emit exactly 1 deduplicated SuspectedNodeFault.
func TestE2E_Enhancer_APIDisconnect_RestartRecovery_Concurrency_And_Cleanup(t *testing.T) {
	ctx := testCtx(t)
	ns := newTestNamespace(t, "enh-resil")
	setNamespaceLabels(t, ns, map[string]string{
		enhancer.AnnEnabled:      e2eValTrue,
		enhancer.LabelPodEnabled: e2eValTrue,
	})

	fp := startFaultProxy(t)
	mgr1 := startManager(t, managerOpts{
		kubeconfig:      fp.kubeconfig,
		watchNamespaces: []string{ns},
		enableWebhook:   true,
		runtimeImage:    enhTestImage,
		extraArgs: []string{
			"--enable-traintask=false",
			"--enable-enhancer=true",
			"--enhancer-default-preflight=true",
			"--preflight-settle-seconds=0",
		},
	})
	cleanupWH1 := registerEnhancerWebhooks(t, ns, mgr1.webhookPort, mgr1.webhookCAPEM)

	// --- A. Transient 503 on Service POST must NOT block Pod fault diagnosis ---
	svc503Rule := fp.injectHTTPStatus(http.MethodPost, "/services", http.StatusServiceUnavailable, 2)
	jsA := makeEnhancerJobSet(ns, "proxy-js-a", "", map[string]string{
		enhancer.AnnExposePorts: "trainer:8080:Leader:http",
		enhancer.AnnPreflight:   "auto",
	}, enhRoleTrainer, 1, []string{"true"}, nil)
	if err := e2eClient.Create(ctx, jsA); err != nil {
		t.Fatalf("create proxy-js-a: %v", err)
	}
	// Inject hardware preflight failure on proxy-js-a pod while Service POST returns 503.
	pfErrNode := createTestNode(t, "enh-svc503")
	failMsg := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Class: runtimehelper.PreflightClassHardware, Check: "gpu", ExitCode: 10, Detail: "GPU missing",
	})
	podA := &corev1.Pod{
		Name:            "proxy-js-a-trainer-0-0",
		Namespace:       ns,
		OwnerReferences: enhJobOwnerRef(jsA.Name),
		Labels: map[string]string{
			render.ManagedByLabel:                enhancer.ManagedByValue,
			jobsetv1alpha2.JobSetNameKey:         jsA.Name,
			jobsetv1alpha2.ReplicatedJobNameKey:  enhRoleTrainer,
			batchv1.JobCompletionIndexAnnotation: "0",
		},
		Annotations: map[string]string{
			enhancer.TargetContainerAnnotation:  render.NodeContainerName,
			enhancer.PreflightEnabledAnnotation: e2eValTrue,
		},
		Spec: corev1.PodSpec{
			NodeName:   pfErrNode,
			Containers: []corev1.Container{{Name: render.NodeContainerName, Image: e2eTestImage}},
		},
	}
	if err := e2eClient.Create(ctx, podA); err != nil {
		t.Fatal(err)
	}
	podA.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: render.NodeContainerName,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 10, Message: failMsg, FinishedAt: metav1.Now()},
			},
		}},
	}
	if err := e2eClient.Status().Update(ctx, podA); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "503 Service POST hit, diagnosis still emitted, and Service eventually created", func() (bool, error) {
		if fp.ruleHits(svc503Rule) < 1 {
			return false, fmt.Errorf("503 rule hits=%d", fp.ruleHits(svc503Rule))
		}
		if countSuspectedNodeEvents(t, ns, pfErrNode, "PreflightHardwareFault") < 1 {
			return false, fmt.Errorf("SuspectedNodeFault not yet emitted")
		}
		var svc corev1.Service
		err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "proxy-js-a-trainer-svc"}, &svc)
		return err == nil, err
	})

	// --- B. Full TCP cut -> mutations during outage -> heal -> full convergence ---
	discNode := createTestNode(t, "enh-disc")
	podDisc := &corev1.Pod{
		Name:      "disc-pod-0",
		Namespace: ns,
		Labels:    map[string]string{enhVolcanoJobLabel: "vc-disc"},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			NodeName:      discNode,
			Containers:    []corev1.Container{{Name: enhRoleTrainer, Image: e2eTestImage, Command: []string{"true"}}},
		},
	}
	if err := e2eClient.Create(ctx, podDisc); err != nil {
		t.Fatal(err)
	}
	fp.cut()
	// During API disconnect: complete proxy-js-a AND fail disc-pod-0 with Xid 79.
	completeJobSet(t, ns, jsA.Name, true)
	podDisc.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: enhRoleTrainer,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 134, Message: "NVRM: Xid 79 GPU fallen off bus", FinishedAt: metav1.Now(),
				},
			},
		}},
	}
	if err := e2eClient.Status().Update(ctx, podDisc); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	fp.heal()

	waitFor(t, "post-heal Service cleanup and SuspectedNodeFault recovery", func() (bool, error) {
		var svc corev1.Service
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "proxy-js-a-trainer-svc"}, &svc); !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("Service still present after heal")
		}
		return countSuspectedNodeEvents(t, ns, discNode, "SuspectedHardwareOrCommFault") >= 1, nil
	})

	// --- C. Hard-kill (SIGKILL) process restart recovery & zero-orphan cleanup ---
	jsC := makeEnhancerJobSet(ns, "restart-js-c", "", map[string]string{
		enhancer.AnnSSH:         "builtin",
		enhancer.AnnExposePorts: "trainer:8080:Leader:http",
	}, enhRoleTrainer, 1, []string{"true"}, nil)
	if err := e2eClient.Create(ctx, jsC); err != nil {
		t.Fatal(err)
	}
	sshSecC := jsC.Annotations[enhancer.AutoSSHSecretAnnotation]
	waitFor(t, "restart-js-c SSH Secret & Service created before SIGKILL", func() (bool, error) {
		var sec corev1.Secret
		if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: sshSecC}, &sec); err != nil {
			return false, err
		}
		var svc corev1.Service
		err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "restart-js-c-trainer-svc"}, &svc)
		return err == nil, err
	})

	cleanupWH1()
	mgr1.killHard(t)

	// While manager is dead: complete restart-js-c.
	completeJobSet(t, ns, jsC.Name, true)

	// Start fresh manager #2 against direct envtest apiserver.
	mgr2 := startManager(t, managerOpts{
		watchNamespaces: []string{ns},
		enableWebhook:   true,
		runtimeImage:    enhTestImage,
		extraArgs: []string{
			"--enable-traintask=false",
			"--enable-enhancer=true",
			"--enhancer-default-preflight=true",
			"--preflight-settle-seconds=0",
		},
	})
	registerEnhancerWebhooks(t, ns, mgr2.webhookPort, mgr2.webhookCAPEM)
	assertNoEnhancerServices(t, ns)

	// --- D. Concurrent JobSet SSA updates + 8-pod peer-group burst dedup ---
	concJS := makeEnhancerJobSet(ns, "conc-js", "", map[string]string{
		enhancer.AnnExposePorts: "trainer:8080:Leader:http",
	}, enhRoleTrainer, 1, []string{"true"}, nil)
	if err := e2eClient.Create(ctx, concJS); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for iter := range 3 {
				for range 6 {
					var cur jobsetv1alpha2.JobSet
					if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: concJS.Name}, &cur); err != nil {
						return
					}
					cur.Spec.Suspend = new((w+iter)%2 == 0)
					if err := e2eClient.Update(ctx, &cur); err == nil {
						break
					}
				}
			}
		})
	}
	wg.Wait()
	// Verify enhancer markers survived concurrent SSA/suspend updates intact.
	var afterConc jobsetv1alpha2.JobSet
	if err := e2eClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: concJS.Name}, &afterConc); err != nil {
		t.Fatal(err)
	}
	if afterConc.Labels[render.ManagedByLabel] != enhancer.ManagedByValue ||
		afterConc.Annotations[enhancer.EnhancerAppliedAnnotation] != e2eValTrue {
		t.Fatalf("enhancer markers lost after concurrent updates: labels=%v anns=%v",
			afterConc.Labels, afterConc.Annotations)
	}

	// 8-pod Volcano peer group: 2 pods on burstBadNode fail GPU preflight simultaneously alongside 6 healthy peers
	// -> exactly 1 deduplicated SuspectedNodeFault for burstBadNode.
	burstBadNode := createTestNode(t, "burst-bad")
	burstFail := runtimehelper.FormatPreflightFailure(runtimehelper.PreflightFailure{
		Class: runtimehelper.PreflightClassHardware, Check: "gpu", ExitCode: 10, Detail: "ECC error",
	})
	for i := range 8 {
		n := e2eNode0
		if i < 2 {
			n = burstBadNode
		} else if i%2 == 0 {
			n = e2eNode1
		}
		p := &corev1.Pod{
			Name:      fmt.Sprintf("burst-vc-%d", i),
			Namespace: ns,
			Labels:    map[string]string{enhVolcanoJobLabel: "vc-burst"},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				NodeName:      n,
				Containers:    []corev1.Container{{Name: enhRoleTrainer, Image: e2eTestImage, Command: []string{"true"}}},
			},
		}
		if err := e2eClient.Create(ctx, p); err != nil {
			t.Fatalf("create burst pod %d: %v", i, err)
		}
		if i < 2 {
			p.Status = corev1.PodStatus{
				Phase: corev1.PodFailed,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: enhRoleTrainer,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{ExitCode: 10, Message: burstFail, FinishedAt: metav1.Now()},
					},
				}},
			}
		} else {
			p.Status = corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			}
		}
		if err := e2eClient.Status().Update(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "single deduplicated SuspectedNodeFault for burstBadNode", func() (bool, error) {
		return countSuspectedNodeEvents(t, ns, burstBadNode, "PreflightHardwareFault") >= 1, nil
	})
	time.Sleep(400 * time.Millisecond)
	if cnt := countSuspectedNodeEvents(t, ns, burstBadNode, "PreflightHardwareFault"); cnt != 1 {
		t.Fatalf("expected exactly 1 deduplicated SuspectedNodeFault for %s, got %d", burstBadNode, cnt)
	}

	completeJobSet(t, ns, concJS.Name, true)
	assertNoEnhancerServices(t, ns)
}
