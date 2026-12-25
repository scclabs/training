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

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"sigs.k8s.io/controller-runtime/pkg/cache"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	"sigs.k8s.io/yaml"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/enhancer"
	"github.com/scclabs/training/internal/render"
)

func managerCacheOptions() cache.Options {
	return buildManagerCacheOptions(nil, nil)
}

const (
	testNetworkingAPIGroup = "networking.k8s.io"
	testPodsLogResource    = "pods/log"
	testTrainerAPIGroup    = "trainer.kubeflow.org"
	testNodeName           = "node"
	testRoleWorker         = "worker"
	testValTrue            = "true"
)

func TestManagerSchemeCoversWatchedTypes(t *testing.T) {
	for _, obj := range []runtime.Object{
		&corev1.Node{},
		&corev1.Pod{},
		&corev1.Service{},
		&trainingv1alpha1.TrainTask{},
		&jobsetv1alpha2.JobSet{},
	} {
		gvks, _, err := scheme.ObjectKinds(obj)
		if err != nil {
			t.Errorf("%T is not registered in the manager scheme: %v", obj, err)
			continue
		}
		if len(gvks) == 0 {
			t.Errorf("%T resolved to no GVK", obj)
		}
	}
}

func TestManagerCacheTransformsStripHeavyUnusedFields(t *testing.T) {
	opts := managerCacheOptions()

	findTransform := func(match func(any) bool) func(any) (any, error) {
		for k, v := range opts.ByObject {
			if match(k) {
				return v.Transform
			}
		}
		return nil
	}

	node := makeHeavyNode(1)
	outNodeObj, err := findTransform(func(o any) bool { _, ok := o.(*corev1.Node); return ok })(node)
	if err != nil {
		t.Fatalf("transformNode: %v", err)
	}
	outNode := outNodeObj.(*corev1.Node)
	if len(outNode.Status.Images) != 0 || len(outNode.ManagedFields) != 0 || len(outNode.Annotations) != 0 {
		t.Fatalf("node heavy fields not stripped: images=%d mf=%d anns=%d",
			len(outNode.Status.Images), len(outNode.ManagedFields), len(outNode.Annotations))
	}
	if len(outNode.Spec.Taints) != 1 || len(outNode.Status.Conditions) != 1 {
		t.Fatalf("node health fields lost: taints=%+v conds=%+v", outNode.Spec.Taints, outNode.Status.Conditions)
	}

	pod := makeHeavyPod(1)
	pod.Status.ContainerStatuses[0].Started = new(false)
	outPodObj, err := findTransform(func(o any) bool { _, ok := o.(*corev1.Pod); return ok })(pod)
	if err != nil {
		t.Fatalf("transformPod: %v", err)
	}
	outPod := outPodObj.(*corev1.Pod)
	if len(outPod.Spec.Containers) != 0 || len(outPod.ManagedFields) != 0 {
		t.Fatalf("pod heavy fields not stripped: containers=%d mf=%d",
			len(outPod.Spec.Containers), len(outPod.ManagedFields))
	}
	if outPod.Spec.NodeName != "gpu-node-0001" ||
		outPod.Annotations["batch.kubernetes.io/job-completion-index"] != "0" ||
		len(outPod.Annotations) != 1 {
		t.Fatalf("pod required fields corrupted: node=%q anns=%+v", outPod.Spec.NodeName, outPod.Annotations)
	}
	if outPod.Status.ContainerStatuses[0].Started == nil || *outPod.Status.ContainerStatuses[0].Started {
		t.Fatalf("transformPod must preserve ContainerStatus.Started for startupProbe/DebugHolding separation")
	}

	job := &batchv1.Job{}
	job.Name = "j"
	job.Namespace = "ns"
	job.Annotations = map[string]string{lastAppliedConfigAnnotation: "{}"}
	job.Spec = batchv1.JobSpec{Parallelism: new(int32(4))}
	outJobObj, err := findTransform(func(o any) bool { _, ok := o.(*batchv1.Job); return ok })(job)
	if err != nil {
		t.Fatalf("transformJob: %v", err)
	}
	outJob := outJobObj.(*batchv1.Job)
	if outJob.Spec.Parallelism != nil || len(outJob.Annotations) != 0 {
		t.Fatalf("job fields not stripped: %+v", outJob)
	}
}

func TestManagerCacheServiceAndJobSetTransforms(t *testing.T) {
	opts := managerCacheOptions()

	var foundSvc, foundJS bool
	for k, v := range opts.ByObject {
		switch k.(type) {
		case *corev1.Service:
			foundSvc = true
			if v.Label == nil || v.Label.Empty() {
				t.Fatal("Service cache must filter by managed-by label selector")
			}
			svc := &corev1.Service{}
			svc.Name = "s"
			svc.Annotations = map[string]string{lastAppliedConfigAnnotation: "{}"}
			out, err := v.Transform(svc)
			if err != nil || len(out.(*corev1.Service).Annotations) != 0 {
				t.Fatalf("Service transform failed: %+v %v", out, err)
			}
		case *jobsetv1alpha2.JobSet:
			foundJS = true
			if v.Label == nil || v.Label.Empty() {
				t.Fatal("JobSet cache must filter by managed-by label selector")
			}
			if v.Transform == nil {
				t.Fatal("JobSet cache must apply transformJobSet")
			}
			js := &jobsetv1alpha2.JobSet{
				Name:        "js-1",
				Annotations: map[string]string{lastAppliedConfigAnnotation: "{}"},
				Spec: jobsetv1alpha2.JobSetSpec{
					Suspend: new(true),
					ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
						Name: testRoleWorker,
						Template: batchv1.JobTemplateSpec{
							Spec: batchv1.JobSpec{
								Completions: new(int32(2)),
								Template: corev1.PodTemplateSpec{
									Spec: corev1.PodSpec{
										NodeSelector: map[string]string{render.GPULabel: "H800"},
										Containers: []corev1.Container{{
											Name: render.NodeContainerName,
											Env:  []corev1.EnvVar{{Name: "BIG", Value: strings.Repeat("x", 1024)}},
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
				Status: jobsetv1alpha2.JobSetStatus{
					ReplicatedJobsStatus: []jobsetv1alpha2.ReplicatedJobStatus{{Name: testRoleWorker, Ready: 1}},
				},
			}
			outObj, err := v.Transform(js)
			if err != nil {
				t.Fatalf("transformJobSet: %v", err)
			}
			outJS := outObj.(*jobsetv1alpha2.JobSet)
			if len(outJS.Spec.ReplicatedJobs) != 1 || len(outJS.Status.ReplicatedJobsStatus) != 1 {
				t.Fatalf("transformJobSet dropped role summary or ReplicatedJobsStatus: %+v", outJS)
			}
			c0 := outJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers[0]
			gpuQty := c0.Resources.Limits[render.GPUKey]
			if len(c0.Env) != 0 || gpuQty.Value() != 8 ||
				outJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.NodeSelector[render.GPULabel] != "H800" {
				t.Fatalf("transformJobSet failed to strip env or keep limits/nodeSelector: %+v", outJS.Spec.ReplicatedJobs[0])
			}
		}
	}
	if !foundSvc || !foundJS {
		t.Fatalf("expected Service and JobSet in cache ByObject: svc=%v js=%v", foundSvc, foundJS)
	}
}

func TestManagerCacheWatchNamespaces(t *testing.T) {
	opts := buildManagerCacheOptions([]string{"ns-a", "ns-b"}, nil)
	if len(opts.DefaultNamespaces) != 2 {
		t.Fatalf("DefaultNamespaces = %v, want 2 namespaces", opts.DefaultNamespaces)
	}
}

func TestManagerCacheDualTrackAndEnhancerModes(t *testing.T) {
	const testRoleTrainer = "trainer"
	dual := buildManagerCacheOptionsWithModes(nil, nil, true, true)
	var foundNS, foundPod, foundJS bool
	for k, v := range dual.ByObject {
		switch k.(type) {
		case *corev1.Namespace:
			foundNS = true
			ns := &corev1.Namespace{
				Name: "team-a",
				Labels: map[string]string{
					enhancer.AnnEnabled: testValTrue,
					"unrelated":         "drop-me",
				},
			}
			out, err := v.Transform(ns)
			if err != nil {
				t.Fatalf("transformNamespace: %v", err)
			}
			gotNS := out.(*corev1.Namespace)
			if gotNS.Labels[enhancer.AnnEnabled] != testValTrue || gotNS.Labels["unrelated"] != "" {
				t.Fatalf("transformNamespace unexpected labels: %+v", gotNS.Labels)
			}
		case *corev1.Pod:
			foundPod = true
			if !strings.Contains(v.Label.String(), enhancer.ManagedByValue) ||
				!strings.Contains(v.Label.String(), render.ManagedByValue) {
				t.Fatalf("dual-track Pod label selector must include both managed-by values, got %q", v.Label.String())
			}
			p := &corev1.Pod{
				Name: "p1",
				Labels: map[string]string{
					render.ManagedByLabel:      enhancer.ManagedByValue,
					"volcano.sh/job-name":      "vc-1",
					jobsetv1alpha2.JobIndexKey: "0",
					"drop-label":               "x",
				},
				Annotations: map[string]string{
					enhancer.TargetContainerAnnotation:  testRoleTrainer,
					enhancer.PreflightEnabledAnnotation: testValTrue,
					"drop-ann":                          "y",
				},
			}
			out, err := v.Transform(p)
			if err != nil {
				t.Fatalf("transformPodWithEnhancer: %v", err)
			}
			gotP := out.(*corev1.Pod)
			if gotP.Labels["volcano.sh/job-name"] != "vc-1" || gotP.Labels[jobsetv1alpha2.JobIndexKey] != "0" ||
				gotP.Labels["drop-label"] != "" ||
				gotP.Annotations[enhancer.TargetContainerAnnotation] != testRoleTrainer || gotP.Annotations["drop-ann"] != "" {
				t.Fatalf("transformPodWithEnhancer unexpected metadata: labels=%v anns=%v", gotP.Labels, gotP.Annotations)
			}
		case *jobsetv1alpha2.JobSet:
			foundJS = true
			assertEnhancerJobSetCacheTransform(t, v.Transform, testRoleTrainer)
		}
	}
	if !foundNS || !foundPod || !foundJS {
		t.Fatalf("expected Namespace, Pod, and JobSet in dual-track cache: ns=%v pod=%v js=%v", foundNS, foundPod, foundJS)
	}

	enhancerOnly := buildManagerCacheOptionsWithModes(nil, nil, false, true)
	for k := range enhancerOnly.ByObject {
		if _, isJob := k.(*batchv1.Job); isJob {
			t.Fatal("pure enhancer mode must not cache batchv1.Job")
		}
	}
}

func assertEnhancerJobSetCacheTransform(t *testing.T, transform func(any) (any, error), roleName string) {
	t.Helper()
	nonIdx := batchv1.NonIndexedCompletion
	js := &jobsetv1alpha2.JobSet{
		Name:   "kf-1",
		Labels: map[string]string{render.ManagedByLabel: enhancer.ManagedByValue},
		Annotations: map[string]string{
			enhancer.AutoSSHSecretAnnotation: "kf-1-ssh-1234",
			enhancer.AnnExposePorts:          "node:8080",
			"drop-ann":                       "z",
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			Network: &jobsetv1alpha2.Network{Subdomain: "custom-sub"},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name: roleName,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{CompletionMode: &nonIdx},
				},
			}},
		},
	}
	out, err := transform(js)
	if err != nil {
		t.Fatalf("makeTransformJobSet(enhancer): %v", err)
	}
	gotJS := out.(*jobsetv1alpha2.JobSet)
	if gotJS.Labels[render.ManagedByLabel] != enhancer.ManagedByValue ||
		gotJS.Annotations[enhancer.AutoSSHSecretAnnotation] != "kf-1-ssh-1234" ||
		gotJS.Annotations[enhancer.AnnExposePorts] != "node:8080" ||
		gotJS.Annotations["drop-ann"] != "" ||
		gotJS.Spec.Network == nil || gotJS.Spec.Network.Subdomain != "custom-sub" {
		t.Fatalf("makeTransformJobSet(enhancer) unexpected metadata/network: labels=%v anns=%v net=%+v",
			gotJS.Labels, gotJS.Annotations, gotJS.Spec.Network)
	}
	if len(gotJS.Spec.ReplicatedJobs) != 1 ||
		gotJS.Spec.ReplicatedJobs[0].Template.Spec.CompletionMode == nil ||
		*gotJS.Spec.ReplicatedJobs[0].Template.Spec.CompletionMode != batchv1.NonIndexedCompletion {
		t.Fatalf("makeTransformJobSet(enhancer) dropped CompletionMode: %+v", gotJS.Spec.ReplicatedJobs)
	}
}

func TestManagerCacheDefaultTransformStripsLastAppliedConfig(t *testing.T) {
	opts := managerCacheOptions()
	if opts.DefaultTransform == nil {
		t.Fatal("DefaultTransform must be configured")
	}

	task := &trainingv1alpha1.TrainTask{}
	task.Name = "t"
	task.Namespace = "ns"
	task.ManagedFields = []metav1.ManagedFieldsEntry{{
		Manager:    "kubectl",
		Operation:  metav1.ManagedFieldsOperationApply,
		APIVersion: "training.scclabs.dev/v1alpha1",
	}}
	task.Annotations = map[string]string{
		lastAppliedConfigAnnotation: `{"apiVersion":"training.scclabs.dev/v1alpha1"}`,
		"custom/key":                "val",
	}

	outObj, err := opts.DefaultTransform(task)
	if err != nil {
		t.Fatalf("DefaultTransform(TrainTask): %v", err)
	}
	outTask := outObj.(*trainingv1alpha1.TrainTask)
	if len(outTask.ManagedFields) != 0 {
		t.Fatalf("DefaultTransform should strip ManagedFields, got %+v", outTask.ManagedFields)
	}
	if _, exists := outTask.Annotations[lastAppliedConfigAnnotation]; exists {
		t.Fatal("DefaultTransform should strip kubectl last-applied-configuration from read-only TrainTask spec cache")
	}
	if outTask.Annotations["custom/key"] != "val" {
		t.Fatalf("DefaultTransform lost custom annotation: %+v", outTask.Annotations)
	}
}

func TestRBACLeastPrivilegeAndZeroExternalCoupling(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "charts", "training", "templates", "rbac.yaml"))
	if err != nil {
		t.Fatalf("read helm rbac.yaml: %v", err)
	}
	text := string(raw)
	for _, forbidden := range []string{
		"finalizers", "- configmaps", testPodsLogResource, testNetworkingAPIGroup, testTrainerAPIGroup,
		"workspace.scclabs.dev", "modelhub.scclabs.dev", "modeldock.scclabs.dev", "nodehealth.scclabs.dev", "nodereports",
	} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("helm rbac.yaml still contains forbidden rule %q", forbidden)
		}
	}
	if !strings.Contains(text, ".Values.rbac.autoSSHSecret") {
		t.Fatal("helm rbac.yaml must guard write-only secrets create rule with .Values.rbac.autoSSHSecret")
	}

	helmBin, err := exec.LookPath("helm")
	if err != nil {
		return
	}
	chartDir := filepath.Join("..", "charts", "training")
	standaloneOut, err := exec.Command(helmBin, "template", "tj", chartDir, "-s", "templates/rbac.yaml").CombinedOutput()
	if err != nil {
		t.Fatalf("helm template standalone rbac failed: %v\n%s", err, standaloneOut)
	}
	standalone := string(standaloneOut)
	for _, absent := range []string{
		"workspace.scclabs.dev", "modelhub.scclabs.dev", "modeldock.scclabs.dev", "nodehealth.scclabs.dev", "nodereports",
		testNetworkingAPIGroup, testTrainerAPIGroup, testPodsLogResource, "finalizers", "configmaps",
	} {
		if strings.Contains(standalone, absent) {
			t.Fatalf("default standalone RBAC must NOT grant %q:\n%s", absent, standalone)
		}
	}
	if !strings.Contains(standalone, "- secrets\n    verbs:\n    - create\n") {
		t.Fatalf("default standalone RBAC must grant write-only secrets create:\n%s", standalone)
	}

	// Disabling rbac.autoSSHSecret removes the secrets rule entirely.
	noAutoSSHOut, err := exec.Command(helmBin, "template", "tj", chartDir, "-s", "templates/rbac.yaml",
		"--set", "rbac.autoSSHSecret=false",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template rbac.autoSSHSecret=false failed: %v\n%s", err, noAutoSSHOut)
	}
	if strings.Contains(string(noAutoSSHOut), "secrets") {
		t.Fatalf("rbac.autoSSHSecret=false must NOT grant any secrets RBAC:\n%s", noAutoSSHOut)
	}

	// Verify deleteFinishedTasksAfterSeconds=0, defaultTTLSecondsAfterFinished=0, runtimeImage, and autoSSHSecret flags.
	zeroTTLOut, err := exec.Command(helmBin, "template", "tj", chartDir, "-s", "templates/deployment.yaml",
		"--set", "controller.defaultTTLSecondsAfterFinished=0",
		"--set", "controller.deleteFinishedTasksAfterSeconds=0",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template zero TTL failed: %v\n%s", err, zeroTTLOut)
	}
	zeroTTLText := string(zeroTTLOut)
	if !strings.Contains(zeroTTLText, "--default-ttl-seconds-after-finished=0") ||
		!strings.Contains(zeroTTLText, "--delete-finished-tasks-after-seconds=0") ||
		!strings.Contains(zeroTTLText, "--runtime-image=ghcr.io/scclabs/training:") ||
		!strings.Contains(zeroTTLText, "--auto-ssh-secret=true") {
		t.Fatalf("Helm deployment.yaml missing expected TTL/runtime/SSH flags:\n%s", zeroTTLText)
	}
	disabledSSHOut, err := exec.Command(helmBin, "template", "tj", chartDir, "-s", "templates/deployment.yaml",
		"--set", "controller.runtimeImage=none",
		"--set", "controller.autoSSHSecret=false",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template disabled runtime/autoSSH failed: %v\n%s", err, disabledSSHOut)
	}
	disabledSSHText := string(disabledSSHOut)
	if strings.Contains(disabledSSHText, "--runtime-image=") ||
		!strings.Contains(disabledSSHText, "--auto-ssh-secret=false") {
		t.Fatalf("Helm deployment.yaml failed to disable runtimeImage/autoSSHSecret:\n%s", disabledSSHText)
	}

	// Verify rbac.autoSSHSecret=false automatically sets --auto-ssh-secret=false on Deployment,
	// configFileOnly=true still passes track flags, and all Helm overlays parse without duplicate YAML keys.
	rbacDisabledSSHOut, err := exec.Command(helmBin, "template", "tj", chartDir, "-s", "templates/deployment.yaml",
		"--set", "rbac.autoSSHSecret=false",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template rbac.autoSSHSecret=false deployment failed: %v\n%s", err, rbacDisabledSSHOut)
	}
	if !strings.Contains(string(rbacDisabledSSHOut), "--auto-ssh-secret=false") {
		t.Fatalf("rbac.autoSSHSecret=false must disable --auto-ssh-secret on Deployment:\n%s", rbacDisabledSSHOut)
	}

	cfgOnlyOut, err := exec.Command(helmBin, "template", "tj", chartDir, "-s", "templates/deployment.yaml",
		"-f", filepath.Join(chartDir, "values-enhancer.yaml"),
		"--set", "controller.configFile=/etc/training/config.yaml",
		"--set", "controller.configFileOnly=true",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template configFileOnly failed: %v\n%s", err, cfgOnlyOut)
	}
	cfgOnlyText := string(cfgOnlyOut)
	for _, wantFlag := range []string{
		"--enable-traintask=false", "--enable-enhancer=true", "--enhancer-pod-webhook=true",
	} {
		if !strings.Contains(cfgOnlyText, wantFlag) {
			t.Fatalf("configFileOnly=true dropped track flag %s:\n%s", wantFlag, cfgOnlyText)
		}
	}

	// Strict YAML unmarshaling across standalone, production+workspace, and enhancer overlays rejects duplicate keys.
	for _, overlay := range [][]string{
		nil,
		{"-f", filepath.Join(chartDir, "values-production.yaml"), "-f", filepath.Join(chartDir, "values-workspace.yaml")},
		{"-f", filepath.Join(chartDir, "values-enhancer.yaml")},
	} {
		args := append([]string{"template", "tj", chartDir}, overlay...)
		rendered, err := exec.Command(helmBin, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("helm %v failed: %v\n%s", args, err, rendered)
		}
		for doc := range strings.SplitSeq(string(rendered), "\n---\n") {
			trimmed := strings.TrimSpace(doc)
			if trimmed == "" {
				continue
			}
			var obj map[string]any
			if err := yaml.UnmarshalStrict([]byte(trimmed), &obj); err != nil {
				t.Fatalf("strict YAML unmarshal failed for helm %v: %v\n%s", args, err, trimmed)
			}
		}
	}
}

func TestHelmDeploymentFlagsMatchMainCLI(t *testing.T) {
	mainSrc, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatalf("read main.go: %v", err)
	}
	cfgSrc, err := os.ReadFile("config.go")
	if err != nil {
		t.Fatalf("read config.go: %v", err)
	}
	deploySrc, err := os.ReadFile(filepath.Join("..", "charts", "training", "templates", "deployment.yaml"))
	if err != nil {
		t.Fatalf("read deployment.yaml: %v", err)
	}
	mainText := string(mainSrc) + "\n" + string(cfgSrc)
	for line := range strings.SplitSeq(string(deploySrc), "\n") {
		trimmed := strings.TrimSpace(line)
		trimmed = strings.TrimPrefix(trimmed, "- ")
		trimmed = strings.Trim(trimmed, `"`)
		if !strings.HasPrefix(trimmed, "--") {
			continue
		}
		flagName, _, _ := strings.Cut(strings.TrimPrefix(trimmed, "--"), "=")
		flagName = strings.TrimSpace(flagName)
		if flagName == "" || strings.Contains(flagName, "{{") {
			continue
		}
		if !strings.Contains(mainText, `"`+flagName+`"`) {
			t.Errorf("Helm deployment.yaml passes flag --%s which is not defined in cmd/main.go", flagName)
		}
	}
}
