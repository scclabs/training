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
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func TestManagerSchemeCoversWatchedTypes(t *testing.T) {
	for _, obj := range []runtime.Object{
		&corev1.Node{},
		&corev1.Pod{},
		&corev1.Service{},
		&networkingv1.NetworkPolicy{},
		&trainingv1alpha1.TrainTask{},
		&trainerv1alpha1.TrainJob{},
		&trainerv1alpha1.TrainingRuntime{},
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

func TestManagerCacheServiceAndNetworkPolicyTransforms(t *testing.T) {
	opts := managerCacheOptions()

	// Service & NetworkPolicy must have managed label selector AND strip unused fields.
	var foundSvc, foundNP bool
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
		case *networkingv1.NetworkPolicy:
			foundNP = true
			if v.Label == nil || v.Label.Empty() {
				t.Fatal("NetworkPolicy cache must filter by managed-by label selector")
			}
			np := &networkingv1.NetworkPolicy{}
			np.Name = "np"
			np.Annotations = map[string]string{lastAppliedConfigAnnotation: "{}"}
			out, err := v.Transform(np)
			if err != nil || len(out.(*networkingv1.NetworkPolicy).Annotations) != 0 {
				t.Fatalf("NetworkPolicy transform failed: %+v %v", out, err)
			}
		case *jobsetv1alpha2.JobSet:
			if v.Label != nil {
				t.Fatalf("JobSet cache must not filter by managed-by label (Trainer v2 JobSets may be unlabeled): %v", v.Label)
			}
			if v.Transform == nil {
				t.Fatal("JobSet cache must still apply transformJobSet")
			}
		}
	}
	if !foundSvc || !foundNP {
		t.Fatalf("expected Service and NetworkPolicy in cache ByObject: svc=%v np=%v", foundSvc, foundNP)
	}
}

func TestManagerCacheWatchNamespacesAndShardSelector(t *testing.T) {
	opts, err := buildManagerCacheOptions([]string{"ns-a", "ns-b"}, "training.scclabs.dev/shard=0")
	if err != nil {
		t.Fatalf("buildManagerCacheOptions: %v", err)
	}
	if len(opts.DefaultNamespaces) != 2 {
		t.Fatalf("DefaultNamespaces = %v, want 2 namespaces", opts.DefaultNamespaces)
	}
	var hasTaskSel bool
	for k, v := range opts.ByObject {
		if _, ok := k.(*trainingv1alpha1.TrainTask); ok && v.Label != nil && !v.Label.Empty() {
			hasTaskSel = true
		}
	}
	if !hasTaskSel {
		t.Fatal("shard-label-selector must apply to TrainTask Informer")
	}
	if _, err := buildManagerCacheOptions(nil, "invalid===selector"); err == nil {
		t.Fatal("invalid shard-label-selector must return error")
	}
}

func TestManagerCacheDefaultTransformPreservesLastAppliedConfig(t *testing.T) {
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
	if outTask.Annotations[lastAppliedConfigAnnotation] == "" {
		t.Fatal("DefaultTransform must preserve kubectl last-applied-configuration on read-write CRDs before Update()")
	}
	if outTask.Annotations["custom/key"] != "val" {
		t.Fatalf("DefaultTransform lost custom annotation: %+v", outTask.Annotations)
	}
}

func TestRBACLeastPrivilegeAndConditionalRendering(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "charts", "training", "templates", "rbac.yaml"))
	if err != nil {
		t.Fatalf("read helm rbac.yaml: %v", err)
	}
	text := string(raw)
	// NodeReports must only allow create (no get/list/watch/update/patch/delete).
	idx := strings.Index(text, "- nodereports")
	if idx < 0 {
		t.Fatal("nodereports rule missing from helm rbac.yaml")
	}
	section := text[idx:min(len(text), idx+140)]
	for _, forbidden := range []string{"- get", "- list", "- update", "- patch", "- delete"} {
		if strings.Contains(section, forbidden) {
			t.Fatalf("nodereports RBAC violates least privilege (%s):\n%s", forbidden, section)
		}
	}
	if !strings.Contains(section, "- create") {
		t.Fatalf("nodereports RBAC missing create:\n%s", section)
	}
	if strings.Contains(text, "finalizers") || strings.Contains(text, "- configmaps") {
		t.Fatalf("helm rbac.yaml still contains dead finalizers or configmaps rules")
	}

	// If helm is available on PATH, render both standalone and full-integration modes.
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
		"workspace.scclabs.dev", "modelhub.scclabs.dev", "nodehealth.scclabs.dev",
		"networking.k8s.io", "finalizers", "secrets", "configmaps",
	} {
		if strings.Contains(standalone, absent) {
			t.Fatalf("default standalone RBAC must NOT grant %q:\n%s", absent, standalone)
		}
	}

	fullOut, err := exec.Command(helmBin, "template", "tj", chartDir, "-s", "templates/rbac.yaml",
		"--set", "controller.enableWorkspaceIntegration=true",
		"--set", "controller.enableModelHubIntegration=true",
		"--set", "controller.enableNodeReporting=true",
		"--set", "controller.enableTaskNetworkPolicy=true",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template full rbac failed: %v\n%s", err, fullOut)
	}
	full := string(fullOut)
	for _, present := range []string{
		"workspace.scclabs.dev", "modelhub.scclabs.dev", "nodehealth.scclabs.dev", "networking.k8s.io",
	} {
		if !strings.Contains(full, present) {
			t.Fatalf("opt-in RBAC missing %q:\n%s", present, full)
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
