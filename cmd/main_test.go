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

	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const (
	testNetworkingAPIGroup = "networking.k8s.io"
	testPodsLogResource    = "pods/log"
	testTrainerAPIGroup    = "trainer.kubeflow.org"
	testNodeName           = "node"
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
						Name: "worker",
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
					ReplicatedJobsStatus: []jobsetv1alpha2.ReplicatedJobStatus{{Name: "worker", Ready: 1}},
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
	opts := buildManagerCacheOptions([]string{"ns-a", "ns-b"})
	if len(opts.DefaultNamespaces) != 2 {
		t.Fatalf("DefaultNamespaces = %v, want 2 namespaces", opts.DefaultNamespaces)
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
	for _, forbidden := range []string{
		"finalizers", "- configmaps", testPodsLogResource, testNetworkingAPIGroup, testTrainerAPIGroup,
		"workspace.scclabs.dev", "modelhub.scclabs.dev",
	} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("helm rbac.yaml still contains forbidden rule %q", forbidden)
		}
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
		"workspace.scclabs.dev", "modelhub.scclabs.dev", "nodehealth.scclabs.dev",
		testNetworkingAPIGroup, testTrainerAPIGroup, testPodsLogResource, "finalizers", "secrets", "configmaps",
	} {
		if strings.Contains(standalone, absent) {
			t.Fatalf("default standalone RBAC must NOT grant %q:\n%s", absent, standalone)
		}
	}

	optInOut, err := exec.Command(helmBin, "template", "tj", chartDir, "-s", "templates/rbac.yaml",
		"--set", "controller.enableNodeReporting=true",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template node reporting rbac failed: %v\n%s", err, optInOut)
	}
	if !strings.Contains(string(optInOut), "nodehealth.scclabs.dev") {
		t.Fatalf("opt-in RBAC missing nodehealth.scclabs.dev:\n%s", optInOut)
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
