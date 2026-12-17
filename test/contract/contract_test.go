//go:build contract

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

// Package contract checks the contract between this operator and a real
// kube-apiserver: the CRDs it ships accept and default what it expects, and
// the JobSet objects it renders pass the real JobSet CRD schema.
//
// The fake client used by the unit tests does no schema validation and no
// defaulting, so neither can regress unnoticed there. These tests start only
// an apiserver and etcd (envtest); no controller runs, so they say nothing
// about reconcile behaviour. Run them with `make test-contract`.
package contract

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/adapters/workspace"
	"github.com/scclabs/training/internal/render"
)

const testNamespace = "contract"

var k8sClient client.Client

func TestMain(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) int {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		fmt.Fprintln(os.Stderr, "KUBEBUILDER_ASSETS is not set; run these tests through `make test-contract`")
		return 1
	}
	jobSetCRD, err := jobSetCRDPath()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	crdPaths := []string{
		filepath.Join("..", "..", "config", "crd", "bases"),
		filepath.Join("testdata"),
		jobSetCRD,
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     crdPaths,
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to start envtest:", err)
		return 1
	}
	defer func() {
		if err := env.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, "Failed to stop envtest:", err)
		}
	}()

	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(trainingv1alpha1.AddToScheme(s))
	utilruntime.Must(jobsetv1alpha2.AddToScheme(s))
	k8sClient, err = client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to build client:", err)
		return 1
	}
	ns := &corev1.Namespace{Name: testNamespace}
	if err := k8sClient.Create(context.Background(), ns); err != nil {
		fmt.Fprintln(os.Stderr, "Failed to create namespace:", err)
		return 1
	}
	return m.Run()
}

// jobSetCRDPath locates the JobSet CRD inside the sigs.k8s.io/jobset module
// pinned by go.mod, so the schema under test always matches the Go types the
// operator compiles against.
func jobSetCRDPath() (string, error) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "sigs.k8s.io/jobset").Output()
	if err != nil {
		return "", fmt.Errorf("locating the JobSet module: %w", err)
	}
	return filepath.Join(strings.TrimSpace(string(out)), "config", "components", "crd", "bases", "jobset.x-k8s.io_jobsets.yaml"), nil
}

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return c
}

func mustQty(s string) *resource.Quantity {
	q := resource.MustParse(s)
	return &q
}

// renderedTask returns a TrainTask as the unit tests build them, with the
// options a given case wants.
func renderedTask(
	name string, workers, gpus int32, mutate func(*trainingv1alpha1.TrainTask),
) *trainingv1alpha1.TrainTask {
	tk := &trainingv1alpha1.TrainTask{
		Name: name, Namespace: testNamespace,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "example/nccl:latest",
			Command: []string{"echo hello"},
			Workers: new(workers),
			Resources: trainingv1alpha1.WorkerResources{
				GPUsPerWorker: new(gpus),
				CPU:           mustQty("16"),
				Memory:        mustQty("64Gi"),
			},
			GPUType: "NVIDIA-A100-SXM4-80GB",
		},
	}
	if mutate != nil {
		mutate(tk)
	}
	return tk
}

// TestRenderedObjectsPassJobSetSchema creates what the controller renders for
// a range of task shapes against the real JobSet CRD. The fake client would
// accept any structure here.
func TestRenderedObjectsPassJobSetSchema(t *testing.T) {
	opts := render.Options{
		GPULabel:          "nvidia.com/gpu.product",
		GPUTolerationKeys: []string{"nvidia.com/gpu"},
		SharedMemoryRatio: 0.5,
		DefaultQueueName:  "default-queue",
	}
	cases := []struct {
		name  string
		task  *trainingv1alpha1.TrainTask
		round render.Round
	}{
		{"single-node", renderedTask("single", 1, 1, nil), render.Round{RunID: 1, Round: 1}},
		{"multi-node-rdma", renderedTask("rdma", 2, 8, nil), render.Round{RunID: 1, Round: 1}},
		{"rdma-disabled", renderedTask("nordma", 2, 8, func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.RDMA = new(false)
		}), render.Round{RunID: 2, Round: 1}},
		{"restart-with-excluded-nodes", renderedTask("restart", 2, 8, nil),
			render.Round{RunID: 1, Round: 3, RestartCount: 2, ExcludedNodes: []string{"gn-a", "gn-b"}}},
		{"volumes-env-selectors", renderedTask("storage", 1, 1, func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
				{Name: "data", MountPath: "/data", PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}},
				{Name: "cfg", MountPath: "/etc/train", ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "train-cfg"}}},
				{Name: "creds", MountPath: "/etc/creds", Secret: &corev1.SecretVolumeSource{SecretName: "train-secret"}},
				{Name: "scratch", MountPath: "/scratch", EmptyDir: &corev1.EmptyDirVolumeSource{}},
			}
			tk.Spec.Env = []corev1.EnvVar{{Name: "FOO", Value: "bar"}}
			tk.Spec.NodeSelector = map[string]string{"pool": "gpu"}
			tk.Spec.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}}
			tk.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "regcred"}}
			tk.Spec.WorkingDir = "/workspace"
		}), render.Round{RunID: 1, Round: 1}},
		{"queue-override", renderedTask("queued", 2, 4, func(tk *trainingv1alpha1.TrainTask) {
			tk.Labels = map[string]string{render.QueueNameLabel: "gpu-small"}
		}), render.Round{RunID: 1, Round: 1}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			js := render.JobSet(tc.task, tc.round, opts)
			if err := k8sClient.Create(ctx(t), js); err != nil {
				t.Fatalf("JobSet rejected by the JobSet CRD: %v", err)
			}
		})
	}
}

// newTrainTask builds an unstructured TrainTask so a test controls exactly
// which fields are sent; typed structs would drop zero values via omitempty
// and hide both defaulting and rejection of explicit values.
func newTrainTask(name string, spec map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": trainingv1alpha1.GroupVersion.String(),
		"kind":       "TrainTask",
		"metadata":   map[string]any{"name": name, "namespace": testNamespace},
		"spec":       spec,
	}}
	return u
}

func minimalSpec() map[string]any {
	return map[string]any{
		"image":   "example/train:latest",
		"command": []any{"echo hello"},
	}
}

// TestTrainTaskDefaults pins the defaults the controller relies on: a minimal
// spec must come back from a real apiserver with every defaulted field filled.
func TestTrainTaskDefaults(t *testing.T) {
	obj := newTrainTask("defaults", minimalSpec())
	if err := k8sClient.Create(ctx(t), obj); err != nil {
		t.Fatalf("creating a minimal TrainTask: %v", err)
	}
	var got trainingv1alpha1.TrainTask
	if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(obj), &got); err != nil {
		t.Fatalf("reading the TrainTask back: %v", err)
	}

	s := got.Spec
	checks := []struct {
		field     string
		got, want any
	}{
		{"effectiveWorkers", s.EffectiveWorkers(), int32(1)},
		{"workers-nil", s.Workers == nil, true},
		{"runID", s.RunID, int32(1)},
		{"suspend", s.Suspend, false},
		{"resources-empty", s.Resources.IsEmpty(), true},
		{"resources.effectiveGPUs", s.Resources.EffectiveGPUsPerWorker(), int32(1)},
		{"faultTolerance.autoRestart", s.EffectiveAutoRestart(), true},
		{"faultTolerance.maxRestarts", s.EffectiveMaxRestarts(), int32(10)},
		{"faultTolerance.queueTimeoutSeconds", s.EffectiveQueueTimeoutSeconds(), int64(86400)},
		{"faultTolerance.maxRuntimeSeconds", s.EffectiveMaxRuntimeSeconds(), int64(604800)},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("spec.%s defaulted to %v, want %v", c.field, c.got, c.want)
		}
	}

	// Typed Go client creating a TrainTask with explicit zero FaultTolerance values
	// (including 0 = unlimited timeouts) must preserve false/0 without apiserver re-defaulting.
	explicit := &trainingv1alpha1.TrainTask{
		Name:      "explicit-no-restart",
		Namespace: testNamespace,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "example/train:latest",
			Command: []string{"echo hello"},
			Workers: new(int32(1)),
			Resources: trainingv1alpha1.WorkerResources{
				GPUsPerWorker: new(int32(0)),
			},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				AutoRestart:         new(false),
				MaxRestarts:         new(int32(0)),
				QueueTimeoutSeconds: new(int64(0)),
				MaxRuntimeSeconds:   new(int64(0)),
			},
		},
	}
	if err := k8sClient.Create(ctx(t), explicit); err != nil {
		t.Fatalf("creating typed TrainTask with autoRestart=false: %v", err)
	}
	var gotExplicit trainingv1alpha1.TrainTask
	if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(explicit), &gotExplicit); err != nil {
		t.Fatalf("reading typed TrainTask back: %v", err)
	}
	if gotExplicit.Spec.EffectiveAutoRestart() ||
		gotExplicit.Spec.FaultTolerance.MaxRestarts == nil || *gotExplicit.Spec.FaultTolerance.MaxRestarts != 0 ||
		gotExplicit.Spec.EffectiveQueueTimeoutSeconds() != 0 ||
		gotExplicit.Spec.EffectiveMaxRuntimeSeconds() != 0 ||
		gotExplicit.Spec.Resources.EffectiveGPUsPerWorker() != 0 {
		t.Fatalf("explicit zero fields overwritten by apiserver defaults: %+v", gotExplicit.Spec)
	}

	// Typed Go client omitting FaultTolerance pointer fields receives apiserver defaults (true / 10).
	omitted := &trainingv1alpha1.TrainTask{
		Name:      "typed-default-ft",
		Namespace: testNamespace,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  "example/train:latest",
			Script: "echo hello from script",
		},
	}
	if err := k8sClient.Create(ctx(t), omitted); err != nil {
		t.Fatalf("creating typed TrainTask with omitted defaults: %v", err)
	}
	var gotOmitted trainingv1alpha1.TrainTask
	if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(omitted), &gotOmitted); err != nil {
		t.Fatalf("reading typed default TrainTask back: %v", err)
	}
	if !gotOmitted.Spec.EffectiveAutoRestart() || gotOmitted.Spec.EffectiveMaxRestarts() != 10 {
		t.Fatalf("omitted FaultTolerance did not default to true/10: %+v", gotOmitted.Spec.FaultTolerance)
	}
}

// TestTrainTaskSchemaRejects checks that the validation markers are enforced
// by the apiserver and not only documented in the Go types.
func TestTrainTaskSchemaRejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(spec map[string]any)
	}{
		{"missing image", func(s map[string]any) { delete(s, "image") }},
		{"empty image", func(s map[string]any) { s["image"] = "" }},
		{"missing command", func(s map[string]any) { delete(s, "command") }},
		{"empty command", func(s map[string]any) { s["command"] = []any{} }},
		{"zero workers", func(s map[string]any) { s["workers"] = int64(0) }},
		{"too many workers", func(s map[string]any) { s["workers"] = int64(257) }},
		{"zero runID", func(s map[string]any) { s["runID"] = int64(0) }},
		{"masterPort below range", func(s map[string]any) { s["masterPort"] = int64(80) }},
		{"masterPort above range", func(s map[string]any) { s["masterPort"] = int64(70000) }},
		{"negative grace period", func(s map[string]any) { s["terminationGracePeriodSeconds"] = int64(-1) }},
		{"grace period too long", func(s map[string]any) { s["terminationGracePeriodSeconds"] = int64(3601) }},
		{"negative ttl", func(s map[string]any) { s["ttlSecondsAfterFinished"] = int64(-1) }},
		{"description too long", func(s map[string]any) { s["description"] = strings.Repeat("a", 201) }},
		{"instanceTypeRef too long", func(s map[string]any) { s["instanceTypeRef"] = strings.Repeat("a", 64) }},
		{"modelMount without cache", func(s map[string]any) {
			s["modelMounts"] = []any{map[string]any{"modelCache": ""}}
		}},
		{"modelMount relative path", func(s map[string]any) {
			s["modelMounts"] = []any{map[string]any{"modelCache": "m", "mountPath": "models/m"}}
		}},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := minimalSpec()
			tc.mutate(spec)
			err := k8sClient.Create(ctx(t), newTrainTask(fmt.Sprintf("reject-%d", i), spec))
			if err == nil {
				t.Fatal("the apiserver accepted an invalid TrainTask")
			}
			if !apierrors.IsInvalid(err) {
				t.Fatalf("want an Invalid error, got: %v", err)
			}
		})
	}
}

// TestWorkspaceInstanceTypeContract creates real workspace.scclabs.dev/v1alpha1
// InstanceType objects against the synced upstream CRD, parses them with
// workspace.ParseInstanceType, and verifies that the rendered JobSet passes
// the real JobSet CRD schema.
func TestWorkspaceInstanceTypeContract(t *testing.T) {
	flavors := []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "InstanceType",
			"metadata":   map[string]any{"name": "contract-cpu-16c61g"},
			"spec": map[string]any{
				"displayName": "CPU 16C / 61Gi",
				"cpu":         "16",
				"memory":      "61Gi",
			},
		}},
		{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "InstanceType",
			"metadata":   map[string]any{"name": "contract-gpu-5090-8x"},
			"spec": map[string]any{
				"displayName":      "8xRTX-5090",
				"cpu":              "125",
				"memory":           "990Gi",
				"gpu":              int64(8),
				"gpuModel":         "NVIDIA-GeForce-RTX-5090",
				"ephemeralStorage": "2Ti",
				"rdma": map[string]any{
					"mode":      "HostNetwork",
					"resources": map[string]any{"rdma/hca": "1"},
				},
				"tolerations": []any{
					map[string]any{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"},
				},
			},
		}},
	}
	for _, f := range flavors {
		if err := k8sClient.Create(ctx(t), f); err != nil {
			t.Fatalf("create InstanceType %s: %v", f.GetName(), err)
		}
	}

	opts := render.Options{
		GPULabel:          "nvidia.com/gpu.product",
		GPUTolerationKeys: []string{"nvidia.com/gpu"},
		SharedMemoryRatio: 0.5,
	}

	// Read back from apiserver so JSON/unstructured types match production.
	for _, tc := range []struct {
		name       string
		flavorName string
		rdmaSpec   *bool
		wantGPUs   int64
		wantHost   bool
	}{
		{"cpu-flavor", "contract-cpu-16c61g", nil, 0, false},
		{"gpu-flavor-rdma-off", "contract-gpu-5090-8x", new(false), 8, false},
		{"gpu-flavor-rdma-inherited", "contract-gpu-5090-8x", nil, 8, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := &unstructured.Unstructured{}
			got.SetGroupVersionKind(workspace.InstanceTypeGVK)
			if err := k8sClient.Get(ctx(t), client.ObjectKey{Name: tc.flavorName}, got); err != nil {
				t.Fatalf("get InstanceType %s: %v", tc.flavorName, err)
			}
			shape, err := workspace.ParseInstanceType(got)
			if err != nil {
				t.Fatalf("ParseInstanceType(%s): %v", tc.flavorName, err)
			}
			tk := renderedTask("it-"+tc.name, 2, 1, func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.InstanceTypeRef = tc.flavorName
				tk.Spec.RDMA = tc.rdmaSpec
			})
			eff := render.ApplyFlavorShape(tk, shape)
			round := render.Round{RunID: 1, Round: 1, Flavor: &shape}
			js := render.JobSet(eff, round, opts)
			if err := k8sClient.Create(ctx(t), js); err != nil {
				t.Fatalf("JobSet rejected: %v", err)
			}
			podSpec := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
			gotGPUs := podSpec.Containers[0].Resources.Requests[render.GPUKey]
			if gotGPUs.Value() != tc.wantGPUs {
				t.Fatalf("gpu request = %d, want %d", gotGPUs.Value(), tc.wantGPUs)
			}
			if podSpec.HostNetwork != tc.wantHost {
				t.Fatalf("hostNetwork = %v, want %v", podSpec.HostNetwork, tc.wantHost)
			}
		})
	}
}

// TestWorkspaceDefaultFlavorContract verifies that workspace.Resolver reads a real
// workspace.scclabs.dev/v1alpha1 Workspace object from kube-apiserver, resolves its
// spec.compute.defaultInstanceType and managed-queue flag, and renders a JobSet
// passing the real CRD schema without conflicting Kueue priority labels.
func TestWorkspaceDefaultFlavorContract(t *testing.T) {
	ws := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "Workspace",
		"metadata":   map[string]any{"name": testNamespace},
		"spec": map[string]any{
			"compute": map[string]any{
				"instanceTypePolicy":  "Strict",
				"defaultInstanceType": "contract-cpu-16c61g",
			},
		},
	}}
	if err := k8sClient.Create(ctx(t), ws); err != nil {
		t.Fatalf("create Workspace: %v", err)
	}

	resolver := &workspace.Resolver{Client: k8sClient}
	defaults, err := resolver.ResolveNamespaceDefaults(ctx(t), testNamespace, nil)
	if err != nil {
		t.Fatalf("ResolveNamespaceDefaults: %v", err)
	}
	if defaults.DefaultFlavorRef != "contract-cpu-16c61g" || !defaults.QueuePriorityManaged {
		t.Fatalf("defaults = %+v, want contract-cpu-16c61g + QueuePriorityManaged", defaults)
	}

	shape, err := resolver.Resolve(ctx(t), defaults.DefaultFlavorRef)
	if err != nil {
		t.Fatalf("Resolve(%s): %v", defaults.DefaultFlavorRef, err)
	}
	tk := renderedTask("ws-default-cpu", 1, 0, func(tk *trainingv1alpha1.TrainTask) {
		tk.Labels = map[string]string{render.QueueNameLabel: "reserved"}
	})
	eff := render.ApplyFlavorShape(tk, shape)
	eff.Spec.InstanceTypeRef = defaults.DefaultFlavorRef
	opts := render.Options{
		GPULabel:                 "nvidia.com/gpu.product",
		GPUTolerationKeys:        []string{"nvidia.com/gpu"},
		SharedMemoryRatio:        0.5,
		GuaranteedPriorityClass:  "ws-ondemand",
		SkipDefaultPriorityClass: defaults.QueuePriorityManaged,
	}
	round := render.Round{RunID: 1, Round: 1, Flavor: &shape}
	js := render.JobSet(eff, round, opts)
	if err := k8sClient.Create(ctx(t), js); err != nil {
		t.Fatalf("JobSet rejected: %v", err)
	}
	if _, exists := js.Labels[render.KueueWorkloadPriorityClassLabel]; exists {
		t.Fatalf("managed Workspace JobSet should not set default priority-class label: %v", js.Labels)
	}
}

// TestTrainTaskCELValidation checks that CRD CEL rules enforce runID
// monotonicity, frozen worker fields, reserved env names, DevBox-aligned
// volumes one-of rules, and envFrom mutual exclusion natively in kube-apiserver
// without any validating webhook.
func TestTrainTaskCELValidation(t *testing.T) {
	// 1. Create-time CEL rejections.
	createRejects := []struct {
		name   string
		mutate func(spec map[string]any)
	}{
		{"reserved TASK_ID env", func(s map[string]any) {
			s["env"] = []any{map[string]any{"name": "TASK_ID", "value": "override"}}
		}},
		{"reserved PET_ prefix env", func(s map[string]any) {
			s["env"] = []any{map[string]any{"name": "PET_NODE_RANK", "value": "0"}}
		}},
		{"reserved JOBSET_DNS_SUBDOMAIN env", func(s map[string]any) {
			s["env"] = []any{map[string]any{"name": "JOBSET_DNS_SUBDOMAIN", "value": "override"}}
		}},
		{"envFrom neither ref", func(s map[string]any) {
			s["envFrom"] = []any{map[string]any{"prefix": "APP_"}}
		}},
		{"envFrom both refs", func(s map[string]any) {
			s["envFrom"] = []any{map[string]any{
				"configMapRef": map[string]any{"name": "cm"},
				"secretRef":    map[string]any{"name": "sec"},
			}}
		}},
		{"volume missing source", func(s map[string]any) {
			s["volumes"] = []any{map[string]any{
				"name":      "empty",
				"mountPath": "/data",
			}}
		}},
		{"volume multiple sources", func(s map[string]any) {
			s["volumes"] = []any{map[string]any{
				"name":                  "dual",
				"mountPath":             "/data",
				"persistentVolumeClaim": map[string]any{"claimName": "pvc"},
				"emptyDir":              map[string]any{},
			}}
		}},
		{"volume subPath traversal", func(s map[string]any) {
			s["volumes"] = []any{map[string]any{
				"name":                  "data",
				"mountPath":             "/data",
				"subPath":               "../../etc",
				"persistentVolumeClaim": map[string]any{"claimName": "pvc"},
			}}
		}},
		{"volume /dev/shm overlap", func(s map[string]any) {
			s["volumes"] = []any{map[string]any{
				"name":                  "shm",
				"mountPath":             "/dev/shm/cache",
				"persistentVolumeClaim": map[string]any{"claimName": "pvc"},
			}}
		}},
		{"workingDir traversal", func(s map[string]any) {
			s["workingDir"] = "/workspace/../etc"
		}},
		{"instanceTypeRef slash", func(s map[string]any) {
			s["instanceTypeRef"] = "ns/flavor"
		}},
		{"debug retainOnFailureSeconds too low", func(s map[string]any) {
			s["debug"] = map[string]any{"retainOnFailureSeconds": int64(30)}
		}},
		{"role reserved env", func(s map[string]any) {
			s["roles"] = []any{map[string]any{
				"name":     "head",
				"replicas": int64(1),
				"command":  []any{"echo hi"},
				"env":      []any{map[string]any{"name": "TASK_ID", "value": "bad"}},
			}}
		}},
		{"reserved ROLE_LEADER_ADDR env", func(s map[string]any) {
			s["env"] = []any{map[string]any{"name": "ROLE_LEADER_ADDR", "value": "spoof"}}
		}},
		{"command and script mutually exclusive", func(s map[string]any) {
			s["script"] = "echo also"
		}},
		{"roles with spec.workers forbidden", func(s map[string]any) {
			s["workers"] = int64(2)
			s["roles"] = []any{map[string]any{"name": "head", "replicas": int64(1), "command": []any{"echo hi"}}}
		}},
		{"roles with spec.ports forbidden", func(s map[string]any) {
			s["ports"] = []any{map[string]any{"name": "ui", "containerPort": int64(8080), "expose": true}}
			s["roles"] = []any{map[string]any{"name": "head", "replicas": int64(1), "command": []any{"echo hi"}}}
		}},
		{"reserved role name pet-worker", func(s map[string]any) {
			s["roles"] = []any{map[string]any{"name": "pet-worker", "replicas": int64(1), "command": []any{"echo hi"}}}
		}},
		{"reserved role name role", func(s map[string]any) {
			s["roles"] = []any{map[string]any{"name": "role", "replicas": int64(1), "command": []any{"echo hi"}}}
		}},
		{"completionRequired with Leader policy", func(s map[string]any) {
			s["completionPolicy"] = "Leader"
			s["roles"] = []any{map[string]any{"name": "actor", "replicas": int64(1), "completionRequired": true, "command": []any{"echo hi"}}}
		}},
		{"sidecar roles unknown role", func(s map[string]any) {
			s["roles"] = []any{map[string]any{"name": "actor", "replicas": int64(1), "command": []any{"echo hi"}}}
			s["sidecars"] = []any{map[string]any{"name": "tb", "image": "busybox:1.36", "command": []any{"sleep 1"}, "roles": []any{"ghost"}}}
		}},
		{"sidecar leaderOnly and roles mutually exclusive", func(s map[string]any) {
			s["roles"] = []any{map[string]any{"name": "actor", "replicas": int64(1), "command": []any{"echo hi"}}}
			s["sidecars"] = []any{map[string]any{"name": "tb", "image": "busybox:1.36", "command": []any{"sleep 1"}, "leaderOnly": true, "roles": []any{"actor"}}}
		}},
		{"exposeTarget without expose=true", func(s map[string]any) {
			s["ports"] = []any{map[string]any{"name": "rpc", "containerPort": int64(9000), "exposeTarget": "All"}}
		}},
		{"queueTimeoutSeconds between 1 and 59", func(s map[string]any) {
			s["faultTolerance"] = map[string]any{"queueTimeoutSeconds": int64(30)}
		}},
		{"maxRuntimeSeconds between 1 and 59", func(s map[string]any) {
			s["faultTolerance"] = map[string]any{"maxRuntimeSeconds": int64(30)}
		}},
		{"negative resources.cpu rejected by CRD CEL", func(s map[string]any) {
			s["resources"] = map[string]any{"cpu": "-1"}
		}},
		{"sidecar cpu over 8 rejected by CRD CEL", func(s map[string]any) {
			s["sidecars"] = []any{map[string]any{"name": "tb", "image": "busybox:1.36", "command": []any{"sleep 1"}, "cpu": "9"}}
		}},
	}
	for i, tc := range createRejects {
		t.Run(tc.name, func(t *testing.T) {
			spec := minimalSpec()
			tc.mutate(spec)
			err := k8sClient.Create(ctx(t), newTrainTask(fmt.Sprintf("cel-create-%d", i), spec))
			if err == nil || !apierrors.IsInvalid(err) {
				t.Fatalf("got err = %v, want Invalid", err)
			}
		})
	}

	// 2. Update-time CEL transition rules.
	tk := renderedTask("cel-update", 2, 1, func(tk *trainingv1alpha1.TrainTask) {
		tk.Spec.RunID = 2
	})
	if err := k8sClient.Create(ctx(t), tk); err != nil {
		t.Fatalf("create baseline TrainTask: %v", err)
	}

	// Decreasing runID must be rejected.
	dec := tk.DeepCopy()
	dec.Spec.RunID = 1
	if err := k8sClient.Update(ctx(t), dec); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("decreasing runID: got %v, want Invalid", err)
	}

	// Changing frozen fields at the same runID must be rejected.
	for _, tc := range []struct {
		name   string
		mutate func(*trainingv1alpha1.TrainTask)
	}{
		{"image", func(x *trainingv1alpha1.TrainTask) { x.Spec.Image = "example/other:v2" }},
		{"command", func(x *trainingv1alpha1.TrainTask) { x.Spec.Command = []string{"echo changed"} }},
		{"script", func(x *trainingv1alpha1.TrainTask) { x.Spec.Command = nil; x.Spec.Script = "echo changed" }},
		{"workers", func(x *trainingv1alpha1.TrainTask) { x.Spec.Workers = new(int32(4)) }},
		{"resources.cpu", func(x *trainingv1alpha1.TrainTask) { x.Spec.Resources.CPU = mustQty("32") }},
		{"instanceTypeRef", func(x *trainingv1alpha1.TrainTask) { x.Spec.InstanceTypeRef = "gpu-5090-8x" }},
		{"workingDir", func(x *trainingv1alpha1.TrainTask) { x.Spec.WorkingDir = "/other" }},
		{"masterPort", func(x *trainingv1alpha1.TrainTask) { x.Spec.MasterPort = new(int32(29501)) }},
		{"rdma", func(x *trainingv1alpha1.TrainTask) { x.Spec.RDMA = new(false) }},
		{"modelMounts", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: "qwen"}}
		}},
		{"volumes", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
				Name: "mnt", MountPath: "/mnt",
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc"},
			}}
		}},
		{"imagePullSecrets", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "sec"}}
		}},
		{"nodeSelector", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.NodeSelector = map[string]string{"zone": "a"}
		}},
		{"tolerations", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.Tolerations = []corev1.Toleration{{Key: "k", Operator: corev1.TolerationOpExists}}
		}},
		{"env", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.Env = []corev1.EnvVar{{Name: "LR", Value: "1e-3"}}
		}},
		{"envFrom", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{Name: "cm"}}}
		}},
		{"terminationGracePeriodSeconds", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.TerminationGracePeriodSeconds = new(int64(120))
		}},
		{"debug.retainOnFailureSeconds", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
		}},
	} {
		t.Run("freeze-"+tc.name, func(t *testing.T) {
			cur := &trainingv1alpha1.TrainTask{}
			if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(tk), cur); err != nil {
				t.Fatalf("get: %v", err)
			}
			tc.mutate(cur)
			if err := k8sClient.Update(ctx(t), cur); err == nil || !apierrors.IsInvalid(err) {
				t.Fatalf("mutating frozen %s without runID increment: got %v, want Invalid", tc.name, err)
			}
		})
	}

	// Updating lifecycle/mutable fields (and equivalent quantity formats like 16000m == 16)
	// at the same runID must be allowed (debug.releaseToken / debug.release stay mutable).
	cur := &trainingv1alpha1.TrainTask{}
	if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(tk), cur); err != nil {
		t.Fatalf("get: %v", err)
	}
	cur.Spec.Suspend = true
	cur.Spec.Description = "paused for inspection"
	cur.Spec.Resources.CPU = mustQty("16000m")
	cur.Spec.Resources.Memory = mustQty("65536Mi")
	cur.Spec.FaultTolerance.MaxRestarts = new(int32(5))
	cur.Spec.ResumeToken = "resume-1"
	cur.Spec.ExcludedNodes = []string{"gn-bad-01"}
	cur.Spec.Debug = &trainingv1alpha1.DebugSpec{ReleaseToken: "rel-1"}
	if err := k8sClient.Update(ctx(t), cur); err != nil {
		t.Fatalf("mutable / semantically equivalent quantity update rejected: %v", err)
	}

	// Incrementing runID must unlock frozen fields.
	cur.Spec.RunID = 3
	cur.Spec.Image = "example/nccl:v2"
	cur.Spec.Workers = new(int32(4))
	if err := k8sClient.Update(ctx(t), cur); err != nil {
		t.Fatalf("rerun with incremented runID rejected: %v", err)
	}
}

// TestMultiRoleAndNewFeaturesContract verifies multi-role JobSet objects,
// debug/volumes/sidecars/ports pass real kube-apiserver and JobSet CRD validation.
func TestMultiRoleAndNewFeaturesContract(t *testing.T) {
	multi := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			CompletionPolicy: trainingv1alpha1.CompletionPolicyLeader,
			CapacityType:     trainingv1alpha1.CapacitySpot,
			Image:            "rayproject/ray:2.40.0",
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      "head",
					Replicas:  1,
					Script:    "ray start --head",
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(0)), CPU: mustQty("2"), Memory: mustQty("4Gi")},
					Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: "dash", ContainerPort: 8265, AppProtocol: "http", Expose: true}},
				},
				{
					Name:      "worker",
					Replicas:  2,
					Command:   []string{"ray start --address=${PET_MASTER_ADDR}:6379"},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(1)), CPU: mustQty("4"), Memory: mustQty("8Gi")},
					Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: "grpc", ContainerPort: 9000, AppProtocol: "grpc", Expose: true, ExposeTarget: trainingv1alpha1.PortExposeTargetAll}},
				},
			},
			Sidecars: []trainingv1alpha1.SidecarSpec{{
				Name:    "tb",
				Image:   "busybox:1.36",
				Command: []string{"sleep 3600"},
				Ports:   []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
				Roles:   []string{"head"},
			}},
			Debug: &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300},
			Volumes: []trainingv1alpha1.TrainTaskVolume{{
				Name:                  "corpus",
				MountPath:             "/datasets/corpus",
				ReadOnly:              true,
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "corpus-pvc"},
			}},
		},
	}
	multi.Name = "contract-multi-ray"
	multi.Namespace = testNamespace
	if err := k8sClient.Create(ctx(t), multi); err != nil {
		t.Fatalf("create multi-role TrainTask failed: %v", err)
	}

	round := render.Round{RunID: 1, Round: 1}
	js := render.JobSet(multi, round, render.Options{})
	if err := k8sClient.Create(ctx(t), js); err != nil {
		t.Fatalf("multi-role JobSet rejected by JobSet CRD: %v", err)
	}
	svcs, _ := render.TaskServices(multi, round)
	for _, svc := range svcs {
		if err := k8sClient.Create(ctx(t), svc); err != nil {
			t.Fatalf("endpoint Service rejected: %v", err)
		}
	}
}

// TestNodeReportContract verifies that unstructured NodeReport objects created by
// training pass the synced NodeReport CRD schema.
func TestNodeReportContract(t *testing.T) {
	report := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "nodehealth.scclabs.dev/v1alpha1",
		"kind":       "NodeReport",
		"metadata": map[string]any{
			"name": "contract-suspected-report",
			"labels": map[string]any{
				render.ManagedByLabel: render.ManagedByValue,
				render.TaskLabel:      "sample-task",
			},
		},
		"spec": map[string]any{
			"nodeName": "gn-contract-1",
			"severity": "Suspected",
			"source":   "training",
			"taskRef":  testNamespace + "/sample-task",
			"reason":   "SuspectedGreyFault",
			"evidence": "NCCL watchdog timeout on rank 0",
		},
	}}
	if err := k8sClient.Create(ctx(t), report); err != nil {
		t.Fatalf("unstructured NodeReport rejected by synced NodeReport CRD: %v", err)
	}
}
