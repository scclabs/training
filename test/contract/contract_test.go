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
// the Kubeflow Trainer objects it renders pass the real Trainer CRD schema.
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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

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
	trainerCRDs, err := trainerCRDPaths()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	crdPaths := append(
		[]string{
			filepath.Join("..", "..", "config", "crd", "bases"),
			filepath.Join("testdata"),
		},
		trainerCRDs...,
	)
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
	utilruntime.Must(trainerv1alpha1.AddToScheme(s))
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

// trainerCRDPaths locates the TrainJob and TrainingRuntime CRDs inside the
// Kubeflow Trainer module pinned by go.mod, so the schema under test always
// matches the Go types the operator compiles against.
func trainerCRDPaths() ([]string, error) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/kubeflow/trainer/v2").Output()
	if err != nil {
		return nil, fmt.Errorf("locating the Trainer module: %w", err)
	}
	dir := filepath.Join(strings.TrimSpace(string(out)), "manifests", "base", "crds")
	return []string{
		filepath.Join(dir, "trainer.kubeflow.org_trainjobs.yaml"),
		filepath.Join(dir, "trainer.kubeflow.org_trainingruntimes.yaml"),
	}, nil
}

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return c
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
			Workers: workers,
			Resources: trainingv1alpha1.WorkerResources{
				GPUsPerWorker: gpus,
				CPU:           "16",
				Memory:        "64Gi",
			},
			GPUType: "NVIDIA-A100-SXM4-80GB",
		},
	}
	if mutate != nil {
		mutate(tk)
	}
	return tk
}

// TestRenderedObjectsPassTrainerSchema creates what the controller renders for
// a range of task shapes against the real Trainer CRDs. The fake client would
// accept any structure here.
func TestRenderedObjectsPassTrainerSchema(t *testing.T) {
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
		{"storage-env-selectors", renderedTask("storage", 1, 1, func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.SharedStorage = []trainingv1alpha1.StorageMount{{ClaimName: "data", MountPath: "/data"}}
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
			rt := render.TrainingRuntime(tc.task, tc.round, opts)
			if err := k8sClient.Create(ctx(t), rt); err != nil {
				t.Fatalf("TrainingRuntime rejected by the Trainer CRD: %v", err)
			}
			tj := render.TrainJob(tc.task, tc.round, opts)
			if err := k8sClient.Create(ctx(t), tj); err != nil {
				t.Fatalf("TrainJob rejected by the Trainer CRD: %v", err)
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
		{"workers", s.Workers, int32(1)},
		{"runID", s.RunID, int32(1)},
		{"suspend", s.Suspend, false},
		{"resources.gpusPerWorker", s.Resources.GPUsPerWorker, int32(1)},
		{"resources.cpu", s.Resources.CPU, "8"},
		{"resources.memory", s.Resources.Memory, "32Gi"},
		{"faultTolerance.autoRestart", s.FaultTolerance.AutoRestart, true},
		{"faultTolerance.maxRestarts", s.FaultTolerance.MaxRestarts, int32(10)},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("spec.%s defaulted to %v, want %v", c.field, c.got, c.want)
		}
	}

	// Typed Go client creating a TrainTask with explicit zero FaultTolerance values
	// must preserve false/0 without apiserver re-defaulting them back to true/10.
	explicit := &trainingv1alpha1.TrainTask{
		Name:      "explicit-no-restart",
		Namespace: testNamespace,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "example/train:latest",
			Command: []string{"echo hello"},
			Workers: 1,
			Resources: trainingv1alpha1.WorkerResources{
				GPUsPerWorker: 0,
			},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				AutoRestart: false,
				MaxRestarts: 0,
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
	if gotExplicit.Spec.FaultTolerance.AutoRestart || gotExplicit.Spec.FaultTolerance.MaxRestarts != 0 {
		t.Fatalf("explicit zero FaultTolerance overwritten by apiserver defaults: autoRestart=%v maxRestarts=%d",
			gotExplicit.Spec.FaultTolerance.AutoRestart, gotExplicit.Spec.FaultTolerance.MaxRestarts)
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
// render.ParseInstanceType, and verifies that the rendered TrainingRuntime and
// TrainJob pass the real Trainer CRD schema.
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
			rt := render.TrainingRuntime(eff, round, opts)
			if err := k8sClient.Create(ctx(t), rt); err != nil {
				t.Fatalf("TrainingRuntime rejected: %v", err)
			}
			tj := render.TrainJob(eff, round, opts)
			if err := k8sClient.Create(ctx(t), tj); err != nil {
				t.Fatalf("TrainJob rejected: %v", err)
			}
			podSpec := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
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
// spec.compute.defaultInstanceType and managed-queue flag, and renders Trainer objects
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
	tk := renderedTask("ws-default-plain", 1, 0, func(tk *trainingv1alpha1.TrainTask) {
		tk.Spec.Framework = trainingv1alpha1.FrameworkPlain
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
	rt := render.TrainingRuntime(eff, round, opts)
	if err := k8sClient.Create(ctx(t), rt); err != nil {
		t.Fatalf("TrainingRuntime rejected: %v", err)
	}
	tj := render.TrainJob(eff, round, opts)
	if err := k8sClient.Create(ctx(t), tj); err != nil {
		t.Fatalf("TrainJob rejected: %v", err)
	}
	if _, exists := tj.Labels[render.KueueWorkloadPriorityClassLabel]; exists {
		t.Fatalf("managed Workspace TrainJob should not set default priority-class label: %v", tj.Labels)
	}
}

// TestTrainTaskCELValidation checks that CRD CEL rules enforce runID
// monotonicity, frozen worker fields, reserved env names, and envFrom mutual
// exclusion natively in kube-apiserver without any validating webhook.
func TestTrainTaskCELValidation(t *testing.T) {
	// 1. Create-time CEL rejections (reserved env & invalid envFrom).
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
		{"envFrom neither ref", func(s map[string]any) {
			s["envFrom"] = []any{map[string]any{"prefix": "APP_"}}
		}},
		{"envFrom both refs", func(s map[string]any) {
			s["envFrom"] = []any{map[string]any{
				"configMapRef": map[string]any{"name": "cm"},
				"secretRef":    map[string]any{"name": "sec"},
			}}
		}},
		{"sharedStorage subPath traversal", func(s map[string]any) {
			s["sharedStorage"] = []any{map[string]any{
				"claimName": "pvc",
				"mountPath": "/data",
				"subPath":   "../../etc",
			}}
		}},
		{"sharedStorage /dev/shm overlap", func(s map[string]any) {
			s["sharedStorage"] = []any{map[string]any{
				"claimName": "pvc",
				"mountPath": "/dev/shm/cache",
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
		{"datasetMount URI with credentials", func(s map[string]any) {
			s["datasetMounts"] = []any{map[string]any{
				"name": "ds",
				"uri":  "s3://ak:sk@bucket/prefix",
			}}
		}},
		{"role reserved env", func(s map[string]any) {
			s["roles"] = []any{map[string]any{
				"name":     "head",
				"replicas": int64(1),
				"command":  []any{"echo hi"},
				"env":      []any{map[string]any{"name": "TASK_ID", "value": "bad"}},
			}}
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
		{"workers", func(x *trainingv1alpha1.TrainTask) { x.Spec.Workers = 4 }},
		{"instanceTypeRef", func(x *trainingv1alpha1.TrainTask) { x.Spec.InstanceTypeRef = "gpu-5090-8x" }},
		{"workingDir", func(x *trainingv1alpha1.TrainTask) { x.Spec.WorkingDir = "/other" }},
		{"masterPort", func(x *trainingv1alpha1.TrainTask) { x.Spec.MasterPort = new(int32(29501)) }},
		{"rdma", func(x *trainingv1alpha1.TrainTask) { x.Spec.RDMA = new(false) }},
		{"modelMounts", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: "qwen"}}
		}},
		{"sharedStorage", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.SharedStorage = []trainingv1alpha1.StorageMount{{ClaimName: "pvc", MountPath: "/mnt"}}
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

	// Updating lifecycle/mutable fields at the same runID must be allowed (debug.release stays mutable).
	cur := &trainingv1alpha1.TrainTask{}
	if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(tk), cur); err != nil {
		t.Fatalf("get: %v", err)
	}
	cur.Spec.Suspend = true
	cur.Spec.Description = "paused for inspection"
	cur.Spec.FaultTolerance.MaxRestarts = 5
	cur.Spec.ResumeToken = "resume-1"
	cur.Spec.ExcludedNodes = []string{"gn-bad-01"}
	cur.Spec.Debug = &trainingv1alpha1.DebugSpec{Release: true}
	if err := k8sClient.Update(ctx(t), cur); err != nil {
		t.Fatalf("mutable field update rejected: %v", err)
	}

	// Incrementing runID must unlock frozen fields.
	cur.Spec.RunID = 3
	cur.Spec.Image = "example/nccl:v2"
	cur.Spec.Workers = 4
	if err := k8sClient.Update(ctx(t), cur); err != nil {
		t.Fatalf("rerun with incremented runID rejected: %v", err)
	}
}

// TestMultiRoleAndNewFeaturesContract verifies multi-role TrainingRuntime + TrainJob
// objects, elastic/debug/preflight/datasetMounts/sidecars/ports pass real kube-apiserver
// and Trainer v2 CRD validation.
func TestMultiRoleAndNewFeaturesContract(t *testing.T) {
	multi := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			Framework:        trainingv1alpha1.FrameworkRay,
			CompletionPolicy: trainingv1alpha1.CompletionPolicyLeader,
			CapacityType:     trainingv1alpha1.CapacitySpot,
			Image:            "rayproject/ray:2.40.0",
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      "head",
					Replicas:  1,
					Command:   []string{"ray start --head"},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: 0, CPU: "2", Memory: "4Gi"},
					Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: "dash", ContainerPort: 8265, Expose: true}},
				},
				{
					Name:      "worker",
					Replicas:  2,
					Command:   []string{"ray start --address=${RAY_HEAD_ADDR}"},
					Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: 1, CPU: "4", Memory: "8Gi"},
				},
			},
			Sidecars: []trainingv1alpha1.SidecarSpec{{
				Name:       "tb",
				Image:      "busybox:1.36",
				Command:    []string{"sleep 3600"},
				Ports:      []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
				LeaderOnly: true,
			}},
			PreflightCheck: &trainingv1alpha1.PreflightCheckSpec{Enabled: true},
			Debug:          &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300},
			DatasetMounts: []trainingv1alpha1.DatasetMountSpec{{
				Name: "corpus",
				URI:  "s3://datasets/corpus/v1",
			}},
		},
	}
	multi.Name = "contract-multi-ray"
	multi.Namespace = testNamespace
	if err := k8sClient.Create(ctx(t), multi); err != nil {
		t.Fatalf("create multi-role TrainTask failed: %v", err)
	}

	round := render.Round{RunID: 1, Round: 1}
	rt := render.TrainingRuntime(multi, round, render.Options{})
	if err := k8sClient.Create(ctx(t), rt); err != nil {
		t.Fatalf("multi-role TrainingRuntime rejected by Trainer v2 CRD: %v", err)
	}
	tj := render.TrainJob(multi, round, render.Options{})
	if err := k8sClient.Create(ctx(t), tj); err != nil {
		t.Fatalf("multi-role TrainJob rejected by Trainer v2 CRD: %v", err)
	}
	svcs, _ := render.TaskServices(multi, round)
	for _, svc := range svcs {
		if err := k8sClient.Create(ctx(t), svc); err != nil {
			t.Fatalf("endpoint Service rejected: %v", err)
		}
	}

	// Roles + Elastic must be mutually exclusive by CRD CEL.
	bad := multi.DeepCopy()
	bad.Name = "contract-roles-elastic"
	bad.ResourceVersion = ""
	bad.Spec.Elastic = &trainingv1alpha1.ElasticSpec{MinWorkers: 1, MaxWorkers: 2}
	if err := k8sClient.Create(ctx(t), bad); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("roles+elastic must be rejected by CEL, got %v", err)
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
