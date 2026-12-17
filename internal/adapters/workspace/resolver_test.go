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

package workspace

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/scclabs/training/internal/core"
)

const (
	testFlavorName   = "gpu-5090-8x"
	testFlavorMemory = "990Gi"
	testFlavorPool   = "bare-metal"
	testGPUModel     = "NVIDIA-GeForce-RTX-5090"
	testPoolKey      = "scclabs.dev/pool"
	testEphemeral2Ti = "2Ti"
	testMem61Gi      = "61Gi"
	testMem64Gi      = "64Gi"
	testCPUKey       = "cpu"
	testMemKey       = "memory"
	testGPUKey       = "gpu"
	testRDMAKey      = "rdma"
	testModeKey      = "mode"
	testComputeKey   = "compute"
	testDefaultITKey = "defaultInstanceType"
	testCPU2C4G      = "cpu-2c4g"
	testGPU50901x    = "gpu-5090-1x"
)

func flavorObject(spec map[string]any) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "InstanceType",
		"metadata":   map[string]any{"name": testFlavorName},
		"spec":       spec,
	}}
	obj.SetGroupVersionKind(InstanceTypeGVK)
	return obj
}

func TestParseInstanceType(t *testing.T) {
	shape, err := ParseInstanceType(flavorObject(map[string]any{
		testCPUKey:         "125",
		testMemKey:         testFlavorMemory,
		testGPUKey:         int64(8),
		"gpuModel":         testGPUModel,
		"ephemeralStorage": testEphemeral2Ti,
		testRDMAKey: map[string]any{
			testModeKey: core.RDMAModeHostNetwork,
			"resources": map[string]any{
				"rdma/hca": "1",
			},
		},
		"nodeSelector": map[string]any{testPoolKey: testFlavorPool},
		"tolerations": []any{
			map[string]any{
				"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule",
			},
			map[string]any{
				"key": "pool", "operator": "Equal", "value": testGPUKey, "effect": "NoSchedule",
			},
		},
	}))
	if err != nil {
		t.Fatalf("ParseInstanceType: %v", err)
	}
	if shape.CPU != "125" || shape.GPUs != 8 || shape.GPUModel != testGPUModel || shape.EphemeralStorage != testEphemeral2Ti {
		t.Fatalf("shape = %+v", shape)
	}
	if shape.Memory != testFlavorMemory || shape.NodeSelector[testPoolKey] != testFlavorPool {
		t.Fatalf("memory = %q selector = %v", shape.Memory, shape.NodeSelector)
	}
	if shape.RDMA == nil || shape.RDMA.Mode != core.RDMAModeHostNetwork {
		t.Fatalf("rdma = %+v", shape.RDMA)
	}
	if q := shape.RDMA.Resources["rdma/hca"]; q.Value() != 1 {
		t.Fatalf("rdma resources = %+v", shape.RDMA.Resources)
	}
	if len(shape.Tolerations) != 2 || shape.Tolerations[0].Key != "nvidia.com/gpu" || shape.Tolerations[1].Value != testGPUKey {
		t.Fatalf("tolerations = %+v", shape.Tolerations)
	}
}

func TestParseInstanceTypeCPUOnly(t *testing.T) {
	shape, err := ParseInstanceType(flavorObject(map[string]any{
		testCPUKey: "16",
		testMemKey: testMem61Gi,
	}))
	if err != nil {
		t.Fatalf("ParseInstanceType CPU-only: %v", err)
	}
	if shape.CPU != "16" || shape.Memory != testMem61Gi || shape.GPUs != 0 || shape.GPUModel != "" || shape.RDMA != nil {
		t.Fatalf("shape = %+v", shape)
	}
}

func TestParseInstanceTypeRejectsInvalidFields(t *testing.T) {
	cases := []struct {
		name string
		obj  *unstructured.Unstructured
	}{
		{"nil", nil},
		{"missing cpu", flavorObject(map[string]any{testMemKey: testMem64Gi})},
		{"invalid cpu", flavorObject(map[string]any{testCPUKey: "many", testMemKey: testMem64Gi})},
		{"invalid memory", flavorObject(map[string]any{testCPUKey: "8", testMemKey: "lots"})},
		{"negative gpu", flavorObject(map[string]any{testCPUKey: "8", testMemKey: testMem64Gi, testGPUKey: int64(-1)})},
		{"legacy bool rdma", flavorObject(map[string]any{testCPUKey: "8", testMemKey: testMem64Gi, testRDMAKey: true})},
		{"invalid rdma mode", flavorObject(map[string]any{
			testCPUKey: "8", testMemKey: testMem64Gi,
			testRDMAKey: map[string]any{testModeKey: "Warp", "resources": map[string]any{"rdma/hca": "1"}},
		})},
		{"empty rdma resources", flavorObject(map[string]any{
			testCPUKey: "8", testMemKey: testMem64Gi,
			testRDMAKey: map[string]any{testModeKey: core.RDMAModeHostNetwork},
		})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseInstanceType(tc.obj); err == nil {
				t.Fatalf("case %q accepted invalid InstanceType", tc.name)
			}
		})
	}
}

func TestResolverLookup(t *testing.T) {
	s := runtime.NewScheme()
	s.AddKnownTypeWithName(InstanceTypeGVK, &unstructured.Unstructured{})
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(flavorObject(map[string]any{
		testCPUKey: "8", testMemKey: testMem64Gi, testGPUKey: int64(2),
	})).Build()
	r := &Resolver{Client: c}

	f, err := r.Resolve(context.Background(), testFlavorName)
	if err != nil || f.GPUs != 2 || f.CPU != "8" {
		t.Fatalf("Resolve = (%+v, %v)", f, err)
	}
	if _, err := r.Resolve(context.Background(), "missing"); err == nil {
		t.Fatal("expected error for missing flavor")
	}
}

func workspaceObject(name string, spec, status map[string]any) *unstructured.Unstructured {
	m := map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "Workspace",
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	}
	if status != nil {
		m["status"] = status
	}
	obj := &unstructured.Unstructured{Object: m}
	obj.SetGroupVersionKind(WorkspaceGVK)
	return obj
}

func TestResolveNamespaceDefaults(t *testing.T) {
	s := runtime.NewScheme()
	s.AddKnownTypeWithName(WorkspaceGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(WorkspaceListGVK, &unstructured.UnstructuredList{})

	wsStrict := workspaceObject("ws-strict", map[string]any{
		testComputeKey: map[string]any{
			"instanceTypePolicy": "Strict",
			testDefaultITKey:     testCPU2C4G,
		},
	}, nil)
	wsCustom := workspaceObject("ws-custom", map[string]any{
		"namespace": "team-custom",
		testComputeKey: map[string]any{
			testDefaultITKey: testGPU50901x,
		},
	}, map[string]any{"namespace": "team-custom"})
	wsNoCompute := workspaceObject("ws-plain", map[string]any{}, nil)

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(wsStrict, wsCustom, wsNoCompute).Build()
	r := &Resolver{Client: c}

	// Same-name workspace with defaultInstanceType + compute queues.
	got, err := r.ResolveNamespaceDefaults(context.Background(), "ws-strict", nil)
	if err != nil {
		t.Fatalf("ResolveNamespaceDefaults(ws-strict): %v", err)
	}
	if got.DefaultFlavorRef != testCPU2C4G || !got.QueuePriorityManaged {
		t.Fatalf("ws-strict defaults = %+v, want %s + QueuePriorityManaged", got, testCPU2C4G)
	}

	// Explicit workspace.scclabs.dev/instance-type label takes precedence over Workspace default.
	gotOverride, err := r.ResolveNamespaceDefaults(context.Background(), "ws-strict", map[string]string{
		InstanceTypeLabel: testFlavorName,
	})
	if err != nil {
		t.Fatalf("ResolveNamespaceDefaults(override): %v", err)
	}
	if gotOverride.DefaultFlavorRef != testFlavorName || !gotOverride.QueuePriorityManaged {
		t.Fatalf("override defaults = %+v", gotOverride)
	}

	// Custom namespace matched via WorkspaceList fallback.
	gotCustom, err := r.ResolveNamespaceDefaults(context.Background(), "team-custom", nil)
	if err != nil {
		t.Fatalf("ResolveNamespaceDefaults(team-custom): %v", err)
	}
	if gotCustom.DefaultFlavorRef != testGPU50901x || !gotCustom.QueuePriorityManaged {
		t.Fatalf("team-custom defaults = %+v", gotCustom)
	}

	// Workspace with nil spec.compute does not claim queue priority management.
	gotPlain, err := r.ResolveNamespaceDefaults(context.Background(), "ws-plain", nil)
	if err != nil {
		t.Fatalf("ResolveNamespaceDefaults(ws-plain): %v", err)
	}
	if gotPlain.DefaultFlavorRef != "" || gotPlain.QueuePriorityManaged {
		t.Fatalf("ws-plain defaults = %+v, want empty", gotPlain)
	}

	// Non-workspace namespace returns zero defaults.
	gotNone, err := r.ResolveNamespaceDefaults(context.Background(), "training-demo", nil)
	if err != nil {
		t.Fatalf("ResolveNamespaceDefaults(training-demo): %v", err)
	}
	if gotNone != (core.NamespaceDefaults{}) {
		t.Fatalf("training-demo defaults = %+v, want zero", gotNone)
	}

	// RBAC Forbidden degrades gracefully without failing reconciliation.
	cForbidden := fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Group: workspaceGroup, Resource: "workspaces"}, "ws-strict", nil)
		},
	}).Build()
	rForbidden := &Resolver{Client: cForbidden}
	gotForbidden, err := rForbidden.ResolveNamespaceDefaults(context.Background(), "ws-strict", nil)
	if err != nil || gotForbidden != (core.NamespaceDefaults{}) {
		t.Fatalf("forbidden fallback = (%+v, %v), want zero defaults and nil error", gotForbidden, err)
	}
}

func TestWorkspaceDefaultsPredicate(t *testing.T) {
	p := workspaceDefaultsPredicate()
	oldWS := workspaceObject("ws-a", map[string]any{
		testComputeKey: map[string]any{testDefaultITKey: testCPU2C4G},
	}, map[string]any{"allocatedGPUs": map[string]any{"5090": int64(1)}})
	statusChurnWS := workspaceObject("ws-a", map[string]any{
		testComputeKey: map[string]any{testDefaultITKey: testCPU2C4G},
	}, map[string]any{"allocatedGPUs": map[string]any{"5090": int64(2)}})
	changedDefaultWS := workspaceObject("ws-a", map[string]any{
		testComputeKey: map[string]any{testDefaultITKey: testGPU50901x},
	}, nil)

	if p.Update(event.UpdateEvent{ObjectOld: oldWS, ObjectNew: statusChurnWS}) {
		t.Fatal("status-only allocatedGPUs update should not trigger reconcile")
	}
	if !p.Update(event.UpdateEvent{ObjectOld: oldWS, ObjectNew: changedDefaultWS}) {
		t.Fatal("defaultInstanceType change must trigger reconcile")
	}
}
