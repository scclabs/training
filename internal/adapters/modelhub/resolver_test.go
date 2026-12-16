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

package modelhub

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func mkCache(ns, name, phase, mountClaim, fallbackPVC, subPath string) *unstructured.Unstructured {
	spec := map[string]any{}
	if fallbackPVC != "" {
		spec["sharedFilesystem"] = map[string]any{"pvcName": fallbackPVC}
	}
	status := map[string]any{}
	if phase != "" {
		status["phase"] = phase
	}
	if mountClaim != "" {
		status["mountSpec"] = map[string]any{
			"mode":      "ReadOnlyManyPVC",
			"claimName": mountClaim,
			"subPath":   subPath,
		}
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "modelhub.scclabs.dev/v1alpha1",
		"kind":       "ModelCache",
		"metadata":   map[string]any{"name": name, "namespace": ns},
		"spec":       spec,
		"status":     status,
	}}
	obj.SetGroupVersionKind(ModelCacheGVK)
	return obj
}

const testForeignNS = "other-ns"

func TestResolverB10PhaseCheckBeforeFallbackPVC(t *testing.T) {
	s := runtime.NewScheme()
	s.AddKnownTypeWithName(ModelCacheGVK, &unstructured.Unstructured{})
	// B10: A WarmingUp cache with spec.sharedFilesystem.pvcName populated MUST NOT
	// be mounted prematurely via fallback before phase == Ready.
	warming := mkCache("ml", "qwen-warming", "WarmingUp", "", "shared-pvc", "")
	readyFallback := mkCache("ml", "qwen-ready", "Ready", "", "shared-pvc", "")
	badSub := mkCache("ml", "qwen-badsub", "Ready", "pvc-1", "", "../../etc")
	foreign := mkCache(testForeignNS, "qwen-foreign", "Ready", "pvc-secret", "", "")

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(warming, readyFallback, badSub, foreign).Build()
	r := &Resolver{Client: c}

	if _, err := r.Resolve(context.Background(), "ml", trainingv1alpha1.ModelMountSpec{ModelCache: "qwen-warming"}); err == nil {
		t.Fatal("B10 violation: WarmingUp cache with fallback pvcName must not resolve as ready")
	} else if typed, ok := err.(*MountError); !ok || typed.ConditionReason() != "ModelCacheNotReady" {
		t.Fatalf("expected ModelCacheNotReady error, got %T %v", err, err)
	}

	got, err := r.Resolve(context.Background(), "ml", trainingv1alpha1.ModelMountSpec{ModelCache: "qwen-ready"})
	if err != nil || got.ClaimName != "shared-pvc" {
		t.Fatalf("ready fallback cache failed: (%+v, %v)", got, err)
	}

	if _, err := r.Resolve(context.Background(), "ml", trainingv1alpha1.ModelMountSpec{ModelCache: "qwen-badsub"}); err == nil {
		t.Fatal("unsafe subPath must be rejected")
	} else if typed, ok := err.(*MountError); !ok || typed.ConditionReason() != "InvalidModelCacheMount" {
		t.Fatalf("expected InvalidModelCacheMount, got %v", err)
	}

	if _, err := r.Resolve(context.Background(), "ml", trainingv1alpha1.ModelMountSpec{
		ModelCache: "qwen-foreign", Namespace: testForeignNS,
	}); err == nil {
		t.Fatal("non-allowlisted cross-ns mount must be rejected")
	} else if typed, ok := err.(*MountError); !ok || typed.ConditionReason() != "CrossNamespaceModelMountForbidden" {
		t.Fatalf("expected CrossNamespaceModelMountForbidden, got %v", err)
	}

	r.AllowedNamespaces = []string{testForeignNS}
	if got, err := r.Resolve(context.Background(), "ml", trainingv1alpha1.ModelMountSpec{
		ModelCache: "qwen-foreign", Namespace: testForeignNS,
	}); err != nil || got.ClaimName != "pvc-secret" {
		t.Fatalf("allowlisted cross-ns mount failed: (%+v, %v)", got, err)
	}
}
