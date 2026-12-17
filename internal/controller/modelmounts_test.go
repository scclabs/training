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
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/adapters/modelhub"
	"github.com/scclabs/training/internal/render"
)

const (
	testCacheName = "qwen2-cache"
	testCachePath = "/models/qwen2-cache"

	testClaimName     = "mcache-qwen2-rwx"
	testDatasetsClaim = "datasets"

	reasonMountPathConflict = "MountPathConflict"
)

// modelCache builds a ModelCache with the given phase and mountSpec.
func modelCache(name string, phase, claimName, subPath string) *unstructured.Unstructured {
	spec := map[string]any{"artifactRef": map[string]any{testNameKey: "qwen2"}}
	status := map[string]any{"phase": phase}
	if claimName != "" {
		status["mountSpec"] = map[string]any{
			testModeKey: "ReadOnlyManyPVC", "claimName": claimName, "subPath": subPath,
		}
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "modelhub.scclabs.dev/v1alpha1",
		"kind":       "ModelCache",
		"metadata":   map[string]any{testNameKey: name, "namespace": testNamespace},
		"spec":       spec,
		"status":     status,
	}}
	obj.SetGroupVersionKind(modelhub.ModelCacheGVK)
	return obj
}

// A warmed cache becomes a read-only shared mount and is reported in status.
func TestModelMountsBindReadyCache(t *testing.T) {
	tk := freshTask("mounted", 2, 8)
	tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testCacheName}}
	r, c := newReconciler(t, tk, modelCache(testCacheName, "Ready", testClaimName, "sha256/abc"))

	reconcileOnce(t, r, tk.Name)

	var js jobsetv1alpha2.JobSet
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &js); err != nil {
		t.Fatalf("get jobset: %v", err)
	}
	pod := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	var found *corev1.VolumeMount
	for i := range pod.Containers[0].VolumeMounts {
		if pod.Containers[0].VolumeMounts[i].MountPath == testCachePath {
			found = &pod.Containers[0].VolumeMounts[i]
		}
	}
	if found == nil {
		t.Fatalf("volume mounts = %+v, want the cache mounted", pod.Containers[0].VolumeMounts)
	}
	if !found.ReadOnly || found.SubPath != "sha256/abc" {
		t.Fatalf("mount = %+v, want read-only at the digest subpath", found)
	}

	got := getTask(t, c, tk.Name)
	if len(got.Status.ModelMounts) != 1 {
		t.Fatalf("status.modelMounts = %+v", got.Status.ModelMounts)
	}
	if m := got.Status.ModelMounts[0]; m.ClaimName != testClaimName || m.MountPath != testCachePath {
		t.Fatalf("status.modelMounts = %+v", got.Status.ModelMounts)
	}
	if len(got.Spec.ModelMounts) != 1 || len(got.Spec.Volumes) != 0 {
		t.Fatalf("stored spec = %+v / %+v, want the user's bytes untouched", got.Spec.ModelMounts, got.Spec.Volumes)
	}
	if cond := meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady); cond == nil || cond.Status != "True" {
		t.Fatalf("condition = %+v", cond)
	}
}

// A cache without a resolved claim holds the task and starts nothing.
func TestModelMountsWaitForUnresolvedCache(t *testing.T) {
	tk := freshTask("unmounted", 1, 1)
	tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testCacheName}}
	r, c := newReconciler(t, tk, modelCache(testCacheName, "WarmingUp", "", ""))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Reason != "ModelCacheNotReady" {
		t.Fatalf("condition = %+v", cond)
	}
	var js jobsetv1alpha2.JobSet
	err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &js)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("jobset exists (%v), want none while the cache warms", err)
	}

	// The cache becomes ready: the next reconcile starts the round.
	cache := &unstructured.Unstructured{}
	cache.SetGroupVersionKind(modelhub.ModelCacheGVK)
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: testCacheName,
	}, cache); err != nil {
		t.Fatalf("get cache: %v", err)
	}
	_ = unstructured.SetNestedField(cache.Object, "Ready", "status", "phase")
	_ = unstructured.SetNestedMap(cache.Object, map[string]any{
		"mode": "ReadOnlyManyPVC", "claimName": "mcwx", "subPath": "sha256/def",
	}, "status", "mountSpec")
	if err := c.Update(context.Background(), cache); err != nil {
		t.Fatalf("update cache: %v", err)
	}
	reconcileOnce(t, r, tk.Name)
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &js); err != nil {
		t.Fatalf("jobset not created after the cache warmed: %v", err)
	}
}

// A cache path that collides with an explicit mount is rejected.
func TestModelMountsRejectPathConflict(t *testing.T) {
	tk := freshTask("conflicted", 1, 1)
	tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
		{
			Name:                  "datasets",
			MountPath:             testCachePath,
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testDatasetsClaim},
		},
	}
	tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testCacheName}}
	r, c := newReconciler(t, tk, modelCache(testCacheName, "Ready", testClaimName, ""))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Reason != reasonMountPathConflict {
		t.Fatalf("condition = %+v", cond)
	}
}

// The cache mapping enqueues tasks across namespaces when cross-namespace cache mounting is used.
func TestTasksForModelCache(t *testing.T) {
	tk := freshTask("mapped", 1, 1)
	tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{ModelCache: testCacheName}}
	cross := freshTask("cross-ns", 1, 1)
	cross.Namespace = "team-a"
	cross.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{
		ModelCache: testCacheName, Namespace: "modelhub-public",
	}}
	r, _ := newReconciler(t, tk, cross)

	reqs := r.tasksForModelCache(context.Background(), modelCache(testCacheName, "Ready", "c", ""))
	if len(reqs) != 1 || reqs[0].Name != tk.Name {
		t.Fatalf("same-ns requests = %+v, want [mapped]", reqs)
	}
	pubCache := modelCache(testCacheName, "Ready", "c", "")
	pubCache.SetNamespace("modelhub-public")
	reqs = r.tasksForModelCache(context.Background(), pubCache)
	if len(reqs) != 1 || reqs[0].Namespace != "team-a" || reqs[0].Name != cross.Name {
		t.Fatalf("cross-ns requests = %+v, want [team-a/cross-ns]", reqs)
	}
	other := modelCache("other-cache", "Ready", "c", "")
	if reqs := r.tasksForModelCache(context.Background(), other); len(reqs) != 0 {
		t.Fatalf("requests = %+v, want none for an unmounted cache", reqs)
	}
}

// Mount paths overlap when one equals the other or nests under it, whatever
// the claim, matching the webhook's rule for volumes.
// A nested mount silently hides part of the outer volume, and two mounts at
// one path make the Pod invalid.
func TestModelMountsRejectOverlappingPaths(t *testing.T) {
	pvcVol := func(name, claim, path string) trainingv1alpha1.TrainTaskVolume {
		return trainingv1alpha1.TrainTaskVolume{
			Name:                  name,
			MountPath:             path,
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim},
		}
	}
	cases := []struct {
		name      string
		volumes   []trainingv1alpha1.TrainTaskVolume
		mountPath string
		claim     string
		reason    string
	}{
		{
			name:      "nested under PVC volume with another claim is allowed",
			volumes:   []trainingv1alpha1.TrainTaskVolume{pvcVol("ds", testDatasetsClaim, "/models")},
			mountPath: "/models/qwen2-cache", claim: testClaimName, reason: "",
		},
		{
			name:      "equal path with the same claim",
			volumes:   []trainingv1alpha1.TrainTaskVolume{pvcVol("same", testClaimName, testCachePath)},
			mountPath: testCachePath, claim: testClaimName, reason: reasonMountPathConflict,
		},
		{
			name:      "equal path with another claim",
			volumes:   []trainingv1alpha1.TrainTaskVolume{pvcVol("pub", "public", "/data/models")},
			mountPath: "/data/models", claim: testClaimName, reason: reasonMountPathConflict,
		},
		{
			name:      "nested under PVC data dir is allowed",
			volumes:   []trainingv1alpha1.TrainTaskVolume{pvcVol("pub", "public", "/data")},
			mountPath: "/data/models/qwen2-cache", claim: testClaimName, reason: "",
		},
		{
			name:      "platform shared memory",
			mountPath: "/dev/shm", claim: testClaimName, reason: "InvalidMountPath",
		},
		{
			name:      "kernel pseudo-filesystem /proc",
			mountPath: "/proc/models", claim: testClaimName, reason: "InvalidMountPath",
		},
		{
			name:      "sibling path sharing a name prefix is allowed",
			volumes:   []trainingv1alpha1.TrainTaskVolume{pvcVol("sib", testDatasetsClaim, "/models/qwen2")},
			mountPath: testCachePath, claim: testClaimName, reason: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk := freshTask("overlap", 1, 1)
			tk.Spec.Volumes = tc.volumes
			tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{{
				ModelCache: testCacheName, MountPath: tc.mountPath,
			}}
			r, c := newReconciler(t, tk, modelCache(testCacheName, "Ready", tc.claim, ""))

			reconcileOnce(t, r, tk.Name)

			cond := meta.FindStatusCondition(getTask(t, c, tk.Name).Status.Conditions, ConditionModelMountsReady)
			if cond == nil {
				t.Fatalf("no ModelMountsReady condition")
			}
			if tc.reason == "" {
				if cond.Status != metav1.ConditionTrue {
					t.Fatalf("condition = %+v, want ready", cond)
				}
				return
			}
			if cond.Reason != tc.reason {
				t.Fatalf("condition = %+v, want reason %s", cond, tc.reason)
			}
		})
	}
}

// Two ModelCaches cannot share one explicit mount path.
func TestModelMountsRejectTwoCachesAtOnePath(t *testing.T) {
	tk := freshTask("twins", 1, 1)
	tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{
		{ModelCache: "cache-a", MountPath: "/models/shared"},
		{ModelCache: "cache-b", MountPath: "/models/shared"},
	}
	r, c := newReconciler(t, tk,
		modelCache("cache-a", "Ready", "mcache-a-rwx", ""),
		modelCache("cache-b", "Ready", "mcache-a-rwx", ""))

	reconcileOnce(t, r, tk.Name)

	cond := meta.FindStatusCondition(getTask(t, c, tk.Name).Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Reason != reasonMountPathConflict {
		t.Fatalf("condition = %+v, want MountPathConflict", cond)
	}
}
