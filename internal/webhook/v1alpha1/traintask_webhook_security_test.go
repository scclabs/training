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

package v1alpha1

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

func TestWebhookBlocksKueueAndWorkspaceSpoofing(t *testing.T) {
	w := &TrainTaskWebhook{EnforceDefaultQueue: true}
	ctx := context.Background()

	cases := []struct {
		name   string
		mutate func(*trainingv1alpha1.TrainTask)
	}{
		{
			name: "spoofed prebuilt workload label",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Labels = map[string]string{"kueue.x-k8s.io/prebuilt-workload-name": "admitted-wl"}
			},
		},
		{
			name: "spoofed parent workload annotation",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Annotations = map[string]string{"kueue.x-k8s.io/parent-workload": "other-wl"}
			},
		},
		{
			name: "queue opt-out none when default queue enforced",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Labels = map[string]string{render.QueueNameLabel: render.NoQueue}
			},
		},
		{
			name: "forged instanceType label without spec.instanceTypeRef",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Labels = map[string]string{render.LabelInstanceType: testFlavorH100}
			},
		},
		{
			name: "forged mismatched instanceType label",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.InstanceTypeRef = "cpu-4c"
				tk.Labels = map[string]string{render.LabelInstanceType: testFlavorH100}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk := mkTask()
			tc.mutate(tk)
			if _, err := w.ValidateCreate(ctx, tk); err == nil {
				t.Fatalf("%s must be rejected", tc.name)
			}
		})
	}

	// Allowlisted priority and matching queue are permitted.
	valid := mkTask()
	valid.Labels = map[string]string{
		render.QueueNameLabel:           "team-a",
		"kueue.x-k8s.io/priority-class": "normal",
	}
	valid.Annotations = map[string]string{
		"kueue.x-k8s.io/workload-priority-class": "normal",
	}
	if _, err := w.ValidateCreate(ctx, valid); err != nil {
		t.Fatalf("allowlisted kueue metadata rejected: %v", err)
	}
}

func TestWebhookBlocksPathTraversalAndUnsafeRefs(t *testing.T) {
	w := &TrainTaskWebhook{}
	ctx := context.Background()

	cases := []struct {
		name   string
		mutate func(*trainingv1alpha1.TrainTask)
	}{
		{
			name: "volume subPath traversal",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
					{
						Name:                  testVolData,
						MountPath:             "/data",
						SubPath:               "../../etc",
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testPVCClaim},
					},
				}
			},
		},
		{
			name: "volume absolute subPath",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
					{
						Name:                  testVolData,
						MountPath:             "/data",
						SubPath:               "/etc/passwd",
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testPVCClaim},
					},
				}
			},
		},
		{
			name: "workingDir relative",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.WorkingDir = "relative/dir"
			},
		},
		{
			name: "workingDir traversal",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.WorkingDir = "/workspace/../etc"
			},
		},
		{
			name: "instanceTypeRef path slash",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.InstanceTypeRef = "ns/flavor"
			},
		},
		{
			name: "modelMounts duplicating volume mountPath",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
					{
						Name:                  "models",
						MountPath:             "/models/" + testQwen2Cache,
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testPVCClaim},
					},
				}
				tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{
					{ModelCache: testQwen2Cache},
				}
			},
		},
		{
			name: "modelMounts overlapping /dev/shm",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{
					{ModelCache: testQwen2Cache, MountPath: "/dev/shm/models"},
				}
			},
		},
		{
			name: "modelMounts slash in cache name",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.ModelMounts = []trainingv1alpha1.ModelMountSpec{
					{ModelCache: "../secret"},
				}
			},
		},
		{
			name: "envFrom prefix injection",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				cmRef := &corev1.ConfigMapEnvSource{}
				cmRef.Name = "cm"
				tk.Spec.EnvFrom = []corev1.EnvFromSource{{
					ConfigMapRef: cmRef,
					Prefix:       "BAD=",
				}}
			},
		},
		{
			name: "empty imagePullSecrets name",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				tk.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: ""}}
			},
		},
		{
			name: "env secretKeyRef missing key",
			mutate: func(tk *trainingv1alpha1.TrainTask) {
				secRef := &corev1.SecretKeySelector{}
				secRef.Name = "sec"
				tk.Spec.Env = []corev1.EnvVar{{
					Name:      "TOKEN",
					ValueFrom: &corev1.EnvVarSource{SecretKeyRef: secRef},
				}}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk := mkTask()
			tc.mutate(tk)
			if _, err := w.ValidateCreate(ctx, tk); err == nil {
				t.Fatalf("%s must be rejected", tc.name)
			}
		})
	}
}
