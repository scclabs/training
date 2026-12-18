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

package render

import (
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func BenchmarkJobSet(b *testing.B) {
	env := make([]corev1.EnvVar, 0, 64)
	for i := range 64 {
		env = append(env, corev1.EnvVar{Name: fmt.Sprintf("VAR_%02d", i), Value: "val"})
	}
	tk := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "example/train:v1",
			Command: []string{"python", testTrainScript},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      testRoleWorker,
				Replicas:  8,
				Resources: resList("cpu", "64", "memory", "512Gi", "nvidia.com/gpu", "8"),
			}},
			Env: env,
			Volumes: []trainingv1alpha1.TrainTaskVolume{
				{Name: testDataClaim, MountPath: "/data", PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testDataClaim}},
				{Name: "ckpt", MountPath: "/ckpt", PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "ckpt"}},
			},
		},
	}
	tk.Name = "bench-task"
	tk.Namespace = "bench-ns"
	tk.Labels = map[string]string{
		QueueNameLabel:          testQueueGPU,
		testExternalTenantLabel: testTeamA,
	}
	tk.Annotations = map[string]string{
		testPriorityClassAnnotation: "high",
	}
	round := Round{RunID: 1, Round: 1, ExcludedNodes: []string{"bad-1", "bad-2"}}
	opts := Options{GPULabels: []string{GPULabel}, SharedMemoryRatio: 0.5}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		js := JobSet(tk, round, opts)
		if js == nil {
			b.Fatal("unexpected nil")
		}
	}
}
