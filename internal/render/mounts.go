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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func sharedMemoryVolume(memory resource.Quantity, ratio float64) corev1.Volume {
	if ratio <= 0 || ratio > 1 {
		ratio = DefaultSharedMemoryRatio
	}
	shm := resource.NewQuantity(int64(float64(memory.Value())*ratio), resource.BinarySI)
	return corev1.Volume{
		Name: SharedMemoryVolumeName,
		EmptyDir: &corev1.EmptyDirVolumeSource{
			Medium:    corev1.StorageMediumMemory,
			SizeLimit: shm,
		},
	}
}

func appendVolumes(
	volumes []corev1.Volume,
	mounts []corev1.VolumeMount,
	items []trainingv1alpha1.TrainTaskVolume,
) ([]corev1.Volume, []corev1.VolumeMount) {
	for i := range items {
		v := &items[i]
		var src corev1.VolumeSource
		readOnly := v.ReadOnly
		switch {
		case v.PersistentVolumeClaim != nil:
			pvc := v.PersistentVolumeClaim.DeepCopy()
			readOnly = readOnly || pvc.ReadOnly
			pvc.ReadOnly = readOnly
			src.PersistentVolumeClaim = pvc
		case v.Secret != nil:
			sec := v.Secret.DeepCopy()
			if sec.DefaultMode == nil {
				mode := int32(0o400)
				sec.DefaultMode = &mode
			}
			readOnly = true
			src.Secret = sec
		case v.ConfigMap != nil:
			readOnly = true
			src.ConfigMap = v.ConfigMap.DeepCopy()
		case v.EmptyDir != nil:
			src.EmptyDir = v.EmptyDir.DeepCopy()
		default:
			continue
		}
		volumes = append(volumes, corev1.Volume{
			Name:         v.Name,
			VolumeSource: src,
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      v.Name,
			MountPath: v.MountPath,
			SubPath:   v.SubPath,
			ReadOnly:  readOnly,
		})
	}
	return volumes, mounts
}
