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
	"math"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/validation"
)

// sharedMemoryVolume builds /dev/shm. When memory is positive, SizeLimit is memory * ratio.
// When memory is nil or <= 0 (e.g. resources left empty for an external mutating webhook),
// fallbackSize supplies a positive SizeLimit for admission policies that reject unbounded
// Memory emptyDir volumes; when fallbackSize is nil, SizeLimit is omitted so tmpfs is
// bounded by the container's final cgroup memory limit.
func sharedMemoryVolume(memory *resource.Quantity, ratio float64, fallbackSize *resource.Quantity) corev1.Volume {
	ed := &corev1.EmptyDirVolumeSource{
		Medium: corev1.StorageMediumMemory,
	}
	if memory != nil && memory.Sign() > 0 {
		if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio <= 0 || ratio > 1 {
			ratio = DefaultSharedMemoryRatio
		}
		ed.SizeLimit = resource.NewQuantity(int64(float64(memory.Value())*ratio), resource.BinarySI)
	} else if fallbackSize != nil && fallbackSize.Sign() > 0 {
		q := *fallbackSize
		ed.SizeLimit = &q
	}
	return corev1.Volume{
		Name:     SharedMemoryVolumeName,
		EmptyDir: ed,
	}
}

func appendRoleVolumes(
	volumes []corev1.Volume,
	mounts []corev1.VolumeMount,
	items []trainingv1alpha1.TrainTaskVolume,
	roleName string,
	podSecCtx *trainingv1alpha1.PodSecurityContextSpec,
) ([]corev1.Volume, []corev1.VolumeMount) {
	for i := range items {
		v := &items[i]
		if !validation.VolumeAppliesToRole(*v, roleName) {
			continue
		}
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
				if podRunsNonRoot(podSecCtx) {
					if podSecCtx != nil && podSecCtx.FSGroup != nil {
						mode = 0o440
					} else {
						mode = 0o444
					}
				}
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
