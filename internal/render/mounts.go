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
	"maps"
	"net/url"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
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

func appendStorage(
	volumes []corev1.Volume,
	mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.StorageMount,
	prefix string,
) ([]corev1.Volume, []corev1.VolumeMount) {
	for i, s := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		volumes = append(volumes, corev1.Volume{
			Name: name,
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: s.ClaimName,
				ReadOnly:  s.ReadOnly,
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: s.MountPath,
			SubPath:   s.SubPath,
			ReadOnly:  s.ReadOnly,
		})
	}
	return volumes, mounts
}

func appendDatasetMounts(
	volumes []corev1.Volume,
	mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.DatasetMountSpec,
	prefix string,
	opts Options,
) ([]corev1.Volume, []corev1.VolumeMount) {
	driver := strings.TrimSpace(opts.DatasetCSIDriver)
	for i, ds := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		readOnly := true
		if ds.ReadOnly != nil {
			readOnly = *ds.ReadOnly
		}
		mountPath := strings.TrimSpace(ds.MountPath)
		if mountPath == "" {
			mountPath = "/datasets/" + ds.Name
		}
		if ds.ClaimName != "" {
			volumes = append(volumes, corev1.Volume{
				Name: name,
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: ds.ClaimName,
					ReadOnly:  readOnly,
				},
			})
		} else {
			if driver == "" {
				continue
			}
			attrs := map[string]string{"uri": ds.URI}
			if u, err := url.Parse(ds.URI); err == nil {
				if u.Scheme != "" {
					attrs["scheme"] = u.Scheme
				}
				if u.Host != "" {
					attrs["bucket"] = u.Host
				}
				if p := strings.TrimPrefix(u.Path, "/"); p != "" {
					attrs["prefix"] = p
				}
			}
			if len(ds.VolumeAttributes) > 0 {
				maps.Copy(attrs, ds.VolumeAttributes)
			}
			csiVol := &corev1.CSIVolumeSource{
				Driver:           driver,
				ReadOnly:         &readOnly,
				VolumeAttributes: attrs,
			}
			if ds.SecretRef != "" {
				csiVol.NodePublishSecretRef = &corev1.LocalObjectReference{Name: ds.SecretRef}
			}
			volumes = append(volumes, corev1.Volume{
				Name: name,
				CSI:  csiVol,
			})
		}
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: mountPath,
			SubPath:   ds.SubPath,
			ReadOnly:  readOnly,
		})
	}
	return volumes, mounts
}

func appendConfigMounts(
	volumes []corev1.Volume,
	mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.ConfigMount,
	prefix string,
) ([]corev1.Volume, []corev1.VolumeMount) {
	for i, c := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		vol := corev1.Volume{Name: name}
		if c.ConfigMapName != "" {
			mode := int32(0o444)
			if c.DefaultMode != nil {
				mode = *c.DefaultMode
			}
			vol.ConfigMap = &corev1.ConfigMapVolumeSource{
				Name:        c.ConfigMapName,
				Items:       c.Items,
				DefaultMode: &mode,
			}
		} else {
			mode := int32(0o400)
			if c.DefaultMode != nil {
				mode = *c.DefaultMode
			}
			vol.Secret = &corev1.SecretVolumeSource{
				SecretName:  c.SecretName,
				Items:       c.Items,
				DefaultMode: &mode,
			}
		}
		volumes = append(volumes, vol)
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: c.MountPath,
			ReadOnly:  true,
		})
	}
	return volumes, mounts
}

func appendScratchMounts(
	volumes []corev1.Volume,
	mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.ScratchMount,
	prefix string,
) ([]corev1.Volume, []corev1.VolumeMount) {
	for i, s := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		ed := &corev1.EmptyDirVolumeSource{Medium: s.Medium}
		if s.SizeLimit != nil {
			q := s.SizeLimit.DeepCopy()
			ed.SizeLimit = &q
		}
		volumes = append(volumes, corev1.Volume{
			Name:     name,
			EmptyDir: ed,
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: s.MountPath,
		})
	}
	return volumes, mounts
}
