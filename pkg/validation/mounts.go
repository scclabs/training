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

package validation

import (
	"fmt"
	"path"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	k8svalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
)

var (
	reservedVolumeNames = []string{"dshm", "shm"}
	// ForbiddenMountPaths lists platform/kernel mount paths that user volumes and model mounts must never overlap.
	ForbiddenMountPaths = []string{naming.PlatformShmPath, "/proc", "/sys", "/dev"}
)

type mountPathTracker struct {
	taken []string
	errs  field.ErrorList
}

func (m *mountPathTracker) check(idx *field.Path, rawPath string, requireNormalized bool) {
	if err := naming.ValidateMountPath(rawPath); err != nil {
		m.errs = append(m.errs, field.Invalid(idx, rawPath, err.Error()))
		return
	}
	if requireNormalized {
		if strings.HasSuffix(rawPath, "/") || strings.Contains(rawPath, "//") || hasDotSegment(rawPath) {
			m.errs = append(m.errs, field.Invalid(idx, rawPath,
				"mountPath must be a clean normalized path without trailing '/', '//', '.' or '..'"))
			return
		}
	}
	cleaned := path.Clean(rawPath)
	for _, forbidden := range ForbiddenMountPaths {
		if naming.PathOverlaps(cleaned, forbidden) {
			m.errs = append(m.errs, field.Invalid(idx, rawPath,
				fmt.Sprintf("cannot mount over reserved path %s", forbidden)))
			return
		}
	}
	for _, prev := range m.taken {
		if cleaned == prev {
			m.errs = append(m.errs, field.Duplicate(idx, rawPath))
		}
	}
	m.taken = append(m.taken, cleaned)
}

// ValidateAllMounts validates spec.volumes and spec.modelMounts and checks cross-type path overlaps.
func ValidateAllMounts(
	root *field.Path,
	spec *trainingv1alpha1.TrainTaskSpec,
	opts Options,
) field.ErrorList {
	tracker := &mountPathTracker{taken: make([]string, 0, len(spec.Volumes)+len(spec.ModelMounts))}
	validateVolumes(root.Child("volumes"), spec.Volumes, tracker)
	if !opts.SkipModelMountPaths {
		validateModelMounts(root.Child("modelMounts"), spec.ModelMounts, tracker)
	}
	return tracker.errs
}

// CollectNonModelMountPaths returns cleaned mount paths for all volumes except modelMounts.
func CollectNonModelMountPaths(spec *trainingv1alpha1.TrainTaskSpec) []string {
	paths := make([]string, 0, len(spec.Volumes))
	for _, v := range spec.Volumes {
		paths = append(paths, path.Clean(v.MountPath))
	}
	return paths
}

func validateVolumes(
	volPath *field.Path,
	volumes []trainingv1alpha1.TrainTaskVolume,
	t *mountPathTracker,
) {
	if len(volumes) > 32 {
		t.errs = append(t.errs, field.TooMany(volPath, len(volumes), 32))
	}
	seenName := make(map[string]bool, len(volumes))
	for i := range volumes {
		v := &volumes[i]
		vp := volPath.Index(i)

		if errs := k8svalidation.IsDNS1123Label(v.Name); len(errs) > 0 {
			t.errs = append(t.errs, field.Invalid(vp.Child("name"), v.Name, strings.Join(errs, "; ")))
		} else if slices.Contains(reservedVolumeNames, v.Name) {
			t.errs = append(t.errs, field.Forbidden(vp.Child("name"),
				"volumes[].name uses a reserved operator volume name"))
		} else if seenName[v.Name] {
			t.errs = append(t.errs, field.Duplicate(vp.Child("name"), v.Name))
		}
		seenName[v.Name] = true

		if err := validateVolumeSubPath(v.SubPath); err != nil {
			t.errs = append(t.errs, field.Invalid(vp.Child("subPath"), v.SubPath, err.Error()))
		}
		t.check(vp.Child("mountPath"), v.MountPath, true)

		sources := 0
		if v.PersistentVolumeClaim != nil {
			sources++
		}
		if v.Secret != nil {
			sources++
		}
		if v.ConfigMap != nil {
			sources++
		}
		if v.EmptyDir != nil {
			sources++
		}
		if sources != 1 {
			t.errs = append(t.errs, field.Invalid(vp, "",
				"must specify exactly one of persistentVolumeClaim, secret, configMap, or emptyDir"))
			continue
		}

		switch {
		case v.PersistentVolumeClaim != nil:
			if err := naming.ValidateResourceName(v.PersistentVolumeClaim.ClaimName); err != nil {
				t.errs = append(t.errs, field.Invalid(vp.Child("persistentVolumeClaim", "claimName"),
					v.PersistentVolumeClaim.ClaimName, err.Error()))
			}
		case v.Secret != nil:
			if err := naming.ValidateResourceName(v.Secret.SecretName); err != nil {
				t.errs = append(t.errs, field.Invalid(vp.Child("secret", "secretName"),
					v.Secret.SecretName, err.Error()))
			}
			validateModeAndItems(vp.Child("secret"), v.Secret.DefaultMode, v.Secret.Items, t)
		case v.ConfigMap != nil:
			if err := naming.ValidateResourceName(v.ConfigMap.Name); err != nil {
				t.errs = append(t.errs, field.Invalid(vp.Child("configMap", "name"),
					v.ConfigMap.Name, err.Error()))
			}
			validateModeAndItems(vp.Child("configMap"), v.ConfigMap.DefaultMode, v.ConfigMap.Items, t)
		case v.EmptyDir != nil:
			ed := v.EmptyDir
			if ed.Medium != "" && ed.Medium != corev1.StorageMediumMemory {
				t.errs = append(t.errs, field.Invalid(vp.Child("emptyDir", "medium"), ed.Medium,
					"medium must be empty or Memory (HugePages is forbidden)"))
			}
			if ed.Medium == corev1.StorageMediumMemory && (ed.SizeLimit == nil || ed.SizeLimit.Sign() <= 0) {
				t.errs = append(t.errs, field.Required(vp.Child("emptyDir", "sizeLimit"),
					"sizeLimit is required when medium is Memory"))
			} else if ed.SizeLimit != nil && ed.SizeLimit.Sign() <= 0 {
				t.errs = append(t.errs, field.Invalid(vp.Child("emptyDir", "sizeLimit"),
					ed.SizeLimit.String(), "sizeLimit must be greater than zero"))
			}
		}
	}
}

func validateVolumeSubPath(subPath string) error {
	if subPath == "" {
		return nil
	}
	if err := naming.ValidateSubPath(subPath); err != nil {
		return err
	}
	if strings.HasSuffix(subPath, "/") || strings.Contains(subPath, "//") || hasDotSegment(subPath) {
		return fmt.Errorf("subPath %q must be a clean relative path without trailing '/', '//', '.' or '..'", subPath)
	}
	return nil
}

func hasDotSegment(p string) bool {
	for seg := range strings.SplitSeq(p, "/") {
		if seg == "." {
			return true
		}
	}
	return false
}

func validateModeAndItems(
	p *field.Path,
	defaultMode *int32,
	items []corev1.KeyToPath,
	t *mountPathTracker,
) {
	if defaultMode != nil && (*defaultMode < 0 || *defaultMode > 0o777) {
		t.errs = append(t.errs, field.Invalid(p.Child("defaultMode"), *defaultMode,
			"defaultMode must be between 0 and 0777"))
	}
	for ji, item := range items {
		ip := p.Child("items").Index(ji)
		if strings.TrimSpace(item.Key) == "" {
			t.errs = append(t.errs, field.Required(ip.Child("key"), "item key is required"))
		}
		if err := naming.ValidateRelativeKeyPath(item.Path); err != nil {
			t.errs = append(t.errs, field.Invalid(ip.Child("path"), item.Path, err.Error()))
		}
		if item.Mode != nil && (*item.Mode < 0 || *item.Mode > 0o777) {
			t.errs = append(t.errs, field.Invalid(ip.Child("mode"), *item.Mode,
				"item mode must be between 0 and 0777"))
		}
	}
}

func validateModelMounts(
	modelPath *field.Path,
	models []trainingv1alpha1.ModelMountSpec,
	t *mountPathTracker,
) {
	for i, m := range models {
		if err := naming.ValidateResourceName(m.ModelCache); err != nil {
			t.errs = append(t.errs, field.Invalid(modelPath.Index(i).Child("modelCache"),
				m.ModelCache, err.Error()))
			continue
		}
		if m.Namespace != "" {
			if err := naming.ValidateResourceName(m.Namespace); err != nil {
				t.errs = append(t.errs, field.Invalid(modelPath.Index(i).Child("namespace"),
					m.Namespace, err.Error()))
			}
		}
		mp := strings.TrimSpace(m.MountPath)
		if mp == "" {
			mp = "/models/" + m.ModelCache
		}
		t.check(modelPath.Index(i).Child("mountPath"), mp, false)
	}
}

func validateCheckpoint(
	p *field.Path,
	ckpt *trainingv1alpha1.CheckpointSpec,
	volumes []trainingv1alpha1.TrainTaskVolume,
) field.ErrorList {
	if ckpt == nil {
		return nil
	}
	var errs field.ErrorList
	dp := p.Child("dir")
	if err := naming.ValidateMountPath(ckpt.Dir); err != nil {
		return append(errs, field.Invalid(dp, ckpt.Dir, err.Error()))
	}
	if naming.PathOverlaps(ckpt.Dir, naming.PlatformShmPath) {
		return append(errs, field.Invalid(dp, ckpt.Dir, "checkpoint.dir cannot reside under /dev/shm"))
	}
	if strings.ContainsRune(ckpt.PreStopCommand, '\x00') {
		errs = append(errs, field.Invalid(p.Child("preStopCommand"), "", "must not contain NUL bytes"))
	}
	covered := false
	for i := range volumes {
		v := &volumes[i]
		if v.PersistentVolumeClaim == nil || v.ReadOnly || v.PersistentVolumeClaim.ReadOnly {
			continue
		}
		if naming.ValidateMountPath(v.MountPath) == nil && naming.IsSubPath(v.MountPath, ckpt.Dir) {
			covered = true
			break
		}
	}
	if !covered {
		errs = append(errs, field.Invalid(dp, ckpt.Dir,
			"checkpoint.dir must reside under a writable persistentVolumeClaim in spec.volumes"))
	}
	return errs
}
