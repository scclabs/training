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
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
)

type mountPathTracker struct {
	taken []string
	errs  field.ErrorList
}

func (m *mountPathTracker) check(idx *field.Path, rawPath string) {
	if err := naming.ValidateMountPath(rawPath); err != nil {
		m.errs = append(m.errs, field.Invalid(idx, rawPath, err.Error()))
		return
	}
	if naming.PathOverlaps(rawPath, naming.PlatformShmPath) {
		m.errs = append(m.errs, field.Invalid(idx, rawPath,
			"cannot mount over platform shared memory /dev/shm"))
		return
	}
	cleaned := path.Clean(rawPath)
	for _, prev := range m.taken {
		if naming.PathOverlaps(cleaned, prev) {
			m.errs = append(m.errs, field.Invalid(idx, rawPath, fmt.Sprintf("overlaps with %s", prev)))
		}
	}
	m.taken = append(m.taken, cleaned)
}

// ValidateAllMounts validates every mount kind on spec and checks cross-type path overlaps.
func ValidateAllMounts(
	root *field.Path,
	spec *trainingv1alpha1.TrainTaskSpec,
	opts Options,
) field.ErrorList {
	total := len(spec.SharedStorage) + len(spec.DatasetMounts) + len(spec.ModelMounts) +
		len(spec.ConfigMounts) + len(spec.ScratchMounts)
	tracker := &mountPathTracker{taken: make([]string, 0, total)}
	validateSharedStorageMounts(root.Child("sharedStorage"), spec.SharedStorage, tracker)
	validateDatasetMounts(root.Child("datasetMounts"), spec.DatasetMounts, tracker, opts)
	if !opts.SkipModelMountPaths {
		validateModelMounts(root.Child("modelMounts"), spec.ModelMounts, tracker)
	}
	validateConfigMounts(root.Child("configMounts"), spec.ConfigMounts, tracker)
	validateScratchMounts(root.Child("scratchMounts"), spec.ScratchMounts, tracker)
	return tracker.errs
}

// CollectNonModelMountPaths returns cleaned mount paths for all mount types except modelMounts.
func CollectNonModelMountPaths(spec *trainingv1alpha1.TrainTaskSpec) []string {
	total := len(spec.SharedStorage) + len(spec.DatasetMounts) + len(spec.ConfigMounts) + len(spec.ScratchMounts)
	paths := make([]string, 0, total)
	for _, m := range spec.SharedStorage {
		paths = append(paths, path.Clean(m.MountPath))
	}
	for _, m := range spec.DatasetMounts {
		mp := strings.TrimSpace(m.MountPath)
		if mp == "" {
			mp = "/datasets/" + m.Name
		}
		paths = append(paths, path.Clean(mp))
	}
	for _, m := range spec.ConfigMounts {
		paths = append(paths, path.Clean(m.MountPath))
	}
	for _, m := range spec.ScratchMounts {
		paths = append(paths, path.Clean(m.MountPath))
	}
	return paths
}

func validateSharedStorageMounts(
	storagePath *field.Path,
	storage []trainingv1alpha1.StorageMount,
	t *mountPathTracker,
) {
	for i, m := range storage {
		if strings.TrimSpace(m.ClaimName) == "" {
			t.errs = append(t.errs, field.Required(storagePath.Index(i).Child("claimName"),
				"claimName is required"))
		}
		if err := naming.ValidateSubPath(m.SubPath); err != nil {
			t.errs = append(t.errs, field.Invalid(storagePath.Index(i).Child("subPath"), m.SubPath, err.Error()))
		}
		t.check(storagePath.Index(i).Child("mountPath"), m.MountPath)
	}
}

func validateDatasetMounts(
	datasetPath *field.Path,
	datasets []trainingv1alpha1.DatasetMountSpec,
	t *mountPathTracker,
	opts Options,
) {
	seenDataset := make(map[string]bool, len(datasets))
	for i, ds := range datasets {
		dp := datasetPath.Index(i)
		if err := naming.ValidateResourceName(ds.Name); err != nil {
			t.errs = append(t.errs, field.Invalid(dp.Child("name"), ds.Name, err.Error()))
		} else if seenDataset[ds.Name] {
			t.errs = append(t.errs, field.Duplicate(dp.Child("name"), ds.Name))
		}
		seenDataset[ds.Name] = true
		hasURI := strings.TrimSpace(ds.URI) != ""
		hasClaim := strings.TrimSpace(ds.ClaimName) != ""
		switch {
		case !hasURI && !hasClaim:
			t.errs = append(t.errs, field.Required(dp, "must set either uri or claimName"))
		case hasURI && hasClaim:
			t.errs = append(t.errs, field.Invalid(dp, "", "cannot set both uri and claimName"))
		case hasURI:
			if opts.RequireDatasetCSIDriver && strings.TrimSpace(opts.DatasetCSIDriver) == "" {
				t.errs = append(t.errs, field.Forbidden(dp.Child("uri"),
					"CSI dataset URI mounts require operator --dataset-csi-driver configuration"))
			}
			if err := naming.ValidateDatasetURI(ds.URI, opts.AllowedDatasetSchemes); err != nil {
				t.errs = append(t.errs, field.Invalid(dp.Child("uri"), ds.URI, err.Error()))
			}
		case hasClaim:
			if err := naming.ValidateResourceName(ds.ClaimName); err != nil {
				t.errs = append(t.errs, field.Invalid(dp.Child("claimName"), ds.ClaimName, err.Error()))
			}
			if len(ds.VolumeAttributes) > 0 {
				t.errs = append(t.errs, field.Invalid(dp.Child("volumeAttributes"), "",
					"volumeAttributes can only be set with uri CSI mounts"))
			}
		}
		if len(ds.VolumeAttributes) > 16 {
			t.errs = append(t.errs, field.TooMany(dp.Child("volumeAttributes"), len(ds.VolumeAttributes), 16))
		}
		for k, v := range ds.VolumeAttributes {
			if strings.TrimSpace(k) == "" || strings.ContainsRune(k, '\x00') {
				t.errs = append(t.errs, field.Invalid(dp.Child("volumeAttributes").Key(k), k,
					"attribute key must be non-empty without NUL bytes"))
			}
			if strings.ContainsRune(v, '\x00') {
				t.errs = append(t.errs, field.Invalid(dp.Child("volumeAttributes").Key(k), "",
					"attribute value must not contain NUL bytes"))
			}
		}
		if ds.SecretRef != "" {
			if err := naming.ValidateResourceName(ds.SecretRef); err != nil {
				t.errs = append(t.errs, field.Invalid(dp.Child("secretRef"), ds.SecretRef, err.Error()))
			}
		}
		if err := naming.ValidateSubPath(ds.SubPath); err != nil {
			t.errs = append(t.errs, field.Invalid(dp.Child("subPath"), ds.SubPath, err.Error()))
		}
		mp := strings.TrimSpace(ds.MountPath)
		if mp == "" {
			mp = "/datasets/" + ds.Name
		}
		t.check(dp.Child("mountPath"), mp)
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
		t.check(modelPath.Index(i).Child("mountPath"), mp)
	}
}

func validateConfigMounts(
	configPath *field.Path,
	configs []trainingv1alpha1.ConfigMount,
	t *mountPathTracker,
) {
	for i, m := range configs {
		cp := configPath.Index(i)
		hasCM := strings.TrimSpace(m.ConfigMapName) != ""
		hasSec := strings.TrimSpace(m.SecretName) != ""
		switch {
		case !hasCM && !hasSec:
			t.errs = append(t.errs, field.Required(cp, "must set either configMapName or secretName"))
		case hasCM && hasSec:
			t.errs = append(t.errs, field.Invalid(cp, "", "cannot set both configMapName and secretName"))
		case hasCM:
			if err := naming.ValidateResourceName(m.ConfigMapName); err != nil {
				t.errs = append(t.errs, field.Invalid(cp.Child("configMapName"), m.ConfigMapName, err.Error()))
			}
		case hasSec:
			if err := naming.ValidateResourceName(m.SecretName); err != nil {
				t.errs = append(t.errs, field.Invalid(cp.Child("secretName"), m.SecretName, err.Error()))
			}
		}
		if m.DefaultMode != nil && (*m.DefaultMode < 0 || *m.DefaultMode > 0o777) {
			t.errs = append(t.errs, field.Invalid(cp.Child("defaultMode"), *m.DefaultMode,
				"defaultMode must be between 0 and 0777"))
		}
		for ji, item := range m.Items {
			if err := naming.ValidateRelativeKeyPath(item.Path); err != nil {
				t.errs = append(t.errs, field.Invalid(cp.Child("items").Index(ji).Child("path"),
					item.Path, err.Error()))
			}
		}
		t.check(cp.Child("mountPath"), m.MountPath)
	}
}

func validateScratchMounts(
	scratchPath *field.Path,
	scratches []trainingv1alpha1.ScratchMount,
	t *mountPathTracker,
) {
	for i, m := range scratches {
		if m.Medium != "" && m.Medium != corev1.StorageMediumMemory {
			t.errs = append(t.errs, field.Invalid(scratchPath.Index(i).Child("medium"), m.Medium,
				"medium must be empty or Memory"))
		}
		if m.SizeLimit != nil && m.SizeLimit.Sign() <= 0 {
			t.errs = append(t.errs, field.Invalid(scratchPath.Index(i).Child("sizeLimit"), m.SizeLimit.String(),
				"sizeLimit must be greater than zero"))
		}
		t.check(scratchPath.Index(i).Child("mountPath"), m.MountPath)
	}
}

func validateCheckpoint(
	p *field.Path,
	ckpt *trainingv1alpha1.CheckpointSpec,
	storage []trainingv1alpha1.StorageMount,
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
	for _, s := range storage {
		if s.ReadOnly {
			continue
		}
		if naming.ValidateMountPath(s.MountPath) == nil && naming.IsSubPath(s.MountPath, ckpt.Dir) {
			covered = true
			break
		}
	}
	if !covered {
		errs = append(errs, field.Invalid(dp, ckpt.Dir,
			"checkpoint.dir must reside under a writable spec.sharedStorage mountPath"))
	}
	return errs
}
