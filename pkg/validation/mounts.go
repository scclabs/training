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
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	k8svalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
)

var (
	reservedVolumeNames = []string{"dshm", "shm", naming.RuntimeVolumeName, naming.SSHKeyVolumeName}
	// ForbiddenMountPaths lists platform/kernel mount paths that user volumes must never overlap.
	ForbiddenMountPaths = []string{
		naming.PlatformShmPath,
		naming.PlatformRuntimePath,
		"/proc",
		"/sys",
		"/dev",
	}
	objectStorageURIPattern = regexp.MustCompile(`^(s3|oss|gs|cos|az)://[^\s]+$`)
)

// VolumeAppliesToRole reports whether volume v mounts onto roleName.
func VolumeAppliesToRole(v trainingv1alpha1.TrainTaskVolume, roleName string) bool {
	if len(v.Roles) == 0 {
		return true
	}
	return slices.Contains(v.Roles, roleName)
}

func volumesShareAnyRole(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 {
		return true
	}
	for _, r := range a {
		if slices.Contains(b, r) {
			return true
		}
	}
	return false
}

// ValidateAllMounts validates spec.volumes and checks role-scoped mount path collisions.
func ValidateAllMounts(
	root *field.Path,
	spec *trainingv1alpha1.TrainTaskSpec,
	definedRoles map[string]bool,
) field.ErrorList {
	return validateVolumes(root.Child("volumes"), spec.Volumes, definedRoles)
}

type scopedMount struct {
	cleaned string
	roles   []string
}

func validateVolumes(
	volPath *field.Path,
	volumes []trainingv1alpha1.TrainTaskVolume,
	definedRoles map[string]bool,
) field.ErrorList {
	var errs field.ErrorList
	if len(volumes) > 32 {
		errs = append(errs, field.TooMany(volPath, len(volumes), 32))
	}
	seenName := make(map[string]bool, len(volumes))
	taken := make([]scopedMount, 0, len(volumes))
	for i := range volumes {
		v := &volumes[i]
		vp := volPath.Index(i)

		if nameErrs := k8svalidation.IsDNS1123Label(v.Name); len(nameErrs) > 0 {
			errs = append(errs, field.Invalid(vp.Child("name"), v.Name, strings.Join(nameErrs, "; ")))
		} else if slices.Contains(reservedVolumeNames, v.Name) {
			errs = append(errs, field.Forbidden(vp.Child("name"),
				"volumes[].name uses a reserved operator volume name"))
		} else if seenName[v.Name] {
			errs = append(errs, field.Duplicate(vp.Child("name"), v.Name))
		}
		seenName[v.Name] = true

		if len(v.MountPath) > 512 {
			errs = append(errs, field.TooLong(vp.Child("mountPath"), v.MountPath, 512))
		}
		if len(v.SubPath) > 512 {
			errs = append(errs, field.TooLong(vp.Child("subPath"), v.SubPath, 512))
		}
		errs = append(errs, validateRoleRefList(vp.Child("roles"), v.Roles, definedRoles)...)
		if err := validateVolumeSubPath(v.SubPath); err != nil {
			errs = append(errs, field.Invalid(vp.Child("subPath"), v.SubPath, err.Error()))
		}
		errs = append(errs, validateScopedMountPath(vp.Child("mountPath"), v.MountPath, v.Roles, &taken)...)
		errs = append(errs, validateVolumeSource(vp, v)...)
	}
	return errs
}

func validateScopedMountPath(
	idx *field.Path,
	rawPath string,
	roles []string,
	taken *[]scopedMount,
) field.ErrorList {
	var errs field.ErrorList
	if err := naming.ValidateMountPath(rawPath); err != nil {
		return append(errs, field.Invalid(idx, rawPath, err.Error()))
	}
	if strings.HasSuffix(rawPath, "/") || strings.Contains(rawPath, "//") || hasDotSegment(rawPath) {
		return append(errs, field.Invalid(idx, rawPath,
			"mountPath must be a clean normalized path without trailing '/', '//', '.' or '..'"))
	}
	cleaned := path.Clean(rawPath)
	for _, forbidden := range ForbiddenMountPaths {
		if naming.PathOverlaps(cleaned, forbidden) {
			return append(errs, field.Invalid(idx, rawPath,
				fmt.Sprintf("cannot mount over reserved path %s", forbidden)))
		}
	}
	for _, prev := range *taken {
		if !volumesShareAnyRole(roles, prev.roles) {
			continue
		}
		if cleaned == prev.cleaned {
			errs = append(errs, field.Duplicate(idx, rawPath))
		}
	}
	*taken = append(*taken, scopedMount{cleaned: cleaned, roles: roles})
	return errs
}

func validateVolumeSource(vp *field.Path, v *trainingv1alpha1.TrainTaskVolume) field.ErrorList {
	var errs field.ErrorList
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
		return append(errs, field.Invalid(vp, "",
			"must specify exactly one of persistentVolumeClaim, secret, configMap, or emptyDir"))
	}
	switch {
	case v.PersistentVolumeClaim != nil:
		if err := naming.ValidateResourceName(v.PersistentVolumeClaim.ClaimName); err != nil {
			errs = append(errs, field.Invalid(vp.Child("persistentVolumeClaim", "claimName"),
				v.PersistentVolumeClaim.ClaimName, err.Error()))
		}
	case v.Secret != nil:
		if err := naming.ValidateResourceName(v.Secret.SecretName); err != nil {
			errs = append(errs, field.Invalid(vp.Child("secret", "secretName"),
				v.Secret.SecretName, err.Error()))
		}
		errs = append(errs, validateModeAndItems(vp.Child("secret"), v.Secret.DefaultMode, v.Secret.Items)...)
	case v.ConfigMap != nil:
		if err := naming.ValidateResourceName(v.ConfigMap.Name); err != nil {
			errs = append(errs, field.Invalid(vp.Child("configMap", "name"),
				v.ConfigMap.Name, err.Error()))
		}
		errs = append(errs, validateModeAndItems(vp.Child("configMap"), v.ConfigMap.DefaultMode, v.ConfigMap.Items)...)
	case v.EmptyDir != nil:
		ed := v.EmptyDir
		if ed.Medium != "" && ed.Medium != corev1.StorageMediumMemory {
			errs = append(errs, field.Invalid(vp.Child("emptyDir", "medium"), ed.Medium,
				"medium must be empty or Memory (HugePages is forbidden)"))
		}
		if ed.Medium == corev1.StorageMediumMemory && (ed.SizeLimit == nil || ed.SizeLimit.Sign() <= 0) {
			errs = append(errs, field.Required(vp.Child("emptyDir", "sizeLimit"),
				"sizeLimit is required when medium is Memory"))
		} else if ed.SizeLimit != nil && ed.SizeLimit.Sign() <= 0 {
			errs = append(errs, field.Invalid(vp.Child("emptyDir", "sizeLimit"),
				ed.SizeLimit.String(), "sizeLimit must be greater than zero"))
		}
	}
	return errs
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
) field.ErrorList {
	var errs field.ErrorList
	if defaultMode != nil && (*defaultMode < 0 || *defaultMode > 0o777) {
		errs = append(errs, field.Invalid(p.Child("defaultMode"), *defaultMode,
			"defaultMode must be between 0 and 0777"))
	}
	for ji, item := range items {
		ip := p.Child("items").Index(ji)
		if strings.TrimSpace(item.Key) == "" {
			errs = append(errs, field.Required(ip.Child("key"), "item key is required"))
		}
		if err := naming.ValidateRelativeKeyPath(item.Path); err != nil {
			errs = append(errs, field.Invalid(ip.Child("path"), item.Path, err.Error()))
		}
		if item.Mode != nil && (*item.Mode < 0 || *item.Mode > 0o777) {
			errs = append(errs, field.Invalid(ip.Child("mode"), *item.Mode,
				"item mode must be between 0 and 0777"))
		}
	}
	return errs
}

func validateCheckpoint(p *field.Path, ckpt *trainingv1alpha1.CheckpointSpec) field.ErrorList {
	if ckpt == nil {
		return nil
	}
	dp := p.Child("dir")
	if strings.TrimSpace(ckpt.Dir) == "" {
		return field.ErrorList{field.Required(dp, "checkpoint.dir is required")}
	}
	if len(ckpt.Dir) > 512 {
		return field.ErrorList{field.TooLong(dp, ckpt.Dir, 512)}
	}
	if naming.HasControlOrNUL(ckpt.Dir) {
		return field.ErrorList{field.Invalid(dp, ckpt.Dir, "must not contain control characters")}
	}
	if objectStorageURIPattern.MatchString(ckpt.Dir) {
		return nil
	}
	if err := naming.ValidateMountPath(ckpt.Dir); err != nil {
		return field.ErrorList{field.Invalid(dp, ckpt.Dir, err.Error())}
	}
	if strings.HasSuffix(ckpt.Dir, "/") || strings.Contains(ckpt.Dir, "//") || hasDotSegment(ckpt.Dir) {
		return field.ErrorList{field.Invalid(dp, ckpt.Dir,
			"checkpoint.dir must be a clean normalized path without trailing '/', '//', '.' or '..'")}
	}
	for _, forbidden := range ForbiddenMountPaths {
		if naming.PathOverlaps(ckpt.Dir, forbidden) {
			return field.ErrorList{field.Invalid(dp, ckpt.Dir,
				fmt.Sprintf("checkpoint.dir cannot reside under reserved path %s", forbidden))}
		}
	}
	return nil
}

func checkpointCoveredByWritablePVC(
	dir string,
	volumes []trainingv1alpha1.TrainTaskVolume,
	roles []trainingv1alpha1.RoleSpec,
) bool {
	if len(roles) == 0 {
		return roleCoveredByWritablePVC(dir, volumes, "")
	}
	for i := range roles {
		if !roleCoveredByWritablePVC(dir, volumes, roles[i].Name) {
			return false
		}
	}
	return true
}

func roleCoveredByWritablePVC(dir string, volumes []trainingv1alpha1.TrainTaskVolume, roleName string) bool {
	for i := range volumes {
		v := &volumes[i]
		if v.PersistentVolumeClaim == nil || v.ReadOnly || v.PersistentVolumeClaim.ReadOnly {
			continue
		}
		if roleName != "" && !VolumeAppliesToRole(*v, roleName) {
			continue
		}
		if naming.ValidateMountPath(v.MountPath) == nil && naming.IsSubPath(v.MountPath, dir) {
			return true
		}
	}
	return false
}
