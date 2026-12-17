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
	"fmt"
	"path"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/core"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

const (
	// InstanceTypeIndexField indexes TrainTask objects by spec.instanceTypeRef and role refs.
	InstanceTypeIndexField = "spec.instanceTypeRef"

	defaultModelMountRoot = "/models/"
)

// ExtractInstanceTypeRef returns all referenced flavor names on non-terminal TrainTasks
// for O(active) field indexing.
func ExtractInstanceTypeRef(rawObj client.Object) []string {
	task, ok := rawObj.(*trainingv1alpha1.TrainTask)
	if !ok || task.Status.Phase.IsTerminal() {
		return nil
	}
	seen := map[string]bool{}
	var refs []string
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s != "" && !seen[s] {
			seen[s] = true
			refs = append(refs, s)
		}
	}
	add(task.Spec.InstanceTypeRef)
	for i := range task.Spec.Roles {
		add(task.Spec.Roles[i].InstanceTypeRef)
	}
	return refs
}

type flavorResolution struct {
	effective         *trainingv1alpha1.TrainTask
	topFlavor         *render.FlavorShape
	roleFlavors       map[string]*render.FlavorShape
	namespaceDefaults core.NamespaceDefaults
	usedDefaultFlavor bool
}

func anyRoleHasFlavor(roles []trainingv1alpha1.RoleSpec) bool {
	for i := range roles {
		if strings.TrimSpace(roles[i].InstanceTypeRef) != "" {
			return true
		}
	}
	return false
}

func anyRoleMissingFlavor(roles []trainingv1alpha1.RoleSpec) bool {
	for i := range roles {
		if strings.TrimSpace(roles[i].InstanceTypeRef) == "" {
			return true
		}
	}
	return false
}

// resolveFlavor resolves spec.instanceTypeRef (falling back to namespace defaults
// when the optional adapter provides them) and per-role instanceTypeRefs without
// mutating task.Spec. When no flavor or model mount is configured, it avoids
// allocating a DeepCopy on the hot path.
func (r *TrainTaskReconciler) resolveFlavor(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
) (flavorResolution, error) {
	var nsDefaults core.NamespaceDefaults
	if r.FlavorResolver != nil {
		if ndr, ok := r.FlavorResolver.(core.NamespaceDefaultsResolver); ok {
			var err error
			nsDefaults, err = ndr.ResolveNamespaceDefaults(ctx, task.Namespace, task.Labels)
			if err != nil {
				return flavorResolution{}, err
			}
		}
	}

	ref := strings.TrimSpace(task.Spec.InstanceTypeRef)
	usedDefault := false
	if ref == "" && nsDefaults.DefaultFlavorRef != "" &&
		(len(task.Spec.Roles) == 0 || anyRoleMissingFlavor(task.Spec.Roles)) {
		ref = nsDefaults.DefaultFlavorRef
		usedDefault = true
	}

	hasRoleRef := anyRoleHasFlavor(task.Spec.Roles)
	if ref == "" && !hasRoleRef {
		task.Status.InstanceType = ""
		task.Status.Resources = task.Spec.Resources.DeepCopy()
		task.Status.GPUType = task.Spec.GPUType
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionInstanceTypeReady)
		eff := task
		if len(task.Spec.ModelMounts) > 0 {
			eff = task.DeepCopy()
		}
		return flavorResolution{
			effective:         eff,
			namespaceDefaults: nsDefaults,
		}, nil
	}
	if r.FlavorResolver == nil {
		return flavorResolution{}, fmt.Errorf("flavor integration is disabled by operator configuration")
	}

	res := flavorResolution{
		namespaceDefaults: nsDefaults,
		usedDefaultFlavor: usedDefault,
	}

	if ref != "" {
		shape, err := r.FlavorResolver.Resolve(ctx, ref)
		if err != nil {
			return res, err
		}
		effective := render.ApplyFlavorShape(task, shape)
		effective.Spec.InstanceTypeRef = ref
		if err := render.ValidateFlavorRDMA(effective, &shape); err != nil {
			return res, err
		}
		res.effective = effective
		res.topFlavor = &shape
		task.Status.InstanceType = ref
		task.Status.Resources = effective.Spec.Resources.DeepCopy()
		task.Status.GPUType = effective.Spec.GPUType
	} else {
		res.effective = task.DeepCopy()
		task.Status.InstanceType = ""
		task.Status.Resources = task.Spec.Resources.DeepCopy()
		task.Status.GPUType = task.Spec.GPUType
	}

	roleFlavors, err := r.resolveRoleFlavors(ctx, task, res.effective, ref, res.topFlavor, usedDefault)
	if err != nil {
		return res, err
	}
	res.roleFlavors = roleFlavors

	msg := "InstanceType " + ref + " applied"
	if usedDefault {
		msg = "default InstanceType " + ref + " applied"
	} else if ref == "" {
		msg = "role InstanceTypes applied"
	}
	r.setCondition(task, ConditionInstanceTypeReady, metav1.ConditionTrue, "InstanceTypeResolved", msg)
	return res, nil
}

func (r *TrainTaskReconciler) resolveRoleFlavors(
	ctx context.Context,
	task, effective *trainingv1alpha1.TrainTask,
	topRef string,
	topFlavor *render.FlavorShape,
	usedDefault bool,
) (map[string]*render.FlavorShape, error) {
	var roleFlavors map[string]*render.FlavorShape
	for i := range effective.Spec.Roles {
		role := &effective.Spec.Roles[i]
		roleRef := strings.TrimSpace(task.Spec.Roles[i].InstanceTypeRef)
		var shape render.FlavorShape
		switch {
		case roleRef != "":
			var err error
			shape, err = r.FlavorResolver.Resolve(ctx, roleRef)
			if err != nil {
				return nil, err
			}
		case usedDefault && topFlavor != nil:
			roleRef = topRef
			shape = *topFlavor
			role.InstanceTypeRef = roleRef
		default:
			continue
		}
		if err := render.ValidateRoleFlavorRDMA(role.Name, roleRef, role.RDMA, &shape); err != nil {
			return nil, err
		}
		render.ApplyFlavorToRole(role, shape)
		if roleFlavors == nil {
			roleFlavors = make(map[string]*render.FlavorShape, len(effective.Spec.Roles))
		}
		shapeCopy := shape
		roleFlavors[role.Name] = &shapeCopy
	}
	return roleFlavors, nil
}

func (r *TrainTaskReconciler) markFlavorFailed(task *trainingv1alpha1.TrainTask, err error) {
	task.Status.Message = "Flavor unavailable: " + err.Error()
	r.setCondition(task, ConditionInstanceTypeReady, metav1.ConditionFalse,
		"InstanceTypeUnavailable", err.Error())
}

// resolveModelMounts resolves spec.modelMounts via the optional ModelMountResolver SPI
// and verifies zero mount-path conflicts against ALL other mount types.
func (r *TrainTaskReconciler) resolveModelMounts(
	ctx context.Context,
	task, effective *trainingv1alpha1.TrainTask,
) bool {
	if len(task.Spec.ModelMounts) == 0 {
		task.Status.ModelMounts = nil
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionModelMountsReady)
		return true
	}
	if r.ModelMountResolver == nil {
		return r.markModelMountsPending(task, "ModelHubDisabled",
			"model catalog integration is disabled by operator configuration")
	}

	taken := validation.CollectNonModelMountPaths(&effective.Spec)
	usedNames := make(map[string]bool, len(effective.Spec.Volumes)+len(task.Spec.ModelMounts))
	for i := range effective.Spec.Volumes {
		usedNames[effective.Spec.Volumes[i].Name] = true
	}
	resolved := make([]trainingv1alpha1.ResolvedModelMount, 0, len(task.Spec.ModelMounts))
	for i, mount := range task.Spec.ModelMounts {
		res, err := r.ModelMountResolver.Resolve(ctx, task.Namespace, mount)
		if err != nil {
			reason := "ModelCacheUnavailable"
			if typed, ok := err.(interface{ ConditionReason() string }); ok && typed.ConditionReason() != "" {
				reason = typed.ConditionReason()
			}
			return r.markModelMountsPending(task, reason, err.Error())
		}

		mountPath := strings.TrimSpace(mount.MountPath)
		if mountPath == "" {
			mountPath = defaultModelMountRoot + mount.ModelCache
		}
		if err := naming.ValidateMountPath(mountPath); err != nil {
			return r.markModelMountsPending(task, "InvalidMountPath",
				fmt.Sprintf("mountPath %q of ModelCache %s: %v", mountPath, mount.ModelCache, err))
		}
		cleaned := path.Clean(mountPath)
		if naming.PathOverlaps(cleaned, naming.PlatformShmPath) {
			return r.markModelMountsPending(task, "InvalidMountPath",
				fmt.Sprintf("mountPath %s of ModelCache %s overlaps the platform mount %s",
					cleaned, mount.ModelCache, naming.PlatformShmPath))
		}
		if other, clash := firstOverlap(cleaned, taken); clash {
			return r.markModelMountsPending(task, "MountPathConflict",
				fmt.Sprintf("mountPath %s of ModelCache %s overlaps %s", cleaned, mount.ModelCache, other))
		}
		taken = append(taken, cleaned)

		volName := uniqueModelVolumeName(usedNames, i, res.ModelCache)
		usedNames[volName] = true

		resolved = append(resolved, trainingv1alpha1.ResolvedModelMount{
			ModelCache: res.ModelCache,
			ClaimName:  res.ClaimName,
			MountPath:  cleaned,
			SubPath:    res.SubPath,
		})
		effective.Spec.Volumes = append(effective.Spec.Volumes, trainingv1alpha1.TrainTaskVolume{
			Name:      volName,
			MountPath: cleaned,
			SubPath:   res.SubPath,
			ReadOnly:  true,
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: res.ClaimName,
				ReadOnly:  true,
			},
		})
	}

	task.Status.ModelMounts = resolved
	r.setCondition(task, ConditionModelMountsReady, metav1.ConditionTrue,
		"ModelCachesBound", fmt.Sprintf("%d ModelCache mount(s) bound", len(resolved)))
	return true
}

func (r *TrainTaskReconciler) markModelMountsPending(task *trainingv1alpha1.TrainTask, reason, message string) bool {
	task.Status.ModelMounts = nil
	task.Status.Message = "Model cache unavailable: " + message
	r.setCondition(task, ConditionModelMountsReady, metav1.ConditionFalse, reason, message)
	return false
}

func firstOverlap(p string, taken []string) (string, bool) {
	for _, t := range taken {
		if naming.PathOverlaps(p, t) {
			return t, true
		}
	}
	return "", false
}

func uniqueModelVolumeName(used map[string]bool, idx int, cacheName string) string {
	base := naming.QualifiedName("model-"+strconv.Itoa(idx), cacheName)
	if !used[base] {
		return base
	}
	for n := 1; ; n++ {
		cand := naming.QualifiedName("model-"+strconv.Itoa(idx)+"-"+strconv.Itoa(n), cacheName)
		if !used[cand] {
			return cand
		}
	}
}

// tasksForFlavor wakes non-terminal TrainTasks referencing the changed flavor.
func (r *TrainTaskReconciler) tasksForFlavor(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.listActiveTasksByFlavor(ctx, obj.GetName())
}

// tasksForModelCache wakes non-terminal TrainTasks referencing the changed model cache.
func (r *TrainTaskReconciler) tasksForModelCache(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.listActiveTasksByModelCache(ctx, obj.GetNamespace(), obj.GetName())
}
