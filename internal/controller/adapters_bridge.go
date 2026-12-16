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
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

const (
	// InstanceTypeIndexField indexes TrainTask objects by spec.instanceTypeRef and role refs.
	InstanceTypeIndexField = "spec.instanceTypeRef"

	defaultModelMountRoot = "/models/"
)

// ExtractInstanceTypeRef returns all referenced flavor names for field indexing.
func ExtractInstanceTypeRef(rawObj client.Object) []string {
	task, ok := rawObj.(*trainingv1alpha1.TrainTask)
	if !ok {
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

func taskUsesAnyFlavorOrModel(task *trainingv1alpha1.TrainTask) (hasFlavor, hasModel bool) {
	if strings.TrimSpace(task.Spec.InstanceTypeRef) != "" {
		hasFlavor = true
	} else {
		for i := range task.Spec.Roles {
			if strings.TrimSpace(task.Spec.Roles[i].InstanceTypeRef) != "" {
				hasFlavor = true
				break
			}
		}
	}
	hasModel = len(task.Spec.ModelMounts) > 0
	return hasFlavor, hasModel
}

// resolveFlavor resolves spec.instanceTypeRef (and per-role instanceTypeRefs) via
// the optional FlavorResolver SPI without mutating task.Spec. When no flavor or
// model mount is configured, it avoids allocating a DeepCopy on the hot path.
func (r *TrainTaskReconciler) resolveFlavor(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
) (*trainingv1alpha1.TrainTask, *render.FlavorShape, map[string]*render.FlavorShape, error) {
	hasFlavor, hasModel := taskUsesAnyFlavorOrModel(task)
	if !hasFlavor {
		task.Status.InstanceType = ""
		task.Status.Resources = task.Spec.Resources.DeepCopy()
		task.Status.GPUType = task.Spec.GPUType
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionInstanceTypeReady)
		if !hasModel {
			return task, nil, nil, nil
		}
		return task.DeepCopy(), nil, nil, nil
	}
	if r.FlavorResolver == nil {
		return nil, nil, nil, fmt.Errorf("flavor integration is disabled by operator configuration")
	}

	ref := strings.TrimSpace(task.Spec.InstanceTypeRef)
	var topFlavor *render.FlavorShape
	effective := task.DeepCopy()

	if ref != "" {
		shape, err := r.FlavorResolver.Resolve(ctx, ref)
		if err != nil {
			return nil, nil, nil, err
		}
		if err := render.ValidateFlavorRDMA(task, &shape); err != nil {
			return nil, nil, nil, err
		}
		effective = render.ApplyFlavorShape(task, shape)
		topFlavor = &shape
		task.Status.InstanceType = ref
		task.Status.Resources = effective.Spec.Resources.DeepCopy()
		task.Status.GPUType = effective.Spec.GPUType
	} else {
		task.Status.InstanceType = ""
		task.Status.Resources = task.Spec.Resources.DeepCopy()
		task.Status.GPUType = task.Spec.GPUType
	}

	var roleFlavors map[string]*render.FlavorShape
	for i := range effective.Spec.Roles {
		role := &effective.Spec.Roles[i]
		roleRef := strings.TrimSpace(role.InstanceTypeRef)
		if roleRef == "" {
			continue
		}
		shape, err := r.FlavorResolver.Resolve(ctx, roleRef)
		if err != nil {
			return nil, nil, nil, err
		}
		if err := render.ValidateRoleFlavorRDMA(role.Name, roleRef, role.RDMA, &shape); err != nil {
			return nil, nil, nil, err
		}
		render.ApplyFlavorToRole(role, shape)
		if roleFlavors == nil {
			roleFlavors = make(map[string]*render.FlavorShape, len(effective.Spec.Roles))
		}
		shapeCopy := shape
		roleFlavors[role.Name] = &shapeCopy
	}

	msg := "InstanceType " + ref + " applied"
	if ref == "" {
		msg = "role InstanceTypes applied"
	}
	r.setCondition(task, ConditionInstanceTypeReady, metav1.ConditionTrue, "InstanceTypeResolved", msg)
	return effective, topFlavor, roleFlavors, nil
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
	resolved := make([]trainingv1alpha1.ResolvedModelMount, 0, len(task.Spec.ModelMounts))
	for _, mount := range task.Spec.ModelMounts {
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

		resolved = append(resolved, trainingv1alpha1.ResolvedModelMount{
			ModelCache: res.ModelCache,
			ClaimName:  res.ClaimName,
			MountPath:  cleaned,
			SubPath:    res.SubPath,
		})
		effective.Spec.SharedStorage = append(effective.Spec.SharedStorage, trainingv1alpha1.StorageMount{
			ClaimName: res.ClaimName,
			MountPath: cleaned,
			ReadOnly:  true,
			SubPath:   res.SubPath,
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

// tasksForFlavor wakes non-terminal TrainTasks referencing the changed flavor.
func (r *TrainTaskReconciler) tasksForFlavor(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.listActiveTasksByFlavor(ctx, obj.GetName())
}

// tasksForModelCache wakes non-terminal TrainTasks referencing the changed model cache.
func (r *TrainTaskReconciler) tasksForModelCache(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.listActiveTasksByModelCache(ctx, obj.GetNamespace(), obj.GetName())
}
