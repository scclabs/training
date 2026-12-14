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
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

const (
	// ConditionInstanceTypeReady reports whether spec.instanceTypeRef resolved.
	ConditionInstanceTypeReady = "InstanceTypeReady"

	// InstanceTypeIndexField indexes TrainTask objects by spec.instanceTypeRef and role refs.
	InstanceTypeIndexField = "spec.instanceTypeRef"
)

// ExtractInstanceTypeRef returns all referenced InstanceType names for field indexing.
func ExtractInstanceTypeRef(rawObj client.Object) []string {
	task, ok := rawObj.(*trainjobv1alpha1.TrainTask)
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

func (r *TrainTaskReconciler) readInstanceTypeShape(ctx context.Context, ref string) (render.InstanceTypeShape, error) {
	if r.DisableWorkspaceIntegration {
		return render.InstanceTypeShape{}, fmt.Errorf("workspace InstanceType integration is disabled by operator configuration")
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(render.InstanceTypeGVK)
	err := r.Get(ctx, types.NamespacedName{Name: ref}, obj)
	if meta.IsNoMatchError(err) {
		return render.InstanceTypeShape{}, fmt.Errorf("InstanceType API (workspace.scclabs.dev/v1alpha1) is not installed; "+
			"install the workspace operator or clear spec.instanceTypeRef for %s", ref)
	}
	if err != nil {
		return render.InstanceTypeShape{}, fmt.Errorf("read InstanceType %s: %w", ref, err)
	}
	return render.ParseInstanceType(obj)
}

// resolveInstanceType resolves spec.instanceTypeRef (and per-role instanceTypeRefs)
// into an immutable effective copy of task without mutating task.Spec.
func (r *TrainTaskReconciler) resolveInstanceType(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
) (*trainjobv1alpha1.TrainTask, *render.InstanceTypeShape, map[string]*render.InstanceTypeShape, error) {
	ref := strings.TrimSpace(task.Spec.InstanceTypeRef)
	var topFlavor *render.InstanceTypeShape
	effective := task.DeepCopy()

	hasAnyRef := ref != ""
	if ref != "" {
		shape, err := r.readInstanceTypeShape(ctx, ref)
		if err != nil {
			return nil, nil, nil, err
		}
		if err := render.ValidateFlavorRDMA(task, &shape); err != nil {
			return nil, nil, nil, err
		}
		effective = render.ApplyInstanceTypeShape(task, shape)
		topFlavor = &shape
		task.Status.InstanceType = ref
		task.Status.Resources = effective.Spec.Resources.DeepCopy()
		task.Status.GPUType = effective.Spec.GPUType
	} else {
		task.Status.InstanceType = ""
		task.Status.Resources = task.Spec.Resources.DeepCopy()
		task.Status.GPUType = task.Spec.GPUType
	}

	var roleFlavors map[string]*render.InstanceTypeShape
	for i := range effective.Spec.Roles {
		role := &effective.Spec.Roles[i]
		roleRef := strings.TrimSpace(role.InstanceTypeRef)
		if roleRef == "" {
			continue
		}
		hasAnyRef = true
		shape, err := r.readInstanceTypeShape(ctx, roleRef)
		if err != nil {
			return nil, nil, nil, err
		}
		if err := render.ValidateRoleFlavorRDMA(role.Name, roleRef, role.RDMA, &shape); err != nil {
			return nil, nil, nil, err
		}
		render.ApplyInstanceTypeToRole(role, shape)
		if roleFlavors == nil {
			roleFlavors = make(map[string]*render.InstanceTypeShape, len(effective.Spec.Roles))
		}
		shapeCopy := shape
		roleFlavors[role.Name] = &shapeCopy
	}

	if hasAnyRef {
		msg := "InstanceType " + ref + " applied"
		if ref == "" {
			msg = "role InstanceTypes applied"
		}
		r.setCondition(task, ConditionInstanceTypeReady, metav1.ConditionTrue, "InstanceTypeResolved", msg)
	} else {
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionInstanceTypeReady)
	}
	return effective, topFlavor, roleFlavors, nil
}

// markInstanceTypeFailed records an unresolvable reference so the task stalls visibly.
func (r *TrainTaskReconciler) markInstanceTypeFailed(task *trainjobv1alpha1.TrainTask, err error) {
	task.Status.Message = "机型不可用：" + err.Error()
	r.setCondition(task, ConditionInstanceTypeReady, metav1.ConditionFalse,
		"InstanceTypeUnavailable", err.Error())
}

// tasksForInstanceType maps a flavor change to the TrainTasks referencing it.
func (r *TrainTaskReconciler) tasksForInstanceType(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &trainjobv1alpha1.TrainTaskList{}
	if r.UseFieldIndex {
		if err := r.List(ctx, list, client.MatchingFields{InstanceTypeIndexField: obj.GetName()}); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{
				NamespacedName: client.ObjectKeyFromObject(&list.Items[i]),
			})
		}
		return out
	}

	if err := r.List(ctx, list); err != nil {
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		task := &list.Items[i]
		matched := strings.TrimSpace(task.Spec.InstanceTypeRef) == obj.GetName()
		if !matched {
			for j := range task.Spec.Roles {
				if strings.TrimSpace(task.Spec.Roles[j].InstanceTypeRef) == obj.GetName() {
					matched = true
					break
				}
			}
		}
		if !matched {
			continue
		}
		out = append(out, reconcile.Request{
			NamespacedName: client.ObjectKeyFromObject(task),
		})
	}
	return out
}
