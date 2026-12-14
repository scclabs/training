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

// Package modelhub implements the optional core.ModelMountResolver adapter backed
// by namespaced modelhub.scclabs.dev/v1alpha1 ModelCache resources.
package modelhub

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/core"
	"github.com/scclabs/trainjob/pkg/naming"
)

// ModelCacheGVK identifies the namespaced ModelHub cache resource.
var ModelCacheGVK = schema.GroupVersionKind{
	Group: "modelhub.scclabs.dev", Version: "v1alpha1", Kind: "ModelCache",
}

// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=modelcaches,verbs=get;list;watch

// MountError carries a machine-readable condition reason alongside the error message.
type MountError struct {
	Reason  string
	Message string
}

func (e *MountError) Error() string { return e.Message }

// ConditionReason returns the structured condition reason for this mount failure.
func (e *MountError) ConditionReason() string { return e.Reason }

// Resolver resolves ModelCache objects into read-only PVC coordinates.
type Resolver struct {
	Client            client.Reader
	AllowedNamespaces []string
}

// Resolve reads ModelCache from taskNS (or allowlisted mount.Namespace) and verifies readiness.
func (r *Resolver) Resolve(
	ctx context.Context,
	taskNS string,
	mount trainjobv1alpha1.ModelMountSpec,
) (core.ResolvedModelMount, error) {
	if r == nil || r.Client == nil {
		return core.ResolvedModelMount{}, &MountError{
			Reason:  "ModelHubDisabled",
			Message: "modelhub integration is disabled by operator configuration",
		}
	}
	if err := naming.ValidateResourceName(mount.ModelCache); err != nil {
		return core.ResolvedModelMount{}, &MountError{Reason: "InvalidModelCache", Message: err.Error()}
	}
	ns := mount.Namespace
	if ns == "" {
		ns = taskNS
	} else {
		if err := naming.ValidateResourceName(ns); err != nil {
			return core.ResolvedModelMount{}, &MountError{Reason: "InvalidModelCache", Message: err.Error()}
		}
		if !r.isNamespaceAllowed(ns, taskNS) {
			return core.ResolvedModelMount{}, &MountError{
				Reason: "CrossNamespaceModelMountForbidden",
				Message: fmt.Sprintf("cross-namespace ModelCache reference %s/%s is not permitted from namespace %s",
					ns, mount.ModelCache, taskNS),
			}
		}
	}

	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(ModelCacheGVK)
	err := r.Client.Get(ctx, types.NamespacedName{Namespace: ns, Name: mount.ModelCache}, obj)
	if meta.IsNoMatchError(err) {
		return core.ResolvedModelMount{}, &MountError{
			Reason:  "ModelCacheUnavailable",
			Message: "modelhub.scclabs.dev/v1alpha1 is not installed; install ModelHub or drop spec.modelMounts",
		}
	}
	if err != nil {
		return core.ResolvedModelMount{}, &MountError{
			Reason:  "ModelCacheUnavailable",
			Message: fmt.Sprintf("read ModelCache %s/%s: %v", ns, mount.ModelCache, err),
		}
	}

	phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")
	claim, _, _ := unstructured.NestedString(obj.Object, "status", "mountSpec", "claimName")
	subPath, _, _ := unstructured.NestedString(obj.Object, "status", "mountSpec", "subPath")
	if claim == "" {
		// Only fall back to spec.sharedFilesystem.pvcName when phase is absent or ready.
		if isReadyOrEmptyPhase(phase) {
			claim, _, _ = unstructured.NestedString(obj.Object, "spec", "sharedFilesystem", "pvcName")
		}
	}
	if claim == "" {
		return core.ResolvedModelMount{}, &MountError{
			Reason:  "ModelCacheNotReady",
			Message: fmt.Sprintf("ModelCache %s/%s has no resolved PVC claim (phase %q)", ns, mount.ModelCache, phase),
		}
	}
	if err := naming.ValidateSubPath(subPath); err != nil {
		return core.ResolvedModelMount{}, &MountError{
			Reason:  "InvalidModelCacheMount",
			Message: fmt.Sprintf("ModelCache %s/%s has unsafe subPath: %v", ns, mount.ModelCache, err),
		}
	}
	return core.ResolvedModelMount{
		ModelCache: mount.ModelCache,
		ClaimName:  claim,
		SubPath:    subPath,
	}, nil
}

func isReadyOrEmptyPhase(phase string) bool {
	switch strings.ToLower(strings.TrimSpace(phase)) {
	case "", "ready", "bound", "available", "succeeded":
		return true
	default:
		return false
	}
}

func (r *Resolver) isNamespaceAllowed(ns, taskNS string) bool {
	if ns == "" || ns == taskNS {
		return true
	}
	return slices.Contains(r.AllowedNamespaces, "*") || slices.Contains(r.AllowedNamespaces, ns)
}

// SetupWatch attaches an unstructured ModelCache watch when the CRD is present.
func (r *Resolver) SetupWatch(
	mgr ctrl.Manager,
	b *builder.Builder,
	mapFn handler.MapFunc,
) *builder.Builder {
	if _, err := mgr.GetRESTMapper().RESTMapping(ModelCacheGVK.GroupKind()); err != nil {
		return b
	}
	mc := &unstructured.Unstructured{}
	mc.SetGroupVersionKind(ModelCacheGVK)
	return b.Watches(
		mc,
		handler.EnqueueRequestsFromMapFunc(mapFn),
		builder.WithPredicates(modelCacheEventPredicate()),
	)
}

func modelCacheEventPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldU, ok1 := e.ObjectOld.(*unstructured.Unstructured)
			newU, ok2 := e.ObjectNew.(*unstructured.Unstructured)
			if !ok1 || !ok2 {
				return true
			}
			if oldU.GetDeletionTimestamp().IsZero() != newU.GetDeletionTimestamp().IsZero() {
				return true
			}
			return modelCacheFingerprint(oldU) != modelCacheFingerprint(newU)
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

func modelCacheFingerprint(u *unstructured.Unstructured) string {
	phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
	claim, _, _ := unstructured.NestedString(u.Object, "status", "mountSpec", "claimName")
	subPath, _, _ := unstructured.NestedString(u.Object, "status", "mountSpec", "subPath")
	pvc, _, _ := unstructured.NestedString(u.Object, "spec", "sharedFilesystem", "pvcName")
	return strings.Join([]string{phase, claim, subPath, pvc}, "\x00")
}
