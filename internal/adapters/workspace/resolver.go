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

// Package workspace implements the optional core.FlavorResolver adapter backed
// by cluster-scoped workspace.scclabs.dev/v1alpha1 InstanceType resources.
package workspace

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/scclabs/training/internal/core"
)

const (
	// InstanceTypeLabel is the workspace workload label carrying an explicit InstanceType override.
	InstanceTypeLabel = "workspace.scclabs.dev/instance-type"

	workspaceGroup   = "workspace.scclabs.dev"
	workspaceVersion = "v1alpha1"
)

// InstanceTypeGVK identifies the cluster-scoped workspace flavor resource.
var InstanceTypeGVK = schema.GroupVersionKind{
	Group: workspaceGroup, Version: workspaceVersion, Kind: "InstanceType",
}

// WorkspaceGVK identifies the cluster-scoped workspace tenant resource.
var WorkspaceGVK = schema.GroupVersionKind{
	Group: workspaceGroup, Version: workspaceVersion, Kind: "Workspace",
}

// WorkspaceListGVK identifies the list kind for cluster-scoped Workspace resources.
var WorkspaceListGVK = schema.GroupVersionKind{
	Group: workspaceGroup, Version: workspaceVersion, Kind: "WorkspaceList",
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes;workspaces,verbs=get;list;watch

// Resolver reads cluster-scoped workspace.scclabs.dev/v1alpha1 InstanceType and
// Workspace objects without mutating user specs.
type Resolver struct {
	Client client.Reader
}

var (
	_ core.FlavorResolver            = (*Resolver)(nil)
	_ core.NamespaceDefaultsResolver = (*Resolver)(nil)
)

// Resolve fetches and parses the named InstanceType into a core.ComputeFlavor.
func (r *Resolver) Resolve(ctx context.Context, ref string) (core.ComputeFlavor, error) {
	if r == nil || r.Client == nil {
		return core.ComputeFlavor{}, fmt.Errorf("workspace InstanceType resolver is not configured")
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(InstanceTypeGVK)
	err := r.Client.Get(ctx, types.NamespacedName{Name: ref}, obj)
	if meta.IsNoMatchError(err) {
		return core.ComputeFlavor{}, fmt.Errorf(
			"InstanceType API (workspace.scclabs.dev/v1alpha1) is not installed; "+
				"install the workspace operator or clear spec.instanceTypeRef for %s", ref,
		)
	}
	if err != nil {
		return core.ComputeFlavor{}, fmt.Errorf("read InstanceType %s: %w", ref, err)
	}
	return ParseInstanceType(obj)
}

// SetupWatch attaches an unstructured InstanceType watch when the CRD is present.
func (r *Resolver) SetupWatch(
	mgr ctrl.Manager,
	b *builder.Builder,
	mapFn handler.MapFunc,
) *builder.Builder {
	if _, err := mgr.GetRESTMapper().RESTMapping(InstanceTypeGVK.GroupKind()); err != nil {
		return b
	}
	flavor := &unstructured.Unstructured{}
	flavor.SetGroupVersionKind(InstanceTypeGVK)
	return b.Watches(
		flavor,
		handler.EnqueueRequestsFromMapFunc(mapFn),
		builder.WithPredicates(predicate.GenerationChangedPredicate{}),
	)
}

// ResolveNamespaceDefaults reads namespace-level Workspace scheduling defaults
// (defaultInstanceType and queue-priority ownership) and honors an explicit
// workspace.scclabs.dev/instance-type workload label when present.
func (r *Resolver) ResolveNamespaceDefaults(
	ctx context.Context,
	namespace string,
	labels map[string]string,
) (core.NamespaceDefaults, error) {
	defaults := core.NamespaceDefaults{
		DefaultFlavorRef: strings.TrimSpace(labels[InstanceTypeLabel]),
	}
	ws, err := r.findWorkspaceForNamespace(ctx, namespace)
	if err != nil {
		return core.NamespaceDefaults{}, err
	}
	if ws != nil {
		wsDefaults := ParseWorkspaceDefaults(ws)
		defaults.QueuePriorityManaged = wsDefaults.QueuePriorityManaged
		if defaults.DefaultFlavorRef == "" {
			defaults.DefaultFlavorRef = wsDefaults.DefaultFlavorRef
		}
	}
	return defaults, nil
}

// SetupNamespaceDefaultsWatch attaches an unstructured Workspace watch when the
// CRD is present, waking active tasks in the managed namespace only when default
// instance type, managed-queue state, or target namespace changes.
func (r *Resolver) SetupNamespaceDefaultsWatch(
	mgr ctrl.Manager,
	b *builder.Builder,
	mapNamespaceFn func(ctx context.Context, namespace string) []reconcile.Request,
) *builder.Builder {
	if mapNamespaceFn == nil {
		return b
	}
	if _, err := mgr.GetRESTMapper().RESTMapping(WorkspaceGVK.GroupKind()); err != nil {
		return b
	}
	ws := &unstructured.Unstructured{}
	ws.SetGroupVersionKind(WorkspaceGVK)
	return b.Watches(
		ws,
		handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
			u, ok := obj.(*unstructured.Unstructured)
			if !ok {
				return nil
			}
			ns := workspaceTargetNamespace(u)
			if ns == "" {
				return nil
			}
			return mapNamespaceFn(ctx, ns)
		}),
		builder.WithPredicates(workspaceDefaultsPredicate()),
	)
}

func (r *Resolver) findWorkspaceForNamespace(ctx context.Context, namespace string) (*unstructured.Unstructured, error) {
	ns := strings.TrimSpace(namespace)
	if r == nil || r.Client == nil || ns == "" {
		return nil, nil
	}
	direct := &unstructured.Unstructured{}
	direct.SetGroupVersionKind(WorkspaceGVK)
	err := r.Client.Get(ctx, types.NamespacedName{Name: ns}, direct)
	switch {
	case err == nil:
		if workspaceTargetNamespace(direct) == ns {
			return direct, nil
		}
	case isWorkspaceAPIIgnorable(err):
		return nil, nil
	case !apierrors.IsNotFound(err):
		return nil, fmt.Errorf("read Workspace %s: %w", ns, err)
	}

	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(WorkspaceListGVK)
	if err := r.Client.List(ctx, list); err != nil {
		if isWorkspaceAPIIgnorable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("list Workspaces for namespace %s: %w", ns, err)
	}
	for i := range list.Items {
		item := &list.Items[i]
		if workspaceTargetNamespace(item) == ns {
			return item, nil
		}
	}
	return nil, nil
}

func isWorkspaceAPIIgnorable(err error) bool {
	return meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err) || apierrors.IsForbidden(err)
}

// ParseWorkspaceDefaults extracts scheduling defaults from a workspace.scclabs.dev/v1alpha1 Workspace.
func ParseWorkspaceDefaults(obj *unstructured.Unstructured) core.NamespaceDefaults {
	if obj == nil {
		return core.NamespaceDefaults{}
	}
	var out core.NamespaceDefaults
	compute, found, err := unstructured.NestedMap(obj.Object, "spec", "compute")
	if err == nil && found && compute != nil {
		out.QueuePriorityManaged = true
		if raw, ok := compute["defaultInstanceType"].(string); ok {
			out.DefaultFlavorRef = strings.TrimSpace(raw)
		}
	}
	if !out.QueuePriorityManaged {
		if queues, qFound, qErr := unstructured.NestedSlice(obj.Object, "status", "queues"); qErr == nil && qFound && len(queues) > 0 {
			out.QueuePriorityManaged = true
		}
	}
	return out
}

func workspaceTargetNamespace(obj *unstructured.Unstructured) string {
	if obj == nil {
		return ""
	}
	if ns, found, err := unstructured.NestedString(obj.Object, "status", "namespace"); err == nil && found && strings.TrimSpace(ns) != "" {
		return strings.TrimSpace(ns)
	}
	if ns, found, err := unstructured.NestedString(obj.Object, "spec", "namespace"); err == nil && found && strings.TrimSpace(ns) != "" {
		return strings.TrimSpace(ns)
	}
	return strings.TrimSpace(obj.GetName())
}

func workspaceDefaultsPredicate() predicate.Predicate {
	extract := func(obj client.Object) (string, core.NamespaceDefaults, bool) {
		u, ok := obj.(*unstructured.Unstructured)
		if !ok || u == nil {
			return "", core.NamespaceDefaults{}, false
		}
		return workspaceTargetNamespace(u), ParseWorkspaceDefaults(u), true
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			_, d, ok := extract(e.Object)
			return ok && (d.DefaultFlavorRef != "" || d.QueuePriorityManaged)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNS, oldD, ok1 := extract(e.ObjectOld)
			newNS, newD, ok2 := extract(e.ObjectNew)
			if !ok1 || !ok2 {
				return true
			}
			return oldNS != newNS || oldD != newD
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			_, d, ok := extract(e.Object)
			return ok && (d.DefaultFlavorRef != "" || d.QueuePriorityManaged)
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

type rawInstanceType struct {
	Spec *struct {
		CPU               *resource.Quantity `json:"cpu"`
		Memory            *resource.Quantity `json:"memory"`
		GPU               *int32             `json:"gpu"`
		GPUModel          string             `json:"gpuModel"`
		GPUResourceName   string             `json:"gpuResourceName"`
		AcceleratorVendor string             `json:"acceleratorVendor"`
		TopologyDomain    string             `json:"topologyDomain"`
		EphemeralStorage  *resource.Quantity `json:"ephemeralStorage"`
		RDMA              *struct {
			Mode        string              `json:"mode"`
			Resources   corev1.ResourceList `json:"resources"`
			Annotations map[string]string   `json:"annotations"`
			Env         map[string]string   `json:"env"`
		} `json:"rdma"`
		NodeSelector map[string]string   `json:"nodeSelector"`
		Tolerations  []corev1.Toleration `json:"tolerations"`
	} `json:"spec"`
}

// ParseInstanceType maps a workspace.scclabs.dev/v1alpha1 InstanceType object
// onto a project-agnostic core.ComputeFlavor.
func ParseInstanceType(obj *unstructured.Unstructured) (core.ComputeFlavor, error) {
	if obj == nil {
		return core.ComputeFlavor{}, fmt.Errorf("instanceType is required")
	}
	name := obj.GetName()

	var raw rawInstanceType
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &raw); err != nil {
		return core.ComputeFlavor{}, fmt.Errorf("InstanceType %s has invalid spec: %w", name, err)
	}
	if raw.Spec == nil {
		return core.ComputeFlavor{}, fmt.Errorf("InstanceType %s is missing spec", name)
	}
	if raw.Spec.CPU == nil || raw.Spec.CPU.Sign() <= 0 {
		return core.ComputeFlavor{}, fmt.Errorf("InstanceType %s requires positive spec.cpu", name)
	}
	if raw.Spec.Memory == nil || raw.Spec.Memory.Sign() <= 0 {
		return core.ComputeFlavor{}, fmt.Errorf("InstanceType %s requires positive spec.memory", name)
	}

	shape := core.ComputeFlavor{
		CPU:               raw.Spec.CPU.String(),
		Memory:            raw.Spec.Memory.String(),
		GPUModel:          raw.Spec.GPUModel,
		GPUResourceName:   strings.TrimSpace(raw.Spec.GPUResourceName),
		AcceleratorVendor: strings.ToLower(strings.TrimSpace(raw.Spec.AcceleratorVendor)),
		TopologyDomain:    strings.TrimSpace(raw.Spec.TopologyDomain),
	}
	if raw.Spec.GPU != nil {
		if *raw.Spec.GPU < 0 {
			return core.ComputeFlavor{}, fmt.Errorf("InstanceType %s has invalid spec.gpu %d", name, *raw.Spec.GPU)
		}
		shape.GPUs = *raw.Spec.GPU
	}
	if raw.Spec.EphemeralStorage != nil {
		if raw.Spec.EphemeralStorage.Sign() <= 0 {
			return core.ComputeFlavor{}, fmt.Errorf("InstanceType %s spec.ephemeralStorage must be greater than zero", name)
		}
		shape.EphemeralStorage = raw.Spec.EphemeralStorage.String()
	}
	if raw.Spec.RDMA != nil {
		mode := raw.Spec.RDMA.Mode
		if mode == "" {
			mode = core.RDMAModeHostNetwork
		}
		switch mode {
		case core.RDMAModeHostNetwork, core.RDMAModeMultus, core.RDMAModeIB:
		default:
			return core.ComputeFlavor{}, fmt.Errorf("InstanceType %s has unsupported spec.rdma.mode %q", name, mode)
		}
		if len(raw.Spec.RDMA.Resources) == 0 {
			return core.ComputeFlavor{}, fmt.Errorf("InstanceType %s spec.rdma.resources must be a non-empty map", name)
		}
		for k, qty := range raw.Spec.RDMA.Resources {
			if qty.Sign() <= 0 {
				return core.ComputeFlavor{}, fmt.Errorf("InstanceType %s spec.rdma.resources[%q] must be positive", name, k)
			}
		}
		shape.RDMA = &core.RDMAProfile{
			Mode:        mode,
			Resources:   raw.Spec.RDMA.Resources,
			Annotations: nonEmptyMap(raw.Spec.RDMA.Annotations),
			Env:         nonEmptyMap(raw.Spec.RDMA.Env),
		}
	}
	if len(raw.Spec.NodeSelector) > 0 {
		shape.NodeSelector = raw.Spec.NodeSelector
	}
	for _, tol := range raw.Spec.Tolerations {
		if strings.TrimSpace(tol.Key) == "" && tol.Operator != corev1.TolerationOpExists {
			continue
		}
		shape.Tolerations = append(shape.Tolerations, tol)
	}
	return shape, nil
}

func nonEmptyMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	return m
}
