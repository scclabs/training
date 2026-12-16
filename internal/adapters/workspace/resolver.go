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
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/scclabs/training/internal/core"
)

// InstanceTypeGVK identifies the cluster-scoped workspace flavor resource.
var InstanceTypeGVK = schema.GroupVersionKind{
	Group: "workspace.scclabs.dev", Version: "v1alpha1", Kind: "InstanceType",
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes,verbs=get;list;watch

// Resolver reads cluster-scoped workspace.scclabs.dev/v1alpha1 InstanceType objects.
type Resolver struct {
	Client client.Reader
}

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
