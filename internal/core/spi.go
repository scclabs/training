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

// Package core defines the zero-external-dependency domain models and pluggable
// extension interfaces (SPI) used by the Training execution kernel.
package core

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

const (
	// RDMAModeHostNetwork injects RDMA resources and enables hostNetwork.
	RDMAModeHostNetwork = "HostNetwork"
	// RDMAModeMultus injects RDMA resources and Multus CNI pod annotations.
	RDMAModeMultus = "Multus"
	// RDMAModeIB injects RDMA resources only.
	RDMAModeIB = "IB"
)

// RDMAProfile describes multi-NIC RDMA resources and optional fabric tuning env vars.
type RDMAProfile struct {
	Mode        string
	Resources   corev1.ResourceList
	Annotations map[string]string
	Env         map[string]string
}

// ComputeFlavor is the project-agnostic compute shape resolved for a flavor reference.
type ComputeFlavor struct {
	CPU               string
	Memory            string
	GPUs              int32
	GPUModel          string
	GPUResourceName   string
	AcceleratorVendor string
	TopologyDomain    string
	EphemeralStorage  string
	RDMA              *RDMAProfile
	NodeSelector      map[string]string
	Tolerations       []corev1.Toleration
}

// ResolvedModelMount is the resolved PVC coordinate for an external model cache entry.
type ResolvedModelMount struct {
	ModelCache string
	ClaimName  string
	SubPath    string
}

// SuspectedNodeEvent captures a suspected node/fabric fault detected by the kernel.
type SuspectedNodeEvent struct {
	TaskNamespace string
	TaskName      string
	RunID         int32
	Round         int32
	NodeName      string
	Source        string
	Reason        string
	Evidence      string
}

// FlavorResolver optionally resolves spec.instanceTypeRef / role.instanceTypeRef
// from an external catalog without coupling the kernel to any third-party CRD.
type FlavorResolver interface {
	Resolve(ctx context.Context, ref string) (ComputeFlavor, error)
	SetupWatch(mgr ctrl.Manager, b *builder.Builder, mapFn handler.MapFunc) *builder.Builder
}

// NamespaceDefaults carries optional namespace-scoped scheduling defaults
// supplied by an external tenancy adapter without coupling the kernel to any
// third-party CRD.
type NamespaceDefaults struct {
	// DefaultFlavorRef names the fallback compute flavor when a TrainTask omits
	// spec.instanceTypeRef (or a role omits role.instanceTypeRef).
	DefaultFlavorRef string
	// QueuePriorityManaged reports that the namespace's tenancy admission layer
	// assigns and enforces Kueue WorkloadPriorityClass per queue, so the kernel
	// should omit default SpotPriorityClass/GuaranteedPriorityClass injection.
	QueuePriorityManaged bool
}

// NamespaceDefaultsResolver is an optional extension of FlavorResolver that
// supplies namespace-scoped flavor and queue-priority defaults and watches
// tenant configuration updates.
type NamespaceDefaultsResolver interface {
	ResolveNamespaceDefaults(ctx context.Context, namespace string, labels map[string]string) (NamespaceDefaults, error)
	SetupNamespaceDefaultsWatch(
		mgr ctrl.Manager,
		b *builder.Builder,
		mapNamespaceFn func(ctx context.Context, namespace string) []reconcile.Request,
	) *builder.Builder
}

// ModelMountResolver optionally resolves spec.modelMounts from an external model
// catalog into read-only PVC coordinates.
type ModelMountResolver interface {
	Resolve(ctx context.Context, taskNS string, mount trainingv1alpha1.ModelMountSpec) (ResolvedModelMount, error)
	SetupWatch(mgr ctrl.Manager, b *builder.Builder, mapFn handler.MapFunc) *builder.Builder
}

// FaultSink optionally forwards suspected node/fabric fault events to an external
// node health system. The default NoopFaultSink relies solely on K8s Events.
type FaultSink interface {
	ReportSuspectedNode(ctx context.Context, ev SuspectedNodeEvent) error
}

// NoopFaultSink is the zero-dependency default FaultSink.
type NoopFaultSink struct{}

// ReportSuspectedNode is a no-op because the core controller already emits
// standard Kubernetes Events and structured audit logs.
func (NoopFaultSink) ReportSuspectedNode(context.Context, SuspectedNodeEvent) error { return nil }
