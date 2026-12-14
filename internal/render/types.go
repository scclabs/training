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

// Package render turns a TrainTask into the Kubeflow Trainer v2 objects that run
// it: one namespaced TrainingRuntime per round, one TrainJob referencing it,
// optional per-task NetworkPolicy, and optional ClusterIP Services for exposed ports.
package render

import (
	"fmt"
	"maps"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/core"
	"github.com/scclabs/trainjob/pkg/naming"
	"github.com/scclabs/trainjob/pkg/validation"
)

const (
	// TrainerNodeLabel marks the replicated job whose pods receive PET_* variables.
	TrainerNodeLabel = "trainer.kubeflow.org/trainjob-ancestor-step"

	// TrainerNodeValue is the label value Trainer v2 attaches to single-role PyTorch worker pods.
	TrainerNodeValue = "trainer"

	appNameLabel      = "app.kubernetes.io/name"
	appNameValue      = "trainjob"
	appComponentLabel = "app.kubernetes.io/component"
	posixShell        = "/bin/sh"

	// NodeContainerName is the container name Trainer v2 renders for training pods.
	NodeContainerName = validation.ReservedContainerNode

	// PreflightContainerName is the init container executing pre-start environment checks.
	PreflightContainerName = validation.ReservedContainerPreflight

	// DefaultRoleName is the single-role ReplicatedJob name.
	DefaultRoleName = "node"

	// SharedMemoryVolumeName is the /dev/shm volume injected into every worker.
	SharedMemoryVolumeName = "dshm"

	// DefaultSharedMemoryRatio is the fraction of the memory limit used for /dev/shm.
	DefaultSharedMemoryRatio = 0.5

	// RDMAKey is the extended resource exposed by the RDMA device plugin.
	RDMAKey corev1.ResourceName = "rdma/hca"

	// GPUKey is the extended GPU resource name.
	GPUKey corev1.ResourceName = "nvidia.com/gpu"

	// GPULabel is the default node label carrying the GPU type.
	GPULabel = "nvidia.com/gpu.product"

	// HostnameLabel is the standard hostname label used for anti-affinity and exclusion.
	HostnameLabel = "kubernetes.io/hostname"

	// MASTERPort is the default torch rendezvous port.
	MASTERPort = "29500"

	// DebugHoldFlagPath is touched inside a worker container while holding on failure.
	DebugHoldFlagPath = "/tmp/.trainjob-debug-holding"

	// DebugReleaseFlagPath ends an active hold-on-failure loop early when touched.
	DebugReleaseFlagPath = "/tmp/.trainjob-debug-release"

	// DebugHoldAnnotation marks pods rendered with the debug hold-on-failure wrapper.
	DebugHoldAnnotation = "trainjob.scclabs.dev/debug-hold"

	// InstanceLabel groups all pods of one task across rounds.
	InstanceLabel = "app.kubernetes.io/instance"

	// TaskLabel identifies the owning TrainTask.
	TaskLabel = "trainjob.scclabs.dev/task"

	// RunIDLabel identifies the RunID of a round.
	RunIDLabel = "trainjob.scclabs.dev/run-id"

	// RoundLabel identifies the Round index within a run.
	RoundLabel = "trainjob.scclabs.dev/round"

	// RoleLabel identifies the role name of a worker pod.
	RoleLabel = "trainjob.scclabs.dev/role"

	// LabelInstanceType stamps the selected flavor onto rendered objects.
	LabelInstanceType = validation.LabelInstanceType

	// LabelCapacityType stamps Guaranteed or Spot onto rendered objects.
	LabelCapacityType = "trainjob.scclabs.dev/capacity-type"

	// ManagedByLabel identifies objects created by the TrainJob controller.
	ManagedByLabel = "trainjob.scclabs.dev/managed-by"

	// ManagedByValue is the label value on controller-managed objects.
	ManagedByValue = "trainjob-controller"

	// QueueNameLabel is the label Kueue reads to place a workload in a LocalQueue.
	QueueNameLabel = validation.QueueNameLabel

	// KueueWorkloadPriorityClassLabel selects a Kueue WorkloadPriorityClass.
	KueueWorkloadPriorityClassLabel = "kueue.x-k8s.io/workload-priority-class"

	// NoQueue opts a single task out of Kueue queueing even when --default-queue-name is configured.
	NoQueue = validation.NoQueue

	// KueuePrefix matches Kueue labels and annotations propagated to child objects.
	KueuePrefix = validation.KueuePrefix

	// KueueRequiredTopologyAnnotation requests strict TAS placement within one domain.
	KueueRequiredTopologyAnnotation = "kueue.x-k8s.io/podset-required-topology"
	// KueuePreferredTopologyAnnotation requests soft TAS placement within one domain.
	KueuePreferredTopologyAnnotation = "kueue.x-k8s.io/podset-preferred-topology"
	// KueueUnconstrainedTopologyAnnotation explicitly opts out of TAS constraints.
	KueueUnconstrainedTopologyAnnotation = "kueue.x-k8s.io/podset-unconstrained-topology"

	// DefaultCheckpointGraceSeconds is the default graceful shutdown window when
	// spec.checkpoint is configured and terminationGracePeriodSeconds is unset.
	DefaultCheckpointGraceSeconds int64 = 120

	// DefaultPreflightTimeoutSeconds caps preflight checks when unset.
	DefaultPreflightTimeoutSeconds int32 = 120

	// RDMAModeHostNetwork re-exports core.RDMAModeHostNetwork for render callers.
	RDMAModeHostNetwork = core.RDMAModeHostNetwork
	// RDMAModeMultus re-exports core.RDMAModeMultus for render callers.
	RDMAModeMultus = core.RDMAModeMultus
	// RDMAModeIB re-exports core.RDMAModeIB for render callers.
	RDMAModeIB = core.RDMAModeIB
)

// FlavorShape is an alias for core.ComputeFlavor.
type FlavorShape = core.ComputeFlavor

// RDMAProfile is an alias for core.RDMAProfile.
type RDMAProfile = core.RDMAProfile

// Options carries operator-wide defaults injected into every rendered worker.
type Options struct {
	GPULabel                      string
	GPUResourceName               string
	GPUTolerationKeys             []string
	SpotTolerationKeys            []string
	SpotPriorityClass             string
	GuaranteedPriorityClass       string
	SharedMemoryRatio             float64
	ServiceAccountName            string
	AllowCustomServiceAccount     bool
	DefaultQueueName              string
	EnforceDefaultQueue           bool
	RDMAResourceName              string
	RDMAPerWorker                 int32
	DatasetCSIDriver              string
	DefaultMasterPort             int32
	DefaultCheckpointGraceSeconds int64
	DisallowHostNetwork           bool
	RelaxedWorkerSecurity         bool
	PassthroughLabelPrefixes      []string
	ExposedPortIngressNamespaces  []string
}

// IsAllowedKueueLabel reports whether label key k may be supplied by users.
func IsAllowedKueueLabel(k string) bool { return validation.IsAllowedKueueLabel(k) }

// IsAllowedKueueAnnotation reports whether annotation key k may be supplied by users.
func IsAllowedKueueAnnotation(k string) bool { return validation.IsAllowedKueueAnnotation(k) }

// IsAllowedPassthroughLabel reports whether label key k may be forwarded to child objects.
func IsAllowedPassthroughLabel(k string, prefixes []string) bool {
	if strings.HasPrefix(k, KueuePrefix) {
		return IsAllowedKueueLabel(k)
	}
	if strings.HasPrefix(k, "trainjob.scclabs.dev/") {
		return false
	}
	for _, p := range prefixes {
		if p != "" && strings.HasPrefix(k, p) {
			return true
		}
	}
	return false
}

// QueueName returns the Kueue LocalQueue a task is queued through, or "" when
// queueing is disabled for it. Priority: metadata.labels["kueue.x-k8s.io/queue-name"]
// ("none" opts out unless EnforceDefaultQueue is set) > operator defaultQueueName.
func QueueName(task *trainjobv1alpha1.TrainTask, opts Options) string {
	defaultQueue := opts.DefaultQueueName
	if defaultQueue == NoQueue {
		defaultQueue = ""
	}
	if task != nil {
		if labelQueue := strings.TrimSpace(task.Labels[QueueNameLabel]); labelQueue != "" {
			if labelQueue == NoQueue {
				if opts.EnforceDefaultQueue && defaultQueue != "" {
					return defaultQueue
				}
				return ""
			}
			return labelQueue
		}
	}
	return defaultQueue
}

// Round carries the values that vary per attempt.
type Round struct {
	RunID            int32
	Round            int32
	RestartCount     int32
	EffectiveWorkers int32
	ExcludedNodes    []string
	Flavor           *FlavorShape
	RoleFlavors      map[string]*FlavorShape
}

// Names returns the name shared by the TrainingRuntime and TrainJob of a round.
func Names(taskName string, r Round) string {
	suffix := fmt.Sprintf("r%d-%d", r.RunID, r.Round)
	full := taskName + "-" + suffix
	if len(full) <= naming.MaxDNSLabelLen {
		return full
	}
	return naming.QualifiedName(taskName, suffix)
}

// MasterAddr is the rendezvous address of worker 0 for a single-role TrainJob.
func MasterAddr(trainJobName string) string {
	return RoleHostAddr(trainJobName, DefaultRoleName, 0)
}

// RoleHostAddr returns the deterministic JobSet headless DNS address for role index i.
func RoleHostAddr(trainJobName, roleName string, index int32) string {
	return fmt.Sprintf("%s-%s-0-%d.%s", trainJobName, roleName, index, trainJobName)
}

// MasterPort returns the effective rendezvous port for a task.
func MasterPort(spec *trainjobv1alpha1.TrainTaskSpec, opts Options) string {
	if spec.MasterPort != nil && *spec.MasterPort > 0 {
		return strconv.Itoa(int(*spec.MasterPort))
	}
	if opts.DefaultMasterPort > 0 {
		return strconv.Itoa(int(opts.DefaultMasterPort))
	}
	return MASTERPort
}

// EffectiveWorkers resolves the active worker count for a single-role task.
func EffectiveWorkers(task *trainjobv1alpha1.TrainTask, r Round) int32 {
	if r.EffectiveWorkers > 0 {
		return r.EffectiveWorkers
	}
	if task == nil {
		return 1
	}
	if task.Spec.Elastic != nil && task.Spec.Elastic.MaxWorkers > 0 {
		return task.Spec.Elastic.MaxWorkers
	}
	if task.Spec.Workers > 0 {
		return task.Spec.Workers
	}
	return 1
}

// RDMAEnabled reports whether a standalone (no-flavor) spec enables RDMA.
func RDMAEnabled(spec *trainjobv1alpha1.TrainTaskSpec) bool {
	if spec.RDMA != nil {
		return *spec.RDMA
	}
	return spec.DesiredTotalWorkers() > 1 && spec.Resources.GPUsPerWorker >= 8
}

// RDMAEnabledForTask reports whether RDMA should be wired into worker pods using
// a single clear precedence: explicit spec.rdma > flavor.RDMA capability > auto heuristic.
func RDMAEnabledForTask(task *trainjobv1alpha1.TrainTask, r Round) bool {
	if task == nil {
		return false
	}
	return rdmaEnabledFor(task.Spec.RDMA, r.Flavor, EffectiveWorkers(task, r), task.Spec.Resources.GPUsPerWorker)
}

func rdmaEnabledFor(explicit *bool, flavor *FlavorShape, totalWorkers, gpusPerWorker int32) bool {
	if explicit != nil {
		return *explicit
	}
	if flavor != nil {
		return flavor.RDMA != nil
	}
	return totalWorkers > 1 && gpusPerWorker >= 8
}

// ValidateFlavorRDMA verifies that an RDMA request on a flavor-backed task is compatible.
func ValidateFlavorRDMA(task *trainjobv1alpha1.TrainTask, flavor *FlavorShape) error {
	if task == nil || flavor == nil {
		return nil
	}
	if task.Spec.RDMA != nil && *task.Spec.RDMA && flavor.RDMA == nil {
		return fmt.Errorf("flavor %q does not support RDMA; only RDMA-capable flavors may enable RDMA", task.Spec.InstanceTypeRef)
	}
	return nil
}

// ValidateRoleFlavorRDMA verifies a role's explicit RDMA flag against its resolved flavor.
func ValidateRoleFlavorRDMA(roleName, ref string, explicit *bool, flavor *FlavorShape) error {
	if flavor == nil {
		return nil
	}
	if explicit != nil && *explicit && flavor.RDMA == nil {
		return fmt.Errorf("role %q flavor %q does not support RDMA", roleName, ref)
	}
	return nil
}

// ApplyFlavorShape returns a deep copy of task with the flavor applied
// to its worker compute shape and scheduling fields. The input task is never mutated.
func ApplyFlavorShape(task *trainjobv1alpha1.TrainTask, shape FlavorShape) *trainjobv1alpha1.TrainTask {
	out := task.DeepCopy()
	applyShapeToResources(&out.Spec.Resources, shape)
	out.Spec.GPUType = shape.GPUModel
	out.Spec.NodeSelector = mergeNodeSelectors(shape.NodeSelector, out.Spec.NodeSelector)
	out.Spec.Tolerations = mergeTolerations(shape.Tolerations, out.Spec.Tolerations)
	return out
}

// ApplyFlavorToRole mutates a cloned RoleSpec in memory with the resolved flavor shape.
func ApplyFlavorToRole(role *trainjobv1alpha1.RoleSpec, shape FlavorShape) {
	if role.Resources == nil {
		role.Resources = &trainjobv1alpha1.WorkerResources{}
	}
	applyShapeToResources(role.Resources, shape)
	role.GPUType = shape.GPUModel
	role.NodeSelector = mergeNodeSelectors(shape.NodeSelector, role.NodeSelector)
	role.Tolerations = mergeTolerations(shape.Tolerations, role.Tolerations)
}

func applyShapeToResources(res *trainjobv1alpha1.WorkerResources, shape FlavorShape) {
	if shape.CPU != "" {
		res.CPU = shape.CPU
	}
	if shape.Memory != "" {
		res.Memory = shape.Memory
	}
	res.GPUsPerWorker = shape.GPUs
}

func mergeNodeSelectors(base, override map[string]string) map[string]string {
	if len(base) == 0 {
		return override
	}
	merged := make(map[string]string, len(base)+len(override))
	maps.Copy(merged, base)
	maps.Copy(merged, override)
	return merged
}

func mergeTolerations(base, existing []corev1.Toleration) []corev1.Toleration {
	if len(base) == 0 {
		return existing
	}
	var toPrepend []corev1.Toleration
	for i := range base {
		tol := &base[i]
		if !containsToleration(existing, tol) {
			toPrepend = append(toPrepend, *tol.DeepCopy())
		}
	}
	if len(toPrepend) == 0 {
		return existing
	}
	return append(toPrepend, existing...)
}

func containsToleration(existing []corev1.Toleration, want *corev1.Toleration) bool {
	for i := range existing {
		got := &existing[i]
		if got.Key == want.Key && got.Operator == want.Operator &&
			got.Value == want.Value && got.Effect == want.Effect {
			return true
		}
	}
	return false
}

// ObjectLabels are applied to every object the operator creates for a task.
func ObjectLabels(taskName string, r Round) map[string]string {
	return map[string]string{
		appNameLabel:      appNameValue,
		appComponentLabel: "training",
		InstanceLabel:     taskName,
		TaskLabel:         taskName,
		RunIDLabel:        strconv.Itoa(int(r.RunID)),
		RoundLabel:        strconv.Itoa(int(r.Round)),
		ManagedByLabel:    ManagedByValue,
	}
}

// PropagateChildMetadata extracts allowlisted Kueue and passthrough labels and
// annotations from a parent TrainTaskGroup onto child TrainTasks.
func PropagateChildMetadata(
	meta *metav1.ObjectMeta,
	baseLabels map[string]string,
	passthroughPrefixes ...string,
) (map[string]string, map[string]string) {
	labels := make(map[string]string, len(baseLabels)+4)
	maps.Copy(labels, baseLabels)
	var annotations map[string]string
	if meta != nil {
		for k, v := range meta.Labels {
			if IsAllowedPassthroughLabel(k, passthroughPrefixes) {
				labels[k] = v
			}
		}
		for k, v := range meta.Annotations {
			if IsAllowedKueueAnnotation(k) {
				if annotations == nil {
					annotations = map[string]string{}
				}
				annotations[k] = v
			}
		}
	}
	return labels, annotations
}
