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
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/naming"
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
	NodeContainerName = "node"

	// PreflightContainerName is the init container executing pre-start environment checks.
	PreflightContainerName = "trainjob-preflight"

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

	// DefaultDatasetCSIDriver is used for spec.datasetMounts[].uri when no custom driver is configured.
	DefaultDatasetCSIDriver = "csi.s3.scclabs.dev"

	// DebugHoldFlagPath is touched inside a worker container while holding on failure.
	DebugHoldFlagPath = "/tmp/.trainjob-debug-holding"

	// DebugReleaseFlagPath ends an active hold-on-failure loop early when touched.
	DebugReleaseFlagPath = "/tmp/.trainjob-debug-release"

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

	// LabelInstanceType stamps the selected InstanceType onto rendered objects.
	LabelInstanceType = "trainjob.scclabs.dev/instance-type"

	// LabelCapacityType stamps Guaranteed or Spot onto rendered objects.
	LabelCapacityType = "trainjob.scclabs.dev/capacity-type"

	// ManagedByLabel identifies objects created by the TrainJob controller.
	ManagedByLabel = "trainjob.scclabs.dev/managed-by"

	// ManagedByValue is the label value on controller-managed objects.
	ManagedByValue = "trainjob-controller"

	// QueueNameLabel is the label Kueue reads to place a workload in a LocalQueue.
	QueueNameLabel = "kueue.x-k8s.io/queue-name"

	// KueueWorkloadPriorityClassLabel selects a Kueue WorkloadPriorityClass.
	KueueWorkloadPriorityClassLabel = "kueue.x-k8s.io/workload-priority-class"

	// NoQueue opts a single task out of Kueue queueing even when --default-queue-name is configured.
	NoQueue = "none"

	// KueuePrefix matches Kueue labels and annotations propagated to child objects.
	KueuePrefix = "kueue.x-k8s.io/"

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
)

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
}

var (
	allowedKueueLabels = map[string]bool{
		QueueNameLabel:                  true,
		"kueue.x-k8s.io/priority-class": true,
		"kueue.x-k8s.io/priority":       true,
		KueueWorkloadPriorityClassLabel: true,
	}
	allowedKueueAnnotations = map[string]bool{
		"kueue.x-k8s.io/priority":              true,
		KueueWorkloadPriorityClassLabel:        true,
		"kueue.x-k8s.io/max-exec-time-seconds": true,
		KueueRequiredTopologyAnnotation:        true,
		KueuePreferredTopologyAnnotation:       true,
		KueueUnconstrainedTopologyAnnotation:   true,
	}
)

// IsAllowedKueueLabel reports whether label key k may be supplied by users.
func IsAllowedKueueLabel(k string) bool { return allowedKueueLabels[k] }

// IsAllowedKueueAnnotation reports whether annotation key k may be supplied by users.
func IsAllowedKueueAnnotation(k string) bool { return allowedKueueAnnotations[k] }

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
	Flavor           *InstanceTypeShape
	RoleFlavors      map[string]*InstanceTypeShape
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

// RDMAEnabled reports whether a standalone (no-InstanceType) spec enables RDMA.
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

func rdmaEnabledFor(explicit *bool, flavor *InstanceTypeShape, totalWorkers, gpusPerWorker int32) bool {
	if explicit != nil {
		return *explicit
	}
	if flavor != nil {
		return flavor.RDMA != nil
	}
	return totalWorkers > 1 && gpusPerWorker >= 8
}

// ValidateFlavorRDMA verifies that an RDMA request on an InstanceType-backed
// task or role is compatible with the flavor's RDMA capability.
func ValidateFlavorRDMA(task *trainjobv1alpha1.TrainTask, flavor *InstanceTypeShape) error {
	if task == nil || flavor == nil {
		return nil
	}
	if task.Spec.RDMA != nil && *task.Spec.RDMA && flavor.RDMA == nil {
		return fmt.Errorf("InstanceType %q does not support RDMA; only RDMA-capable flavors may enable RDMA", task.Spec.InstanceTypeRef)
	}
	return nil
}

// ValidateRoleFlavorRDMA verifies a role's explicit RDMA flag against its resolved flavor.
func ValidateRoleFlavorRDMA(roleName, ref string, explicit *bool, flavor *InstanceTypeShape) error {
	if flavor == nil {
		return nil
	}
	if explicit != nil && *explicit && flavor.RDMA == nil {
		return fmt.Errorf("role %q InstanceType %q does not support RDMA", roleName, ref)
	}
	return nil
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
func PropagateChildMetadata(meta *metav1.ObjectMeta, baseLabels map[string]string, passthroughPrefixes ...string) (map[string]string, map[string]string) {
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

type resolvedRole struct {
	name            string
	replicas        int32
	image           string
	command         []string
	resources       trainjobv1alpha1.WorkerResources
	gpuType         string
	instanceTypeRef string
	rdma            *bool
	ports           []trainjobv1alpha1.ContainerPortSpec
	env             []corev1.EnvVar
	nodeSelector    map[string]string
	tolerations     []corev1.Toleration
	flavor          *InstanceTypeShape
	isLeader        bool
}

func resolveRoles(task *trainjobv1alpha1.TrainTask, r Round) []resolvedRole {
	if len(task.Spec.Roles) == 0 {
		effWorkers := EffectiveWorkers(task, r)
		return []resolvedRole{{
			name:            DefaultRoleName,
			replicas:        effWorkers,
			image:           task.Spec.Image,
			command:         task.Spec.Command,
			resources:       task.Spec.Resources,
			gpuType:         task.Spec.GPUType,
			instanceTypeRef: task.Spec.InstanceTypeRef,
			rdma:            task.Spec.RDMA,
			ports:           task.Spec.Ports,
			env:             task.Spec.Env,
			nodeSelector:    task.Spec.NodeSelector,
			tolerations:     task.Spec.Tolerations,
			flavor:          r.Flavor,
			isLeader:        true,
		}}
	}

	out := make([]resolvedRole, 0, len(task.Spec.Roles))
	for i := range task.Spec.Roles {
		src := &task.Spec.Roles[i]
		rr := resolvedRole{
			name:            src.Name,
			replicas:        max(src.Replicas, 1),
			image:           src.Image,
			command:         src.Command,
			resources:       task.Spec.Resources,
			gpuType:         src.GPUType,
			instanceTypeRef: src.InstanceTypeRef,
			rdma:            src.RDMA,
			ports:           src.Ports,
			env:             mergeEnv(task.Spec.Env, src.Env),
			nodeSelector:    mergeNodeSelectors(task.Spec.NodeSelector, src.NodeSelector),
			tolerations:     mergeTolerations(task.Spec.Tolerations, src.Tolerations),
			flavor:          r.Flavor,
			isLeader:        i == 0,
		}
		if rr.image == "" {
			rr.image = task.Spec.Image
		}
		if len(rr.command) == 0 {
			rr.command = task.Spec.Command
		}
		if src.Resources != nil {
			rr.resources = *src.Resources
		}
		if rr.gpuType == "" {
			rr.gpuType = task.Spec.GPUType
		}
		if rr.instanceTypeRef == "" {
			rr.instanceTypeRef = task.Spec.InstanceTypeRef
		}
		if rr.rdma == nil {
			rr.rdma = task.Spec.RDMA
		}
		if r.RoleFlavors != nil {
			if f, ok := r.RoleFlavors[src.Name]; ok && f != nil {
				rr.flavor = f
			}
		}
		out = append(out, rr)
	}
	return out
}

func useTorchMLPolicy(task *trainjobv1alpha1.TrainTask) bool {
	return len(task.Spec.Roles) == 0 && task.Spec.EffectiveFramework() == trainjobv1alpha1.FrameworkPyTorch
}

// TotalGPUsForRound sums exact GPUs across all roles for metering.
func TotalGPUsForRound(task *trainjobv1alpha1.TrainTask, r Round) int32 {
	var total int32
	for _, rr := range resolveRoles(task, r) {
		gpus := rr.resources.GPUsPerWorker
		if rr.flavor != nil {
			gpus = rr.flavor.GPUs
		}
		total += rr.replicas * gpus
	}
	return total
}

// TotalWorkersForRound sums exact worker pods across all roles.
func TotalWorkersForRound(task *trainjobv1alpha1.TrainTask, r Round) int32 {
	var total int32
	for _, rr := range resolveRoles(task, r) {
		total += rr.replicas
	}
	return total
}

// TrainingRuntime renders the per-round runtime that fully describes all workers/roles.
func TrainingRuntime(task *trainjobv1alpha1.TrainTask, r Round, opts Options) *trainerv1alpha1.TrainingRuntime {
	name := Names(task.Name, r)
	roles := resolveRoles(task, r)
	totalWorkers := int32(0)
	for _, rr := range roles {
		totalWorkers += rr.replicas
	}

	runtimeLabels := propagatedLabels(task, ObjectLabels(task.Name, r), opts)
	basePodAnnotations := propagatedAnnotations(task)
	queueEnabled := QueueName(task, opts) != ""

	replicatedJobs := make([]jobsetv1alpha2.ReplicatedJob, 0, len(roles))
	targetSuccessJobs := make([]string, 0, len(roles))
	torchSingle := useTorchMLPolicy(task)

	for _, rr := range roles {
		podLabels := propagatedLabels(task, ObjectLabels(task.Name, r), opts)
		podLabels[RoleLabel] = rr.name
		if torchSingle {
			podLabels[TrainerNodeLabel] = TrainerNodeValue
		}
		if rr.instanceTypeRef != "" {
			podLabels[LabelInstanceType] = rr.instanceTypeRef
		}

		podAnnotations := maps.Clone(basePodAnnotations)
		rdmaOn := rdmaEnabledFor(rr.rdma, rr.flavor, totalWorkers, rr.resources.GPUsPerWorker)
		if rdmaOn && rr.flavor != nil && rr.flavor.RDMA != nil &&
			rr.flavor.RDMA.Mode == RDMAModeMultus && len(rr.flavor.RDMA.Annotations) > 0 {
			if podAnnotations == nil {
				podAnnotations = map[string]string{}
			}
			for k, v := range rr.flavor.RDMA.Annotations {
				if _, exists := podAnnotations[k]; !exists {
					podAnnotations[k] = v
				}
			}
		}
		if queueEnabled {
			if topoKey, required := effectiveTopology(task, rr.flavor); topoKey != "" {
				if podAnnotations == nil {
					podAnnotations = map[string]string{}
				}
				annKey := KueuePreferredTopologyAnnotation
				if required {
					annKey = KueueRequiredTopologyAnnotation
				}
				if _, exists := podAnnotations[annKey]; !exists {
					podAnnotations[annKey] = topoKey
				}
			}
		}

		jobSpec := batchv1.JobSpec{
			BackoffLimit: new(int32(0)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      podLabels,
					Annotations: podAnnotations,
				},
				Spec: rolePodSpec(task, r, rr, roles, totalWorkers, opts),
			},
		}
		if !torchSingle {
			completions := rr.replicas
			parallelism := rr.replicas
			mode := batchv1.IndexedCompletion
			jobSpec.Completions = &completions
			jobSpec.Parallelism = &parallelism
			jobSpec.CompletionMode = &mode
		}

		replicatedJobs = append(replicatedJobs, jobsetv1alpha2.ReplicatedJob{
			Name:      rr.name,
			GroupName: "default",
			Replicas:  1,
			Template: batchv1.JobTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
				Spec:       jobSpec,
			},
		})
		if task.Spec.CompletionPolicy == trainjobv1alpha1.CompletionPolicyLeader {
			if rr.isLeader {
				targetSuccessJobs = append(targetSuccessJobs, rr.name)
			}
		} else {
			targetSuccessJobs = append(targetSuccessJobs, rr.name)
		}
	}

	var mlPolicy *trainerv1alpha1.MLPolicy
	if torchSingle {
		eff := EffectiveWorkers(task, r)
		mlPolicy = &trainerv1alpha1.MLPolicy{
			NumNodes: &eff,
			Torch:    &trainerv1alpha1.TorchMLPolicySource{},
		}
	}

	return &trainerv1alpha1.TrainingRuntime{
		Name:      name,
		Namespace: task.Namespace,
		Labels:    runtimeLabels,
		Spec: trainerv1alpha1.TrainingRuntimeSpec{
			MLPolicy: mlPolicy,
			Template: trainerv1alpha1.JobSetTemplateSpec{
				Spec: jobsetv1alpha2.JobSetSpec{
					Network: &jobsetv1alpha2.Network{
						EnableDNSHostnames:       new(true),
						PublishNotReadyAddresses: new(true),
					},
					FailurePolicy: &jobsetv1alpha2.FailurePolicy{MaxRestarts: 0},
					SuccessPolicy: &jobsetv1alpha2.SuccessPolicy{
						Operator:             jobsetv1alpha2.OperatorAll,
						TargetReplicatedJobs: targetSuccessJobs,
					},
					ReplicatedJobs: replicatedJobs,
				},
			},
		},
	}
}

// WorkerPodSpec builds the pod template for a single-role TrainTask (or first role).
func WorkerPodSpec(task *trainjobv1alpha1.TrainTask, r Round, opts Options) corev1.PodSpec {
	roles := resolveRoles(task, r)
	var total int32
	for _, rr := range roles {
		total += rr.replicas
	}
	return rolePodSpec(task, r, roles[0], roles, total, opts)
}

func rolePodSpec(
	task *trainjobv1alpha1.TrainTask,
	r Round,
	rr resolvedRole,
	allRoles []resolvedRole,
	totalWorkers int32,
	opts Options,
) corev1.PodSpec {
	spec := &task.Spec
	cpu := parseQuantity(rr.resources.CPU, "8")
	memory := parseQuantity(rr.resources.Memory, "32Gi")

	limits := corev1.ResourceList{
		corev1.ResourceCPU:    cpu.DeepCopy(),
		corev1.ResourceMemory: memory.DeepCopy(),
	}
	requests := corev1.ResourceList{
		corev1.ResourceCPU:    cpu.DeepCopy(),
		corev1.ResourceMemory: memory.DeepCopy(),
	}
	gpuKey := effectiveGPUResourceName(rr.flavor, opts)
	if g := rr.resources.GPUsPerWorker; g > 0 {
		gpu := *resource.NewQuantity(int64(g), resource.DecimalSI)
		limits[gpuKey] = gpu
		requests[gpuKey] = gpu.DeepCopy()
	}
	if rr.flavor != nil && rr.flavor.EphemeralStorage != "" {
		if qty, err := resource.ParseQuantity(rr.flavor.EphemeralStorage); err == nil && qty.Sign() > 0 {
			limits[corev1.ResourceEphemeralStorage] = qty
			requests[corev1.ResourceEphemeralStorage] = qty.DeepCopy()
		}
	}
	rdmaOn := rdmaEnabledFor(rr.rdma, rr.flavor, totalWorkers, rr.resources.GPUsPerWorker)
	if rdmaOn {
		if rr.flavor != nil && rr.flavor.RDMA != nil {
			for k, qty := range rr.flavor.RDMA.Resources {
				limits[k] = qty.DeepCopy()
				requests[k] = qty.DeepCopy()
			}
		} else {
			rdmaKey, rdmaQty := rdmaResource(opts)
			limits[rdmaKey] = rdmaQty
			requests[rdmaKey] = rdmaQty.DeepCopy()
		}
	}

	volumes := []corev1.Volume{sharedMemoryVolume(memory, opts.SharedMemoryRatio)}
	mounts := []corev1.VolumeMount{{
		Name:      SharedMemoryVolumeName,
		MountPath: naming.PlatformShmPath,
	}}
	volumes, mounts = appendStorage(volumes, mounts, spec.SharedStorage, "shared")
	volumes, mounts = appendDatasetMounts(volumes, mounts, spec.DatasetMounts, "dataset", opts)
	volumes, mounts = appendConfigMounts(volumes, mounts, spec.ConfigMounts, "cfg")
	volumes, mounts = appendScratchMounts(volumes, mounts, spec.ScratchMounts, "scratch")

	baseEnv := rolePlatformEnv(task, r, rr, allRoles, totalWorkers, opts)
	env := mergeEnv(baseEnv, rr.env)

	script := strings.Join(rr.command, "\n")
	var command []string
	var readinessProbe *corev1.Probe
	if spec.Debug != nil && spec.Debug.RetainOnFailureSeconds > 0 {
		command = debugRetainCommand(script, spec.Debug.RetainOnFailureSeconds)
		readinessProbe = &corev1.Probe{
			Exec: &corev1.ExecAction{
				Command: []string{posixShell, "-c", "test ! -f " + DebugHoldFlagPath},
			},
			InitialDelaySeconds: 1,
			PeriodSeconds:       2,
			FailureThreshold:    1,
		}
	} else {
		command = containerCommand(script)
	}

	grace := int64(30)
	if spec.Checkpoint != nil {
		if opts.DefaultCheckpointGraceSeconds > 0 {
			grace = opts.DefaultCheckpointGraceSeconds
		} else {
			grace = DefaultCheckpointGraceSeconds
		}
	}
	if spec.TerminationGracePeriodSeconds != nil {
		grace = *spec.TerminationGracePeriodSeconds
	}

	secCtx := workerSecurityContext(opts, rdmaOn)

	container := corev1.Container{
		Name:                     NodeContainerName,
		Image:                    rr.image,
		Command:                  command,
		Env:                      env,
		EnvFrom:                  spec.EnvFrom,
		Ports:                    renderContainerPorts(rr.ports),
		Resources:                corev1.ResourceRequirements{Limits: limits, Requests: requests},
		VolumeMounts:             mounts,
		ReadinessProbe:           readinessProbe,
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          secCtx,
	}
	if spec.WorkingDir != "" {
		container.WorkingDir = spec.WorkingDir
	}
	if spec.Checkpoint != nil && strings.TrimSpace(spec.Checkpoint.PreStopCommand) != "" {
		container.Lifecycle = &corev1.Lifecycle{
			PreStop: &corev1.LifecycleHandler{
				Exec: &corev1.ExecAction{
					Command: []string{posixShell, "-c", spec.Checkpoint.PreStopCommand},
				},
			},
		}
	}

	var initContainers []corev1.Container
	if pf := renderPreflightContainer(spec, rr, limits, rdmaOn, mounts, env, opts); pf != nil {
		initContainers = append(initContainers, *pf)
	}
	initContainers = append(initContainers, renderInitContainers(spec, mounts, baseEnv, opts)...)
	initContainers = append(initContainers, renderSidecars(spec, rr.isLeader, mounts, baseEnv, opts)...)

	podSpec := corev1.PodSpec{
		RestartPolicy:                 corev1.RestartPolicyNever,
		TerminationGracePeriodSeconds: &grace,
		ImagePullSecrets:              spec.ImagePullSecrets,
		SecurityContext: &corev1.PodSecurityContext{
			SeccompProfile: &corev1.SeccompProfile{
				Type: corev1.SeccompProfileTypeRuntimeDefault,
			},
		},
		InitContainers: initContainers,
		Containers:     []corev1.Container{container},
		Volumes:        volumes,
		Affinity:       affinity(task, r, rr.flavor, totalWorkers, QueueName(task, opts) != ""),
		NodeSelector:   roleNodeSelector(rr.gpuType, rr.nodeSelector, opts),
		Tolerations:    roleTolerations(spec.EffectiveCapacityType(), rr.tolerations, opts),
	}
	if spec.RuntimeClassName != "" {
		rc := spec.RuntimeClassName
		podSpec.RuntimeClassName = &rc
	}
	saName := opts.ServiceAccountName
	if opts.AllowCustomServiceAccount && spec.ServiceAccountName != "" {
		saName = spec.ServiceAccountName
	}
	if saName != "" {
		podSpec.ServiceAccountName = saName
	} else {
		podSpec.AutomountServiceAccountToken = new(false)
	}
	if rdmaOn {
		mode := RDMAModeHostNetwork
		if rr.flavor != nil && rr.flavor.RDMA != nil && rr.flavor.RDMA.Mode != "" {
			mode = rr.flavor.RDMA.Mode
		}
		if mode == RDMAModeHostNetwork && !opts.DisallowHostNetwork {
			podSpec.HostNetwork = true
			podSpec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
		}
	}
	return podSpec
}

func containerCommand(script string) []string {
	return []string{
		posixShell,
		"-c",
		`if command -v bash >/dev/null 2>&1; then exec bash -lc "$0"; fi; exec sh -c "$0"`,
		script,
	}
}

func debugRetainCommand(script string, retainSec int64) []string {
	wrapper := fmt.Sprintf(
		`rm -f %s %s; `+
			`if command -v bash >/dev/null 2>&1; then bash -lc "$0"; else sh -c "$0"; fi; `+
			`rc=$?; `+
			`if [ "$rc" -ne 0 ]; then `+
			`printf '%%d\n' "$rc" > %s; `+
			`echo "[trainjob-debug] command exited with code $rc; retaining container for %ds (touch %s to release early)" >&2; `+
			`trap 'exit $rc' TERM INT; `+
			`rem=%d; `+
			`while [ "$rem" -gt 0 ] && [ ! -f %s ]; do sleep 2; rem=$((rem - 2)); done; `+
			`fi; `+
			`exit "$rc"`,
		DebugHoldFlagPath, DebugReleaseFlagPath,
		DebugHoldFlagPath,
		retainSec, DebugReleaseFlagPath,
		retainSec, DebugReleaseFlagPath,
	)
	return []string{posixShell, "-c", wrapper, script}
}

func renderPreflightContainer(
	spec *trainjobv1alpha1.TrainTaskSpec,
	rr resolvedRole,
	workerLimits corev1.ResourceList,
	rdmaOn bool,
	mounts []corev1.VolumeMount,
	env []corev1.EnvVar,
	opts Options,
) *corev1.Container {
	pf := spec.PreflightCheck
	if pf == nil || !pf.Enabled {
		return nil
	}
	checkGPU := rr.resources.GPUsPerWorker > 0
	if pf.CheckGPU != nil {
		checkGPU = *pf.CheckGPU
	}
	checkRDMA := rdmaOn
	if pf.CheckRDMA != nil {
		checkRDMA = *pf.CheckRDMA
	}
	checkStorage := len(spec.SharedStorage) > 0 || spec.Checkpoint != nil
	if pf.CheckStorage != nil {
		checkStorage = *pf.CheckStorage
	}

	var lines []string
	lines = append(lines, "set -eu")
	if checkStorage {
		for _, s := range spec.SharedStorage {
			p := path.Clean(s.MountPath)
			lines = append(lines, fmt.Sprintf(`test -d %q || { echo "preflight: missing storage path %s" >&2; exit 1; }`, p, p))
			if !s.ReadOnly {
				lines = append(lines, fmt.Sprintf(`touch %q/.trainjob-preflight.$$ && rm -f %q/.trainjob-preflight.$$ || { echo "preflight: storage path %s not writable" >&2; exit 1; }`, p, p, p))
			}
		}
		if spec.Checkpoint != nil && spec.Checkpoint.Dir != "" {
			lines = append(lines, fmt.Sprintf(`mkdir -p %q || { echo "preflight: checkpoint dir %s not writable" >&2; exit 1; }`, spec.Checkpoint.Dir, spec.Checkpoint.Dir))
		}
	}
	if checkGPU && rr.resources.GPUsPerWorker > 0 {
		want := rr.resources.GPUsPerWorker
		lines = append(lines, fmt.Sprintf(
			`if command -v nvidia-smi >/dev/null 2>&1; then `+
				`cnt=$(nvidia-smi -L 2>/dev/null | wc -l | tr -d ' '); `+
				`[ "$cnt" -ge %d ] || { echo "preflight: expected >=%d GPUs, nvidia-smi found $cnt" >&2; exit 1; }; `+
				`elif command -v rocm-smi >/dev/null 2>&1; then `+
				`rocm-smi --showid >/dev/null 2>&1 || { echo "preflight: rocm-smi check failed" >&2; exit 1; }; `+
				`elif command -v npu-smi >/dev/null 2>&1; then `+
				`npu-smi info >/dev/null 2>&1 || { echo "preflight: npu-smi check failed" >&2; exit 1; }; `+
				`elif [ ! -e /dev/nvidia0 ] && [ ! -e /dev/kfd ] && [ ! -e /dev/davinci0 ]; then `+
				`echo "preflight: no accelerator device found" >&2; exit 1; fi`,
			want, want,
		))
	}
	if checkRDMA {
		lines = append(lines, `if [ ! -d /sys/class/infiniband ] || [ -z "$(ls -A /sys/class/infiniband 2>/dev/null)" ]; then echo "preflight: no RDMA devices in /sys/class/infiniband" >&2; exit 1; fi`)
	}
	if strings.TrimSpace(pf.CustomCommand) != "" {
		lines = append(lines, pf.CustomCommand)
	}
	lines = append(lines, `echo "preflight: ok"`)

	timeoutSec := pf.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = DefaultPreflightTimeoutSeconds
	}
	rawScript := strings.Join(lines, "\n")
	wrapped := fmt.Sprintf(`if command -v timeout >/dev/null 2>&1; then exec timeout %d /bin/sh -c "$0"; else exec /bin/sh -c "$0"; fi`, timeoutSec)

	pfLimits := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("2"),
		corev1.ResourceMemory: resource.MustParse("2Gi"),
	}
	pfRequests := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("250m"),
		corev1.ResourceMemory: resource.MustParse("512Mi"),
	}
	if checkGPU {
		gpuKey := effectiveGPUResourceName(rr.flavor, opts)
		if qty, ok := workerLimits[gpuKey]; ok {
			pfLimits[gpuKey] = qty.DeepCopy()
			pfRequests[gpuKey] = qty.DeepCopy()
		}
	}
	if checkRDMA {
		for k, qty := range workerLimits {
			if k == corev1.ResourceCPU || k == corev1.ResourceMemory || k == corev1.ResourceEphemeralStorage || k == effectiveGPUResourceName(rr.flavor, opts) {
				continue
			}
			pfLimits[k] = qty.DeepCopy()
			pfRequests[k] = qty.DeepCopy()
		}
	}

	return &corev1.Container{
		Name:                     PreflightContainerName,
		Image:                    rr.image,
		Command:                  []string{posixShell, "-c", wrapped, rawScript},
		Env:                      env,
		EnvFrom:                  spec.EnvFrom,
		VolumeMounts:             mounts,
		Resources:                corev1.ResourceRequirements{Requests: pfRequests, Limits: pfLimits},
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          workerSecurityContext(opts, checkRDMA),
	}
}

func renderSidecars(
	spec *trainjobv1alpha1.TrainTaskSpec,
	isLeader bool,
	mounts []corev1.VolumeMount,
	baseEnv []corev1.EnvVar,
	opts Options,
) []corev1.Container {
	if len(spec.Sidecars) == 0 {
		return nil
	}
	always := corev1.ContainerRestartPolicyAlways
	out := make([]corev1.Container, 0, len(spec.Sidecars))
	for _, sc := range spec.Sidecars {
		if sc.LeaderOnly && !isLeader {
			continue
		}
		cpuLim := parseQuantity(sc.CPU, "1")
		memLim := parseQuantity(sc.Memory, "2Gi")
		c := corev1.Container{
			Name:          sc.Name,
			Image:         sc.Image,
			Command:       containerCommand(strings.Join(sc.Command, "\n")),
			RestartPolicy: &always,
			Env:           mergeEnv(baseEnv, sc.Env),
			EnvFrom:       sc.EnvFrom,
			Ports:         renderContainerPorts(sc.Ports),
			VolumeMounts:  mounts,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("100m"),
					corev1.ResourceMemory: resource.MustParse("256Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    cpuLim,
					corev1.ResourceMemory: memLim,
				},
			},
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			SecurityContext:          workerSecurityContext(opts, false),
		}
		if spec.WorkingDir != "" {
			c.WorkingDir = spec.WorkingDir
		}
		out = append(out, c)
	}
	return out
}

func renderContainerPorts(ports []trainjobv1alpha1.ContainerPortSpec) []corev1.ContainerPort {
	if len(ports) == 0 {
		return nil
	}
	out := make([]corev1.ContainerPort, 0, len(ports))
	for _, p := range ports {
		proto := p.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		out = append(out, corev1.ContainerPort{
			Name:          p.Name,
			ContainerPort: p.ContainerPort,
			Protocol:      proto,
		})
	}
	return out
}

// TaskServices returns ClusterIP Services and status ServiceEndpoints for any
// exposed container/sidecar ports on the active round.
func TaskServices(task *trainjobv1alpha1.TrainTask, r Round) ([]*corev1.Service, []trainjobv1alpha1.ServiceEndpoint) {
	roles := resolveRoles(task, r)
	var svcs []*corev1.Service
	var endpoints []trainjobv1alpha1.ServiceEndpoint

	for _, rr := range roles {
		var svcPorts []corev1.ServicePort
		addPort := func(p trainjobv1alpha1.ContainerPortSpec) {
			if !p.Expose {
				return
			}
			proto := p.Protocol
			if proto == "" {
				proto = corev1.ProtocolTCP
			}
			svcPorts = append(svcPorts, corev1.ServicePort{
				Name:       p.Name,
				Port:       p.ContainerPort,
				TargetPort: intstr.FromInt32(p.ContainerPort),
				Protocol:   proto,
			})
		}
		for _, p := range rr.ports {
			addPort(p)
		}
		for _, sc := range task.Spec.Sidecars {
			if sc.LeaderOnly && !rr.isLeader {
				continue
			}
			for _, p := range sc.Ports {
				addPort(p)
			}
		}
		if len(svcPorts) == 0 {
			continue
		}

		suffix := "svc"
		if len(task.Spec.Roles) > 0 {
			suffix = rr.name + "-svc"
		}
		svcName := naming.QualifiedName(task.Name, suffix)
		selector := map[string]string{
			TaskLabel:  task.Name,
			RunIDLabel: strconv.Itoa(int(r.RunID)),
			RoundLabel: strconv.Itoa(int(r.Round)),
			RoleLabel:  rr.name,
			"batch.kubernetes.io/job-completion-index": "0",
		}
		svc := &corev1.Service{
			Name:      svcName,
			Namespace: task.Namespace,
			Labels: map[string]string{
				appNameLabel:      appNameValue,
				appComponentLabel: "endpoint",
				TaskLabel:         task.Name,
				RoleLabel:         rr.name,
				ManagedByLabel:    ManagedByValue,
			},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: selector,
				Ports:    svcPorts,
			},
		}
		svcs = append(svcs, svc)
		for _, sp := range svcPorts {
			scheme := "http"
			if sp.Protocol == corev1.ProtocolUDP {
				scheme = "udp"
			}
			endpoints = append(endpoints, trainjobv1alpha1.ServiceEndpoint{
				Name:        sp.Name,
				Role:        rr.name,
				ServiceName: svcName,
				Port:        sp.Port,
				Protocol:    sp.Protocol,
				URL:         fmt.Sprintf("%s://%s.%s.svc:%d", scheme, svcName, task.Namespace, sp.Port),
			})
		}
	}
	return svcs, endpoints
}

func rolePlatformEnv(
	task *trainjobv1alpha1.TrainTask,
	r Round,
	rr resolvedRole,
	allRoles []resolvedRole,
	totalWorkers int32,
	opts Options,
) []corev1.EnvVar {
	roundName := Names(task.Name, r)
	leaderRole := allRoles[0].name
	leaderAddr := RoleHostAddr(roundName, leaderRole, 0)
	masterPort := MasterPort(&task.Spec, opts)

	indexField := &corev1.EnvVarSource{
		FieldRef: &corev1.ObjectFieldSelector{
			APIVersion: "v1",
			FieldPath:  "metadata.annotations['batch.kubernetes.io/job-completion-index']",
		},
	}

	env := []corev1.EnvVar{
		{Name: "TASK_ID", Value: task.Name},
		{Name: "RUN_ID", Value: strconv.Itoa(int(r.RunID))},
		{Name: "RESTART_COUNT", Value: strconv.Itoa(int(r.RestartCount))},
		{Name: "NNODES", Value: strconv.Itoa(int(rr.replicas))},
		{Name: "MASTER_ADDR", Value: leaderAddr},
		{Name: "MASTER_PORT", Value: masterPort},
		{Name: "NODE_RANK", ValueFrom: indexField.DeepCopy()},
		{Name: "ROLE_NAME", Value: rr.name},
		{Name: "ROLE_INDEX", ValueFrom: indexField.DeepCopy()},
		{Name: "ROLE_REPLICAS", Value: strconv.Itoa(int(rr.replicas))},
		{Name: "TOTAL_WORKERS", Value: strconv.Itoa(int(totalWorkers))},
		{Name: "LEADER_ADDR", Value: leaderAddr},
	}

	// Vendor-aware async error handling / fabric defaults (all overridable by user env).
	vendor := inferAcceleratorVendor(rr.flavor, opts)
	switch vendor {
	case "ascend":
		env = append(env,
			corev1.EnvVar{Name: "HCCL_CONNECT_TIMEOUT", Value: "1800"},
			corev1.EnvVar{Name: "HCCL_EXEC_TIMEOUT", Value: "1800"},
		)
	case "amd":
		env = append(env,
			corev1.EnvVar{Name: "TORCH_NCCL_ASYNC_ERROR_HANDLING", Value: "1"},
			corev1.EnvVar{Name: "NCCL_ASYNC_ERROR_HANDLING", Value: "1"},
		)
	default:
		env = append(env, corev1.EnvVar{Name: "TORCH_NCCL_ASYNC_ERROR_HANDLING", Value: "1"})
	}

	// Inject InstanceType RDMA fabric tuning env vars in deterministic key order.
	if rr.flavor != nil && rr.flavor.RDMA != nil && len(rr.flavor.RDMA.Env) > 0 {
		keys := slices.Sorted(maps.Keys(rr.flavor.RDMA.Env))
		for _, k := range keys {
			if naming.IsReservedEnv(k) {
				continue
			}
			env = append(env, corev1.EnvVar{Name: k, Value: rr.flavor.RDMA.Env[k]})
		}
	}

	// Per-role discovery env vars for multi-role jobs (MLP-style topology env).
	if len(allRoles) > 1 {
		for _, peer := range allRoles {
			prefix := strings.ToUpper(strings.ReplaceAll(peer.name, "-", "_"))
			env = append(env,
				corev1.EnvVar{Name: prefix + "_HOST", Value: RoleHostAddr(roundName, peer.name, 0)},
				corev1.EnvVar{Name: prefix + "_REPLICAS", Value: strconv.Itoa(int(peer.replicas))},
			)
		}
	}

	// Framework-specific defaults (all non-reserved, user-overridable).
	switch task.Spec.EffectiveFramework() {
	case trainjobv1alpha1.FrameworkRay:
		rayRole := "worker"
		if rr.isLeader {
			rayRole = "head"
		}
		env = append(env,
			corev1.EnvVar{Name: "RAY_HEAD_ADDR", Value: leaderAddr + ":6379"},
			corev1.EnvVar{Name: "RAY_ROLE", Value: rayRole},
		)
	case trainjobv1alpha1.FrameworkMPI:
		hosts := make([]string, 0, totalWorkers)
		for _, peer := range allRoles {
			for idx := int32(0); idx < peer.replicas; idx++ {
				hosts = append(hosts, RoleHostAddr(roundName, peer.name, idx))
			}
		}
		env = append(env,
			corev1.EnvVar{Name: "MPI_MASTER_ADDR", Value: leaderAddr},
			corev1.EnvVar{Name: "MPI_WORLD_SIZE", Value: strconv.Itoa(int(totalWorkers))},
			corev1.EnvVar{Name: "MPI_HOSTLIST", Value: strings.Join(hosts, ",")},
		)
	}

	if el := task.Spec.Elastic; el != nil {
		env = append(env,
			corev1.EnvVar{Name: "RDZV_BACKEND", Value: "c10d"},
			corev1.EnvVar{Name: "RDZV_ENDPOINT", Value: leaderAddr + ":" + masterPort},
			corev1.EnvVar{Name: "MIN_WORKERS", Value: strconv.Itoa(int(el.MinWorkers))},
			corev1.EnvVar{Name: "MAX_WORKERS", Value: strconv.Itoa(int(el.MaxWorkers))},
		)
	}

	if task.Spec.Checkpoint != nil && task.Spec.Checkpoint.Dir != "" {
		env = append(env, corev1.EnvVar{Name: "CHECKPOINT_DIR", Value: task.Spec.Checkpoint.Dir})
	}
	return env
}

func inferAcceleratorVendor(flavor *InstanceTypeShape, opts Options) string {
	if flavor != nil && flavor.AcceleratorVendor != "" {
		return flavor.AcceleratorVendor
	}
	res := strings.ToLower(string(effectiveGPUResourceName(flavor, opts)))
	switch {
	case strings.Contains(res, "ascend") || strings.Contains(res, "huawei"):
		return "ascend"
	case strings.Contains(res, "amd"):
		return "amd"
	case strings.Contains(res, "kunlun") || strings.Contains(res, "baidu"):
		return "kunlun"
	default:
		return "nvidia"
	}
}

func workerSecurityContext(opts Options, rdmaOn bool) *corev1.SecurityContext {
	secCtx := &corev1.SecurityContext{
		Privileged: new(false),
	}
	if !opts.RelaxedWorkerSecurity {
		secCtx.AllowPrivilegeEscalation = new(false)
		caps := &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}
		if rdmaOn {
			caps.Add = []corev1.Capability{"IPC_LOCK"}
		}
		secCtx.Capabilities = caps
	}
	return secCtx
}

func effectiveGPUResourceName(flavor *InstanceTypeShape, opts Options) corev1.ResourceName {
	if flavor != nil && flavor.GPUResourceName != "" {
		return corev1.ResourceName(flavor.GPUResourceName)
	}
	if opts.GPUResourceName != "" {
		return corev1.ResourceName(opts.GPUResourceName)
	}
	return GPUKey
}

func effectiveTopology(task *trainjobv1alpha1.TrainTask, flavor *InstanceTypeShape) (string, bool) {
	if task != nil && task.Spec.Topology != nil {
		if task.Spec.Topology.Required != "" {
			return task.Spec.Topology.Required, true
		}
		if task.Spec.Topology.Preferred != "" {
			return task.Spec.Topology.Preferred, false
		}
	}
	if flavor != nil && flavor.TopologyDomain != "" {
		return flavor.TopologyDomain, false
	}
	return "", false
}

func appendDatasetMounts(
	volumes []corev1.Volume,
	mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.DatasetMountSpec,
	prefix string,
	opts Options,
) ([]corev1.Volume, []corev1.VolumeMount) {
	driver := opts.DatasetCSIDriver
	if driver == "" {
		driver = DefaultDatasetCSIDriver
	}
	for i, ds := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		readOnly := true
		if ds.ReadOnly != nil {
			readOnly = *ds.ReadOnly
		}
		mountPath := strings.TrimSpace(ds.MountPath)
		if mountPath == "" {
			mountPath = "/datasets/" + ds.Name
		}
		if ds.ClaimName != "" {
			volumes = append(volumes, corev1.Volume{
				Name: name,
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: ds.ClaimName,
					ReadOnly:  readOnly,
				},
			})
		} else {
			attrs := map[string]string{"uri": ds.URI}
			if u, err := url.Parse(ds.URI); err == nil {
				if u.Scheme != "" {
					attrs["scheme"] = u.Scheme
				}
				if u.Host != "" {
					attrs["bucket"] = u.Host
				}
				if p := strings.TrimPrefix(u.Path, "/"); p != "" {
					attrs["prefix"] = p
				}
			}
			csiVol := &corev1.CSIVolumeSource{
				Driver:           driver,
				ReadOnly:         &readOnly,
				VolumeAttributes: attrs,
			}
			if ds.SecretRef != "" {
				csiVol.NodePublishSecretRef = &corev1.LocalObjectReference{Name: ds.SecretRef}
			}
			volumes = append(volumes, corev1.Volume{
				Name: name,
				CSI:  csiVol,
			})
		}
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: mountPath,
			SubPath:   ds.SubPath,
			ReadOnly:  readOnly,
		})
	}
	return volumes, mounts
}

func appendConfigMounts(volumes []corev1.Volume, mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.ConfigMount, prefix string) ([]corev1.Volume, []corev1.VolumeMount) {
	for i, c := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		vol := corev1.Volume{Name: name}
		if c.ConfigMapName != "" {
			mode := int32(0o444)
			if c.DefaultMode != nil {
				mode = *c.DefaultMode
			}
			vol.ConfigMap = &corev1.ConfigMapVolumeSource{
				Name:        c.ConfigMapName,
				Items:       c.Items,
				DefaultMode: &mode,
			}
		} else {
			mode := int32(0o400)
			if c.DefaultMode != nil {
				mode = *c.DefaultMode
			}
			vol.Secret = &corev1.SecretVolumeSource{
				SecretName:  c.SecretName,
				Items:       c.Items,
				DefaultMode: &mode,
			}
		}
		volumes = append(volumes, vol)
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: c.MountPath,
			ReadOnly:  true,
		})
	}
	return volumes, mounts
}

func appendScratchMounts(volumes []corev1.Volume, mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.ScratchMount, prefix string) ([]corev1.Volume, []corev1.VolumeMount) {
	for i, s := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		ed := &corev1.EmptyDirVolumeSource{Medium: s.Medium}
		if s.SizeLimit != nil {
			q := s.SizeLimit.DeepCopy()
			ed.SizeLimit = &q
		}
		volumes = append(volumes, corev1.Volume{
			Name:     name,
			EmptyDir: ed,
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: s.MountPath,
		})
	}
	return volumes, mounts
}

func renderInitContainers(spec *trainjobv1alpha1.TrainTaskSpec, mounts []corev1.VolumeMount,
	baseEnv []corev1.EnvVar, opts Options) []corev1.Container {
	if len(spec.InitContainers) == 0 {
		return nil
	}
	initCPU := resource.MustParse("2")
	initMem := resource.MustParse("4Gi")
	out := make([]corev1.Container, 0, len(spec.InitContainers))
	for _, ic := range spec.InitContainers {
		c := corev1.Container{
			Name:         ic.Name,
			Image:        ic.Image,
			Command:      containerCommand(strings.Join(ic.Command, "\n")),
			Env:          mergeEnv(baseEnv, ic.Env),
			EnvFrom:      ic.EnvFrom,
			VolumeMounts: mounts,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("250m"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    initCPU.DeepCopy(),
					corev1.ResourceMemory: initMem.DeepCopy(),
				},
			},
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			SecurityContext:          workerSecurityContext(opts, false),
		}
		if spec.WorkingDir != "" {
			c.WorkingDir = spec.WorkingDir
		}
		out = append(out, c)
	}
	return out
}

func rdmaResource(opts Options) (corev1.ResourceName, resource.Quantity) {
	key := RDMAKey
	if opts.RDMAResourceName != "" {
		key = corev1.ResourceName(opts.RDMAResourceName)
	}
	count := int64(1)
	if opts.RDMAPerWorker > 0 {
		count = int64(opts.RDMAPerWorker)
	}
	return key, *resource.NewQuantity(count, resource.DecimalSI)
}

func sharedMemoryVolume(memory resource.Quantity, ratio float64) corev1.Volume {
	if ratio <= 0 || ratio > 1 {
		ratio = DefaultSharedMemoryRatio
	}
	shm := resource.NewQuantity(int64(float64(memory.Value())*ratio), resource.BinarySI)
	return corev1.Volume{
		Name: SharedMemoryVolumeName,
		EmptyDir: &corev1.EmptyDirVolumeSource{
			Medium:    corev1.StorageMediumMemory,
			SizeLimit: shm,
		},
	}
}

func appendStorage(volumes []corev1.Volume, mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.StorageMount, prefix string) ([]corev1.Volume, []corev1.VolumeMount) {
	for i, s := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		volumes = append(volumes, corev1.Volume{
			Name: name,
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: s.ClaimName,
				ReadOnly:  s.ReadOnly,
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: s.MountPath,
			SubPath:   s.SubPath,
			ReadOnly:  s.ReadOnly,
		})
	}
	return volumes, mounts
}

// mergeEnv lets user variables override non-reserved platform defaults;
// reserved and PET_* names are ignored.
func mergeEnv(base, user []corev1.EnvVar) []corev1.EnvVar {
	out := make([]corev1.EnvVar, len(base), len(base)+len(user))
	copy(out, base)
	if len(user) == 0 {
		return out
	}
	indexByName := make(map[string]int, len(out))
	for i := range out {
		indexByName[out[i].Name] = i
	}
	for _, e := range user {
		if naming.IsReservedEnv(e.Name) {
			continue
		}
		if idx, exists := indexByName[e.Name]; exists {
			out[idx] = e
			continue
		}
		indexByName[e.Name] = len(out)
		out = append(out, e)
	}
	return out
}

func roleNodeSelector(gpuType string, selector map[string]string, opts Options) map[string]string {
	out := map[string]string{}
	if gpuType != "" {
		out[gpuLabel(opts)] = gpuType
	}
	maps.Copy(out, selector)
	if len(out) == 0 {
		return nil
	}
	return out
}

func roleTolerations(capType trainjobv1alpha1.CapacityType, userTols []corev1.Toleration, opts Options) []corev1.Toleration {
	keys := opts.GPUTolerationKeys
	if len(keys) == 0 {
		keys = []string{"nvidia.com/gpu"}
	}
	out := make([]corev1.Toleration, 0, len(keys)+len(opts.SpotTolerationKeys)+len(userTols))
	for _, k := range keys {
		out = append(out, corev1.Toleration{
			Key:      k,
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		})
	}
	if capType == trainjobv1alpha1.CapacitySpot {
		for _, k := range opts.SpotTolerationKeys {
			if k == "" {
				continue
			}
			out = append(out, corev1.Toleration{
				Key:      k,
				Operator: corev1.TolerationOpExists,
				Effect:   corev1.TaintEffectNoSchedule,
			})
		}
	}
	return append(out, userTols...)
}

func affinity(task *trainjobv1alpha1.TrainTask, r Round, flavor *InstanceTypeShape, totalWorkers int32, queueEnabled bool) *corev1.Affinity {
	a := &corev1.Affinity{}
	roundSelector := &metav1.LabelSelector{
		MatchLabels: map[string]string{
			InstanceLabel: task.Name,
			RunIDLabel:    strconv.Itoa(int(r.RunID)),
			RoundLabel:    strconv.Itoa(int(r.Round)),
		},
	}
	// Anti-affinity prevents two GPU workers of the same round from landing on the same host
	// when running symmetric multi-worker jobs. For multi-role jobs (e.g. lightweight Ray head + GPU worker),
	// anti-affinity is scoped per role so distinct roles may co-locate if desired.
	if len(task.Spec.Roles) == 0 && totalWorkers > 1 {
		a.PodAntiAffinity = &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				LabelSelector: roundSelector.DeepCopy(),
				TopologyKey:   HostnameLabel,
			}},
		}
	}
	if totalWorkers > 1 && !queueEnabled {
		if topoKey, required := effectiveTopology(task, flavor); topoKey != "" {
			term := corev1.PodAffinityTerm{
				LabelSelector: roundSelector.DeepCopy(),
				TopologyKey:   topoKey,
			}
			if required {
				a.PodAffinity = &corev1.PodAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term},
				}
			} else {
				a.PodAffinity = &corev1.PodAffinity{
					PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
						Weight:          100,
						PodAffinityTerm: term,
					}},
				}
			}
		}
	}

	if len(r.ExcludedNodes) > 0 {
		a.NodeAffinity = &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      HostnameLabel,
						Operator: corev1.NodeSelectorOpNotIn,
						Values:   r.ExcludedNodes,
					}},
				}},
			},
		}
	}
	if a.PodAntiAffinity == nil && a.PodAffinity == nil && a.NodeAffinity == nil {
		return nil
	}
	return a
}

// TaskNetworkPolicy builds a per-task NetworkPolicy restricting worker ingress
// to peer workers of the same TrainTask (plus explicitly exposed service ports)
// and blocking egress to cloud metadata endpoints.
func TaskNetworkPolicy(task *trainjobv1alpha1.TrainTask) *networkingv1.NetworkPolicy {
	name := naming.QualifiedName(task.Name, "netpol")
	selector := map[string]string{
		TaskLabel:      task.Name,
		ManagedByLabel: ManagedByValue,
	}
	ingress := []networkingv1.NetworkPolicyIngressRule{{
		From: []networkingv1.NetworkPolicyPeer{{
			PodSelector: &metav1.LabelSelector{MatchLabels: selector},
		}},
	}}
	var exposedPorts []networkingv1.NetworkPolicyPort
	addExposed := func(ports []trainjobv1alpha1.ContainerPortSpec) {
		for _, p := range ports {
			if !p.Expose {
				continue
			}
			proto := p.Protocol
			if proto == "" {
				proto = corev1.ProtocolTCP
			}
			port := intstr.FromInt32(p.ContainerPort)
			exposedPorts = append(exposedPorts, networkingv1.NetworkPolicyPort{
				Protocol: &proto,
				Port:     &port,
			})
		}
	}
	addExposed(task.Spec.Ports)
	for i := range task.Spec.Roles {
		addExposed(task.Spec.Roles[i].Ports)
	}
	for i := range task.Spec.Sidecars {
		addExposed(task.Spec.Sidecars[i].Ports)
	}
	if len(exposedPorts) > 0 {
		ingress = append(ingress, networkingv1.NetworkPolicyIngressRule{
			Ports: exposedPorts,
		})
	}
	return &networkingv1.NetworkPolicy{
		Name:      name,
		Namespace: task.Namespace,
		Labels: map[string]string{
			appNameLabel:      appNameValue,
			appComponentLabel: "network-isolation",
			TaskLabel:         task.Name,
			ManagedByLabel:    ManagedByValue,
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: selector},
			PolicyTypes: []networkingv1.PolicyType{
				networkingv1.PolicyTypeIngress,
				networkingv1.PolicyTypeEgress,
			},
			Ingress: ingress,
			Egress: []networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{
					{
						IPBlock: &networkingv1.IPBlock{
							CIDR:   "0.0.0.0/0",
							Except: []string{"169.254.169.254/32"},
						},
					},
					{
						IPBlock: &networkingv1.IPBlock{
							CIDR:   "::/0",
							Except: []string{"fd00:ec2::254/128"},
						},
					},
				},
			}},
		},
	}
}

// TrainJob renders the TrainJob that hands the round to the Trainer controller.
func TrainJob(task *trainjobv1alpha1.TrainTask, r Round, opts Options) *trainerv1alpha1.TrainJob {
	name := Names(task.Name, r)
	labels := propagatedLabels(task, ObjectLabels(task.Name, r), opts)
	annotations := propagatedAnnotations(task)

	var trainerSpec *trainerv1alpha1.Trainer
	if useTorchMLPolicy(task) {
		numNodes := EffectiveWorkers(task, r)
		trainerSpec = &trainerv1alpha1.Trainer{
			Image:    new(task.Spec.Image),
			NumNodes: &numNodes,
		}
	}

	tj := &trainerv1alpha1.TrainJob{
		Name:        name,
		Namespace:   task.Namespace,
		Labels:      labels,
		Annotations: annotations,
		Spec: trainerv1alpha1.TrainJobSpec{
			RuntimeRef: trainerv1alpha1.RuntimeRef{
				Name:     name,
				APIGroup: new(trainerv1alpha1.GroupVersion.Group),
				Kind:     new(trainerv1alpha1.TrainingRuntimeKind),
			},
			Trainer: trainerSpec,
		},
	}

	if queue := QueueName(task, opts); queue != "" {
		labels[QueueNameLabel] = queue
		tj.Spec.Suspend = new(true)
		if _, hasPC := labels[KueueWorkloadPriorityClassLabel]; !hasPC && annotations[KueueWorkloadPriorityClassLabel] == "" {
			switch task.Spec.EffectiveCapacityType() {
			case trainjobv1alpha1.CapacitySpot:
				if opts.SpotPriorityClass != "" {
					labels[KueueWorkloadPriorityClassLabel] = opts.SpotPriorityClass
				}
			case trainjobv1alpha1.CapacityGuaranteed:
				if opts.GuaranteedPriorityClass != "" {
					labels[KueueWorkloadPriorityClassLabel] = opts.GuaranteedPriorityClass
				}
			}
		}
	} else {
		delete(labels, QueueNameLabel)
	}
	return tj
}

func propagatedLabels(task *trainjobv1alpha1.TrainTask, owned map[string]string, opts Options) map[string]string {
	out := make(map[string]string, len(owned)+6)
	if task != nil {
		for k, v := range task.Labels {
			if k == QueueNameLabel && strings.TrimSpace(v) == NoQueue {
				continue
			}
			if IsAllowedPassthroughLabel(k, opts.PassthroughLabelPrefixes) {
				out[k] = v
			}
		}
		if task.Spec.InstanceTypeRef != "" {
			out[LabelInstanceType] = task.Spec.InstanceTypeRef
		}
		out[LabelCapacityType] = string(task.Spec.EffectiveCapacityType())
	}
	maps.Copy(out, owned)
	return out
}

func propagatedAnnotations(task *trainjobv1alpha1.TrainTask) map[string]string {
	if task == nil || len(task.Annotations) == 0 {
		return nil
	}
	var out map[string]string
	for k, v := range task.Annotations {
		if IsAllowedKueueAnnotation(k) {
			if out == nil {
				out = map[string]string{}
			}
			out[k] = v
		}
	}
	return out
}

func gpuLabel(opts Options) string {
	if opts.GPULabel == "" {
		return GPULabel
	}
	return opts.GPULabel
}

func parseQuantity(s, fallback string) resource.Quantity {
	if s == "" {
		s = fallback
	}
	q, err := resource.ParseQuantity(s)
	if err != nil {
		q = resource.MustParse(fallback)
	}
	return q
}
