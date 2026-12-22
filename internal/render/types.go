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

// Package render turns a TrainTask into the native JobSet objects that run it,
// along with optional ClusterIP Services for exposed ports.
package render

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

const (
	appNameLabel      = "app.kubernetes.io/name"
	appNameValue      = "training"
	appComponentLabel = "app.kubernetes.io/component"
	posixShell        = "/bin/sh"
	capIPCLock        = corev1.Capability("IPC_LOCK")
	sshPortName       = "ssh"
	sshPortFallback   = "training-ssh"

	// NodeContainerName is the container name rendered for training worker pods.
	NodeContainerName = naming.ReservedContainerNode

	// SharedMemoryVolumeName is the /dev/shm volume injected into every worker.
	SharedMemoryVolumeName = "dshm"

	// DefaultSharedMemoryRatio is the fraction of the memory limit used for /dev/shm.
	DefaultSharedMemoryRatio = 0.5

	// GPUKey is the default extended GPU resource name.
	GPUKey corev1.ResourceName = "nvidia.com/gpu"

	// GPULabel is the default node label carrying the GPU model (read-only observation).
	GPULabel = "nvidia.com/gpu.product"

	// HostnameLabel is the standard hostname label used for anti-affinity and exclusion.
	HostnameLabel = "kubernetes.io/hostname"

	// MASTERPort is the default rendezvous port.
	MASTERPort = "29500"

	// DebugHoldFlagPath is touched inside a worker container while holding on failure.
	DebugHoldFlagPath = "/tmp/.training-debug-holding"

	// DebugReleaseFlagPath ends an active hold-on-failure loop early when touched.
	DebugReleaseFlagPath = "/tmp/.training-debug-release"

	// DebugHoldAnnotation marks pods rendered with the debug hold-on-failure wrapper.
	DebugHoldAnnotation = "training.scclabs.dev/debug-hold"

	// InstanceLabel groups all pods of one task across rounds.
	InstanceLabel = "app.kubernetes.io/instance"

	// TaskLabel identifies the owning TrainTask.
	TaskLabel = "training.scclabs.dev/task"

	// RunIDLabel identifies the RunID of a round.
	RunIDLabel = "training.scclabs.dev/run-id"

	// RoundLabel identifies the Round index within a run.
	RoundLabel = "training.scclabs.dev/round"

	// RoleLabel identifies the role name of a worker pod.
	RoleLabel = "training.scclabs.dev/role"

	// TopologyGroupLabel isolates standalone PodAffinity domains across constrained and unconstrained roles.
	TopologyGroupLabel = "training.scclabs.dev/topology-group"

	// ManagedByLabel identifies objects created by the Training controller.
	ManagedByLabel = "training.scclabs.dev/managed-by"

	// ManagedByValue is the label value on controller-managed objects.
	ManagedByValue = "training-controller"

	// QueueNameLabel is the label Kueue reads to place a workload in a LocalQueue.
	QueueNameLabel = validation.QueueNameLabel

	// KueueWorkloadPriorityClassLabel is the standard Kueue label selecting a WorkloadPriorityClass.
	KueueWorkloadPriorityClassLabel = "kueue.x-k8s.io/priority-class"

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
	// spec.checkpoint or preStopCommand is configured and terminationGracePeriodSeconds is unset.
	DefaultCheckpointGraceSeconds int64 = 120
)

type compiledToleration struct {
	resName corev1.ResourceName
	tol     corev1.Toleration
}

type compiledResourceEnv struct {
	resName corev1.ResourceName
	envs    []corev1.EnvVar
}

type compiledOptions struct {
	defaultWorkerCPU        *resource.Quantity
	defaultWorkerMemory     *resource.Quantity
	defaultSharedMemorySize *resource.Quantity
	tolerations             []compiledToleration
	defaultEnvs             []compiledResourceEnv
	gpuResourceNames        []string
	gpuLabels               []string
}

// Options carries operator-wide defaults injected into rendered workloads.
// Call Compile() once after constructing Options to pre-parse quantities and
// pre-sort resource maps for zero-allocation hot-path rendering.
type Options struct {
	GPULabels                      []string
	GPUResourceNames               []string
	TolerationByResource           map[string]string
	DefaultEnvByResource           map[string]map[string]string
	DefaultWorkerCPU               string
	DefaultWorkerMemory            string
	DefaultSchedulerName           string
	RuntimeImage                   string
	BootstrapImage                 string
	SSHDImage                      string
	SharedMemoryRatio              float64
	DefaultSharedMemorySize        string
	ServiceAccountName             string
	AllowCustomServiceAccount      bool
	DefaultQueueName               string
	EnforceDefaultQueue            bool
	RecoveryPriorityClass          string
	RDMAResourceName               string
	RDMAPerWorker                  int32
	DefaultMasterPort              int32
	DefaultCheckpointGraceSeconds  int64
	DisallowHostNetwork            bool
	DisallowRDMAIPCLock            bool
	RelaxedWorkerSecurity          bool
	PassthroughLabelPrefixes       []string
	DefaultPreflightMinReplicas    int32
	DefaultPreflightTimeoutSeconds int32

	compiled *compiledOptions
}

// ParseTolerationTarget parses a "taintKey[:NoSchedule|PreferNoSchedule|NoExecute]" value.
func ParseTolerationTarget(raw string) (string, corev1.TaintEffect, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", fmt.Errorf("empty taint target")
	}
	key, effStr, hasColon := strings.Cut(trimmed, ":")
	key = strings.TrimSpace(key)
	if key == "" {
		return "", "", fmt.Errorf("toleration target %q has empty taint key", raw)
	}
	if !hasColon {
		return key, corev1.TaintEffectNoSchedule, nil
	}
	switch corev1.TaintEffect(strings.TrimSpace(effStr)) {
	case corev1.TaintEffectNoSchedule:
		return key, corev1.TaintEffectNoSchedule, nil
	case corev1.TaintEffectPreferNoSchedule:
		return key, corev1.TaintEffectPreferNoSchedule, nil
	case corev1.TaintEffectNoExecute:
		return key, corev1.TaintEffectNoExecute, nil
	default:
		return "", "", fmt.Errorf("toleration target %q: effect must be NoSchedule, PreferNoSchedule, or NoExecute", raw)
	}
}

// Compile pre-parses static quantities and sorts resource maps once for hot-path reuse.
func (o *Options) Compile() *Options {
	if o == nil {
		return nil
	}
	o.compiled = compileOptions(o)
	return o
}

func (o Options) getCompiled() *compiledOptions {
	if o.compiled != nil {
		return o.compiled
	}
	return compileOptions(&o)
}

func compileOptions(o *Options) *compiledOptions {
	c := &compiledOptions{
		gpuResourceNames: o.EffectiveGPUResourceNames(),
		gpuLabels:        o.EffectiveGPULabels(),
	}
	if s := strings.TrimSpace(o.DefaultWorkerCPU); s != "" {
		if q, err := resource.ParseQuantity(s); err == nil && q.Sign() > 0 {
			c.defaultWorkerCPU = &q
		}
	}
	if s := strings.TrimSpace(o.DefaultWorkerMemory); s != "" {
		if q, err := resource.ParseQuantity(s); err == nil && q.Sign() > 0 {
			c.defaultWorkerMemory = &q
		}
	}
	if s := strings.TrimSpace(o.DefaultSharedMemorySize); s != "" {
		if q, err := resource.ParseQuantity(s); err == nil && q.Sign() > 0 {
			c.defaultSharedMemorySize = &q
		}
	}
	if len(o.TolerationByResource) > 0 {
		c.tolerations = make([]compiledToleration, 0, len(o.TolerationByResource))
		for _, resKey := range sortedKeys(o.TolerationByResource) {
			taintKey, effect, err := ParseTolerationTarget(o.TolerationByResource[resKey])
			if err != nil {
				continue
			}
			c.tolerations = append(c.tolerations, compiledToleration{
				resName: corev1.ResourceName(resKey),
				tol: corev1.Toleration{
					Key:      taintKey,
					Operator: corev1.TolerationOpExists,
					Effect:   effect,
				},
			})
		}
	}
	if len(o.DefaultEnvByResource) > 0 {
		c.defaultEnvs = make([]compiledResourceEnv, 0, len(o.DefaultEnvByResource))
		for _, resKey := range sortedKeys(o.DefaultEnvByResource) {
			envMap := o.DefaultEnvByResource[resKey]
			if len(envMap) == 0 {
				continue
			}
			envs := make([]corev1.EnvVar, 0, len(envMap))
			for _, k := range sortedKeys(envMap) {
				if naming.IsCoreReservedEnv(k) {
					continue
				}
				envs = append(envs, corev1.EnvVar{Name: k, Value: envMap[k]})
			}
			if len(envs) > 0 {
				c.defaultEnvs = append(c.defaultEnvs, compiledResourceEnv{
					resName: corev1.ResourceName(resKey),
					envs:    envs,
				})
			}
		}
	}
	return c
}

// EffectiveGPUResourceNames returns configured accelerator resource names or the default ["nvidia.com/gpu"].
func (o Options) EffectiveGPUResourceNames() []string {
	if len(o.GPUResourceNames) > 0 {
		return o.GPUResourceNames
	}
	return []string{string(GPUKey)}
}

// EffectiveGPULabels returns configured GPU model node labels (read-only observation) or the default.
func (o Options) EffectiveGPULabels() []string {
	if len(o.GPULabels) > 0 {
		return o.GPULabels
	}
	return []string{GPULabel}
}

// IsAllowedPassthroughLabel reports whether label key k may be forwarded to child objects.
func IsAllowedPassthroughLabel(k string, prefixes []string) bool {
	if strings.HasPrefix(k, KueuePrefix) {
		return validation.IsAllowedKueueLabel(k)
	}
	if strings.HasPrefix(k, validation.TrainingPrefix) {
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
func QueueName(task *trainingv1alpha1.TrainTask, opts Options) string {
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
	RunID                     int32
	Round                     int32
	RestartCount              int32
	ExcludedNodes             []string
	RecoveringFromNodeFailure bool
}

// JobSetName returns the deterministic DNS-1035-safe JobSet name for a round,
// dynamically reserving character budget for the longest role pod name
// (<jobSetName>-<roleName>-0-<maxPodIndex>-abcde <= 63).
func JobSetName(task *trainingv1alpha1.TrainTask, r Round) string {
	suffix := fmt.Sprintf("r%d-%d", r.RunID, r.Round)
	maxRoleOverhead := 0
	if task != nil {
		for i := range task.Spec.Roles {
			role := &task.Spec.Roles[i]
			maxIdx := max(int(role.Replicas)-1, 0)
			// "-" + roleName + "-0-" + maxPodIndex + "-abcde"
			overhead := len(role.Name) + len(strconv.Itoa(maxIdx)) + 10
			if overhead > maxRoleOverhead {
				maxRoleOverhead = overhead
			}
		}
	}
	limit := naming.MaxDNSLabelLen
	if maxRoleOverhead > 0 {
		limit = max(naming.MaxDNSLabelLen-maxRoleOverhead, 16)
	}
	taskName := ""
	if task != nil {
		taskName = task.Name
	}
	return naming.QualifiedNameWithLimit(taskName, suffix, limit)
}

// RoleHostAddr returns the deterministic JobSet headless DNS address for role index i.
func RoleHostAddr(jobSetName, roleName string, index int32) string {
	return fmt.Sprintf("%s-%s-0-%d.%s", jobSetName, roleName, index, jobSetName)
}

// EffectiveLeaderRole returns spec.leaderRole if set, else spec.roles[0].name.
func EffectiveLeaderRole(task *trainingv1alpha1.TrainTask) string {
	if task == nil {
		return ""
	}
	return task.Spec.EffectiveLeaderRole()
}

// MasterPort returns the effective rendezvous port for a task.
func MasterPort(spec *trainingv1alpha1.TrainTaskSpec, opts Options) string {
	if spec.MasterPort != nil && *spec.MasterPort > 0 {
		return strconv.Itoa(int(*spec.MasterPort))
	}
	if opts.DefaultMasterPort > 0 {
		return strconv.Itoa(int(opts.DefaultMasterPort))
	}
	return MASTERPort
}

// ExtractRoleGPUs returns the integer accelerator count found in res according to opts.
func ExtractRoleGPUs(res corev1.ResourceList, opts Options) int32 {
	if len(res) == 0 {
		return 0
	}
	gpuNames := opts.EffectiveGPUResourceNames()
	for _, name := range gpuNames {
		if qty, ok := res[corev1.ResourceName(name)]; ok && qty.Sign() > 0 {
			return int32(qty.Value())
		}
	}
	for k, qty := range res {
		if qty.Sign() > 0 && validation.IsAcceleratorResourceName(k, gpuNames) {
			return int32(qty.Value())
		}
	}
	return 0
}

// InferRoleGPUType derives a read-only GPU model label from nodeSelector when the role uses GPUs.
func InferRoleGPUType(nodeSelector map[string]string, hasGPU bool, opts Options) string {
	if !hasGPU || len(nodeSelector) == 0 {
		return ""
	}
	for _, key := range opts.EffectiveGPULabels() {
		if v := strings.TrimSpace(nodeSelector[key]); v != "" {
			return v
		}
	}
	return ""
}

// TotalWorkersForRound sums exact worker pods across all roles.
func TotalWorkersForRound(task *trainingv1alpha1.TrainTask) int32 {
	if task == nil {
		return 0
	}
	return task.Spec.DesiredTotalWorkers()
}

func topologyGroupHash(topoKey string) string {
	sum := sha256.Sum256([]byte(topoKey))
	return hex.EncodeToString(sum[:4])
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

// TaskSSHSecretLabels are applied to auto-generated per-task SSH keypair Secrets.
func TaskSSHSecretLabels(taskName string) map[string]string {
	return map[string]string{
		appNameLabel:      appNameValue,
		appComponentLabel: "training",
		InstanceLabel:     taskName,
		TaskLabel:         taskName,
		ManagedByLabel:    ManagedByValue,
	}
}

func sortedKeys[V any](m map[string]V) []string {
	return slices.Sorted(maps.Keys(m))
}
