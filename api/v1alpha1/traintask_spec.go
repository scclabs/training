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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// CompletionPolicy controls which roles determine round success.
// +kubebuilder:validation:Enum=All;Leader
type CompletionPolicy string

const (
	// CompletionPolicyAll requires all roles / workers to exit 0.
	CompletionPolicyAll CompletionPolicy = "All"
	// CompletionPolicyLeader marks the round Succeeded as soon as the leader role (first role) exits 0.
	CompletionPolicyLeader CompletionPolicy = "Leader"
)

// CapacityType identifies the compute billing & preemption tier of a TrainTask.
// +kubebuilder:validation:Enum=Guaranteed;Spot
type CapacityType string

const (
	CapacityGuaranteed CapacityType = "Guaranteed"
	CapacitySpot       CapacityType = "Spot"
)

// PortExposeTarget selects which pods receive traffic from an exposed port Service.
// +kubebuilder:validation:Enum=Leader;All
type PortExposeTarget string

const (
	// PortExposeTargetLeader routes Service traffic to the rank-0 / leader pod of the role (default).
	PortExposeTargetLeader PortExposeTarget = "Leader"
	// PortExposeTargetAll load-balances Service traffic across all replicas of the role.
	PortExposeTargetAll PortExposeTarget = "All"
)

// WorkerResources describes the per-worker compute shape.
// Unset fields fall back to InstanceType (when instanceTypeRef is set) or operator defaults
// (gpusPerWorker=1, cpu="8", memory="32Gi") at render time without mutating spec.
// +kubebuilder:validation:XValidation:rule="!has(self.cpu) || quantity(string(self.cpu)).isGreaterThan(quantity('0'))",message="resources.cpu must be a valid quantity greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.memory) || quantity(string(self.memory)).isGreaterThan(quantity('0'))",message="resources.memory must be a valid quantity greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.ephemeralStorage) || quantity(string(self.ephemeralStorage)).isGreaterThan(quantity('0'))",message="resources.ephemeralStorage must be a valid quantity greater than zero"
type WorkerResources struct {
	// GPUsPerWorker is the number of GPUs attached to every worker.
	// Defaults to 1 when unset and no InstanceType is applied; set explicitly to 0 for CPU-only workers.
	// +optional
	// +kubebuilder:validation:Minimum=0
	GPUsPerWorker *int32 `json:"gpusPerWorker,omitempty"`

	// CPU is the CPU request/limit per worker, e.g. "16" or 16.
	// Defaults to "8" when unset and no InstanceType is applied.
	// +optional
	CPU *resource.Quantity `json:"cpu,omitempty"`

	// Memory is the memory request/limit per worker, e.g. "64Gi".
	// Defaults to "32Gi" when unset and no InstanceType is applied.
	// +optional
	Memory *resource.Quantity `json:"memory,omitempty"`

	// EphemeralStorage optionally sets the local ephemeral storage request/limit per worker, e.g. "50Gi".
	// Overrides any flavor default when explicitly set.
	// +optional
	EphemeralStorage *resource.Quantity `json:"ephemeralStorage,omitempty"`
}

// EffectiveGPUsPerWorker returns the configured GPU count, defaulting to 1 when unset.
func (r WorkerResources) EffectiveGPUsPerWorker() int32 {
	if r.GPUsPerWorker == nil {
		return 1
	}
	return *r.GPUsPerWorker
}

// IsEmpty reports whether no resource field is explicitly set.
func (r WorkerResources) IsEmpty() bool {
	return r.GPUsPerWorker == nil && r.CPU == nil && r.Memory == nil && r.EphemeralStorage == nil
}

// HasFlavorOverriddenFields reports whether any field superseded by InstanceType
// (gpusPerWorker, cpu, or memory) is explicitly set.
func (r WorkerResources) HasFlavorOverriddenFields() bool {
	return r.GPUsPerWorker != nil || r.CPU != nil || r.Memory != nil
}

// SemanticEqual compares two WorkerResources values using Kubernetes Quantity semantics
// (so "1000m" == "1" and "1024Mi" == "1Gi").
func (r WorkerResources) SemanticEqual(other WorkerResources) bool {
	return int32PtrEqual(r.GPUsPerWorker, other.GPUsPerWorker) &&
		quantityPtrEqual(r.CPU, other.CPU) &&
		quantityPtrEqual(r.Memory, other.Memory) &&
		quantityPtrEqual(r.EphemeralStorage, other.EphemeralStorage)
}

func int32PtrEqual(a, b *int32) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func quantityPtrEqual(a, b *resource.Quantity) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Cmp(*b) == 0
}

// ContainerPortSpec exposes a container port on workers and optionally creates a Service
// targeting the leader / rank-0 pod (or all role pods) for TensorBoard, Ray Dashboard, or profiling.
// +kubebuilder:validation:XValidation:rule="!has(self.exposeTarget) || (has(self.expose) && self.expose)",message="exposeTarget requires expose=true"
type ContainerPortSpec struct {
	// Name uniquely identifies the port within the task (RFC-1123 label, <=15 chars).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=15
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// ContainerPort is the TCP/UDP port number inside the container (1-65535).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	ContainerPort int32 `json:"containerPort"`

	// Protocol defaults to TCP.
	// +optional
	// +kubebuilder:validation:Enum=TCP;UDP
	Protocol corev1.Protocol `json:"protocol,omitempty"`

	// AppProtocol optionally names the application protocol (e.g. "http", "https", "grpc", "tcp", "ssh"),
	// propagated to ServicePort.appProtocol and used as the URL scheme in status.endpoints[].
	// +optional
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9.+]*[a-z0-9])?$`
	AppProtocol string `json:"appProtocol,omitempty"`

	// Expose creates a ClusterIP Service exposing this port.
	// +optional
	Expose bool `json:"expose,omitempty"`

	// ExposeTarget selects whether the created Service targets only the rank-0 / leader pod ("Leader", default)
	// or load-balances across all replicas of the role ("All"). Only valid when Expose is true.
	// +optional
	ExposeTarget PortExposeTarget `json:"exposeTarget,omitempty"`
}

// EffectiveExposeTarget returns Leader unless All is explicitly requested.
func (p ContainerPortSpec) EffectiveExposeTarget() PortExposeTarget {
	if p.ExposeTarget == PortExposeTargetAll {
		return PortExposeTargetAll
	}
	return PortExposeTargetLeader
}

// RoleSpec defines one heterogeneous role inside a multi-role TrainTask (e.g. head/worker,
// actor/rollout/reference, launcher/worker, ps/worker).
// +kubebuilder:validation:XValidation:rule="self.name != 'role' && self.name != 'pet' && !self.name.startsWith('pet-')",message="role.name cannot collide with reserved platform environment prefixes (role, pet, pet-*)"
// +kubebuilder:validation:XValidation:rule="!(has(self.command) && size(self.command) > 0 && has(self.script) && size(self.script) > 0)",message="role.command and role.script are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!has(self.workingDir) || size(self.workingDir) == 0 || (self.workingDir.startsWith('/') && !self.workingDir.contains('..'))",message="role.workingDir must be an absolute path without '..'"
// +kubebuilder:validation:XValidation:rule="!has(self.env) || self.env.all(e, !(e.name in ['TASK_ID','RUN_ID','RESTART_COUNT','NNODES','NODE_RANK','MASTER_ADDR','MASTER_PORT','CHECKPOINT_DIR','ROLE_NAME','ROLE_INDEX','ROLE_REPLICAS','ROLE_LEADER_ADDR','TOTAL_WORKERS','LEADER_ADDR','JOBSET_DNS_SUBDOMAIN']) && !e.name.startsWith('PET_'))",message="role.env cannot override reserved platform variables or PET_* variables"
// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each role.envFrom entry must set exactly one of configMapRef or secretRef"
type RoleSpec struct {
	// Name uniquely identifies the role (e.g. "head", "worker", "actor", "rollout").
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Replicas is the number of pods for this role (1-256).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	Replicas int32 `json:"replicas"`

	// CompletionRequired explicitly marks whether this role must exit 0 for the round to succeed.
	// When set on any role, only roles with completionRequired=true determine round completion
	// (cannot be combined with spec.completionPolicy=Leader).
	// +optional
	CompletionRequired *bool `json:"completionRequired,omitempty"`

	// Image overrides spec.image for this role.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image,omitempty"`

	// Command overrides spec.command / spec.script for this role (joined with newlines and run via POSIX shell).
	// Mutually exclusive with role.script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Script overrides spec.command / spec.script for this role as a single POSIX shell script string.
	// Mutually exclusive with role.command.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	Script string `json:"script,omitempty"`

	// WorkingDir overrides spec.workingDir for this role.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	WorkingDir string `json:"workingDir,omitempty"`

	// Resources overrides spec.resources for this role (unset sub-fields inherit from spec.resources).
	// +optional
	Resources *WorkerResources `json:"resources,omitempty"`

	// GPUType overrides spec.gpuType for this role.
	// +optional
	GPUType string `json:"gpuType,omitempty"`

	// InstanceTypeRef overrides spec.instanceTypeRef for this role.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	InstanceTypeRef string `json:"instanceTypeRef,omitempty"`

	// RDMA overrides spec.rdma for this role.
	// +optional
	RDMA *bool `json:"rdma,omitempty"`

	// Ports exposes ports on this role's containers.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	Ports []ContainerPortSpec `json:"ports,omitempty"`

	// Env appends/overrides role-specific environment variables.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=128
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom appends role-specific ConfigMap or Secret environment sources.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// NodeSelector merges role-specific node selector constraints.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations appends role-specific tolerations.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
}

// SidecarSpec defines a restricted native Kubernetes sidecar container (restartPolicy=Always
// initContainer) that runs alongside the worker and terminates cleanly when the main container exits.
// +kubebuilder:validation:XValidation:rule="!(has(self.leaderOnly) && self.leaderOnly && has(self.roles) && size(self.roles) > 0)",message="sidecar.leaderOnly and sidecar.roles are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!has(self.cpu) || (quantity(string(self.cpu)).isGreaterThan(quantity('0')) && !quantity(string(self.cpu)).isGreaterThan(quantity('8')))",message="sidecar.cpu must be > 0 and <= 8"
// +kubebuilder:validation:XValidation:rule="!has(self.memory) || (quantity(string(self.memory)).isGreaterThan(quantity('0')) && !quantity(string(self.memory)).isGreaterThan(quantity('32Gi')))",message="sidecar.memory must be > 0 and <= 32Gi"
// +kubebuilder:validation:XValidation:rule="!has(self.env) || self.env.all(e, !(e.name in ['TASK_ID','RUN_ID','RESTART_COUNT','NNODES','NODE_RANK','MASTER_ADDR','MASTER_PORT','CHECKPOINT_DIR','ROLE_NAME','ROLE_INDEX','ROLE_REPLICAS','ROLE_LEADER_ADDR','TOTAL_WORKERS','LEADER_ADDR','JOBSET_DNS_SUBDOMAIN']) && !e.name.startsWith('PET_'))",message="sidecar.env cannot override reserved platform variables or PET_* variables"
type SidecarSpec struct {
	// Name identifies the sidecar container within the pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Image is the container image for the sidecar.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Command is the startup command lines executed via the image's POSIX shell.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command"`

	// Ports optionally exposes ports served by the sidecar (e.g. TensorBoard :6006).
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=8
	Ports []ContainerPortSpec `json:"ports,omitempty"`

	// Env injects extra environment variables into the sidecar container.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// CPU optionally caps CPU limit (default "1", max "8").
	// +optional
	CPU *resource.Quantity `json:"cpu,omitempty"`

	// Memory optionally caps memory limit (default "2Gi", max "32Gi").
	// +optional
	Memory *resource.Quantity `json:"memory,omitempty"`

	// LeaderOnly runs this sidecar only on the leader / rank-0 role when multi-role is configured.
	// Mutually exclusive with Roles.
	// +optional
	LeaderOnly bool `json:"leaderOnly,omitempty"`

	// Roles restricts this sidecar to the listed multi-role names in spec.roles[].
	// Mutually exclusive with LeaderOnly.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	Roles []string `json:"roles,omitempty"`
}

// DebugSpec configures failure inspection ("hold-on-failure") behavior.
type DebugSpec struct {
	// RetainOnFailureSeconds keeps a failed worker container alive for up to this
	// duration (0 or 60-14400s) so engineers can exec in to inspect core dumps, logs, or GPU state.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=14400
	// +kubebuilder:validation:XValidation:rule="self == 0 || (self >= 60 && self <= 14400)",message="retainOnFailureSeconds must be 0 or between 60 and 14400"
	RetainOnFailureSeconds int64 `json:"retainOnFailureSeconds,omitempty"`

	// ReleaseToken is an edge-triggered declarative token that ends an active DebugHolding window
	// early without disabling failure retention on subsequent rounds. Set to any new non-empty value
	// different from status.observedDebugReleaseToken.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	ReleaseToken string `json:"releaseToken,omitempty"`

	// Release ends an active DebugHolding window early (deprecated: prefer releaseToken so
	// subsequent auto-restarted rounds continue to retain on failure).
	// +optional
	Release bool `json:"release,omitempty"`
}

// TrainTaskVolume defines a volume mount attached to every worker container,
// aligned 1:1 with devbox.scclabs.dev/v1alpha1 DevBoxVolume.
// +kubebuilder:validation:XValidation:rule="!['dshm', 'shm'].exists(r, r == self.name)",message="volumes[].name uses a reserved operator volume name"
// +kubebuilder:validation:XValidation:rule="(has(self.persistentVolumeClaim) ? 1 : 0) + (has(self.secret) ? 1 : 0) + (has(self.configMap) ? 1 : 0) + (has(self.emptyDir) ? 1 : 0) == 1",message="volumes[] must specify exactly one of persistentVolumeClaim, secret, configMap, or emptyDir"
// +kubebuilder:validation:XValidation:rule="!has(self.persistentVolumeClaim) || (has(self.persistentVolumeClaim.claimName) && self.persistentVolumeClaim.claimName.size() > 0)",message="volumes[].persistentVolumeClaim.claimName is required"
// +kubebuilder:validation:XValidation:rule="!has(self.secret) || (has(self.secret.secretName) && self.secret.secretName.size() > 0)",message="volumes[].secret.secretName is required"
// +kubebuilder:validation:XValidation:rule="!has(self.configMap) || (has(self.configMap.name) && self.configMap.name.size() > 0)",message="volumes[].configMap.name is required"
// +kubebuilder:validation:XValidation:rule="!has(self.emptyDir) || !has(self.emptyDir.medium) || size(self.emptyDir.medium) == 0 || self.emptyDir.medium == 'Memory'",message="volumes[].emptyDir.medium must be empty or Memory (HugePages is forbidden)"
// +kubebuilder:validation:XValidation:rule="!has(self.emptyDir) || !has(self.emptyDir.medium) || self.emptyDir.medium != 'Memory' || has(self.emptyDir.sizeLimit)",message="volumes[].emptyDir.sizeLimit is required when medium is Memory"
// +kubebuilder:validation:XValidation:rule="!has(self.subPath) || size(self.subPath) == 0 || (!self.subPath.startsWith('/') && !self.subPath.endsWith('/') && !self.subPath.contains('//') && !self.subPath.split('/').exists(seg, seg == '.' || seg == '..'))",message="volumes[].subPath must be a clean relative path without leading/trailing '/', '//', '.' or '..'"
// +kubebuilder:validation:XValidation:rule="self.mountPath.startsWith('/') && self.mountPath != '/'",message="volumes[].mountPath must be a non-root absolute path"
// +kubebuilder:validation:XValidation:rule="!self.mountPath.endsWith('/') && !self.mountPath.contains('//') && !self.mountPath.split('/').exists(seg, seg == '.' || seg == '..')",message="volumes[].mountPath must be a clean normalized path without trailing '/', '//', '.' or '..'"
// +kubebuilder:validation:XValidation:rule="!['/dev/shm', '/proc', '/sys', '/dev'].exists(p, self.mountPath == p || self.mountPath.startsWith(p + '/'))",message="volumes[].mountPath must not shadow or mount inside /dev/shm or kernel pseudo-filesystem paths (/proc, /sys, /dev)"
type TrainTaskVolume struct {
	// Name identifies the volume and must follow DNS-1123 label rules.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// MountPath is where the volume is mounted inside worker containers.
	// Must be absolute, normalized, and outside operator/kernel reserved paths.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	MountPath string `json:"mountPath"`

	// SubPath mounts a single file or subdirectory from the referenced volume
	// instead of its root. Must be a clean relative path without leading '/', '..', or '//'.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	SubPath string `json:"subPath,omitempty"`

	// ReadOnly mounts the volume read-only. Setting either this field or
	// persistentVolumeClaim.readOnly mounts both the volume and mount read-only.
	// Secret and ConfigMap volumes are always mounted read-only.
	// +optional
	ReadOnly bool `json:"readOnly,omitempty"`

	// PersistentVolumeClaim references an existing claim in the same namespace.
	// +optional
	PersistentVolumeClaim *corev1.PersistentVolumeClaimVolumeSource `json:"persistentVolumeClaim,omitempty"`

	// Secret references an existing Secret in the same namespace mounted read-only
	// (defaultMode defaults to 0400 when unset).
	// +optional
	Secret *corev1.SecretVolumeSource `json:"secret,omitempty"`

	// ConfigMap references an existing ConfigMap in the same namespace mounted read-only.
	// +optional
	ConfigMap *corev1.ConfigMapVolumeSource `json:"configMap,omitempty"`

	// EmptyDir provisions an ephemeral scratch volume scoped to the Pod lifetime.
	// +optional
	EmptyDir *corev1.EmptyDirVolumeSource `json:"emptyDir,omitempty"`
}

// ModelMountSpec references an external model cache to mount read-only when the optional
// model catalog adapter is enabled.
// +kubebuilder:validation:XValidation:rule="!has(self.mountPath) || (self.mountPath != '/' && !self.mountPath.contains('..') && !['/dev/shm', '/proc', '/sys', '/dev'].exists(p, self.mountPath == p || self.mountPath.startsWith(p + '/')))",message="mountPath must be non-root, without '..', and outside /dev/shm, /proc, /sys, /dev"
type ModelMountSpec struct {
	// ModelCache is the model cache resource name to mount.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ModelCache string `json:"modelCache"`

	// MountPath is where the cache is mounted; defaults to /models/<modelCache>.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	MountPath string `json:"mountPath,omitempty"`

	// Namespace of the model cache; defaults to the TrainTask namespace.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace,omitempty"`
}

// TopologySpec controls rack/block/switch-level co-location for multi-worker jobs.
// +kubebuilder:validation:XValidation:rule="!(has(self.required) && size(self.required) > 0 && has(self.preferred) && size(self.preferred) > 0)",message="spec.topology.required and spec.topology.preferred are mutually exclusive"
type TopologySpec struct {
	// Required enforces strict placement within a single topology domain label,
	// e.g. "topology.kubernetes.io/zone" or "cloud.provider.com/topology-block".
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Required string `json:"required,omitempty"`

	// Preferred expresses a soft preference for co-location within a topology domain.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Preferred string `json:"preferred,omitempty"`
}

// CheckpointSpec coordinates graceful checkpoint flushing on preemption or stop.
// +kubebuilder:validation:XValidation:rule="self.dir != '/' && self.dir != '/dev/shm' && !self.dir.startsWith('/dev/shm/') && !self.dir.contains('..')",message="checkpoint.dir must be non-root, non-/dev/shm without '..'"
type CheckpointSpec struct {
	// Dir is the checkpoint directory inside the container (must fall under a
	// writable persistentVolumeClaim entry in spec.volumes). Injected as CHECKPOINT_DIR env var.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	Dir string `json:"dir"`

	// PreStopCommand is an optional shell command executed by kubelet's preStop
	// lifecycle hook before SIGTERM.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	PreStopCommand string `json:"preStopCommand,omitempty"`
}

// InitContainerSpec defines a restricted pre-start container that shares the worker's volumes.
// +kubebuilder:validation:XValidation:rule="!has(self.env) || self.env.all(e, !(e.name in ['TASK_ID','RUN_ID','RESTART_COUNT','NNODES','NODE_RANK','MASTER_ADDR','MASTER_PORT','CHECKPOINT_DIR','ROLE_NAME','ROLE_INDEX','ROLE_REPLICAS','ROLE_LEADER_ADDR','TOTAL_WORKERS','LEADER_ADDR','JOBSET_DNS_SUBDOMAIN']) && !e.name.startsWith('PET_'))",message="initContainer.env cannot override reserved platform variables or PET_* variables"
type InitContainerSpec struct {
	// Name identifies the init container within the pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Image is the container image for the init container.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Command is the startup command lines executed via the image's POSIX shell.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command"`

	// Env injects extra environment variables into the init container.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
}

// FaultTolerance captures the automatic restart and runtime/queue timeout configuration.
type FaultTolerance struct {
	// AutoRestart restarts the task after process failures, startup check failures
	// and node failures (default true).
	// +optional
	// +kubebuilder:default=true
	AutoRestart *bool `json:"autoRestart,omitempty"`

	// MaxRestarts bounds failure-class automatic restarts (0-100, default 10).
	// Preemptions do not consume this budget.
	// +optional
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MaxRestarts *int32 `json:"maxRestarts,omitempty"`

	// MaxPreemptions is the platform-side re-queue budget consumed by preemptions
	// (default 40).
	// +optional
	// +kubebuilder:default=40
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	MaxPreemptions *int32 `json:"maxPreemptions,omitempty"`

	// MaxNodeFailures is the infrastructure node-failure restart budget
	// (default 20). Node failures do not consume the user restart budget.
	// +optional
	// +kubebuilder:default=20
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	MaxNodeFailures *int32 `json:"maxNodeFailures,omitempty"`

	// QueueTimeoutSeconds bounds a single wait in the queue (0 disables timeout, or >= 60s; default 24h).
	// +optional
	// +kubebuilder:default=86400
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:XValidation:rule="self == 0 || self >= 60",message="queueTimeoutSeconds must be 0 (unlimited) or >= 60"
	QueueTimeoutSeconds *int64 `json:"queueTimeoutSeconds,omitempty"`

	// MaxRuntimeSeconds bounds the accumulated active runtime of one run
	// (0 disables limit, or 60-2592000s / 720h; default 168h).
	// +optional
	// +kubebuilder:default=604800
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=2592000
	// +kubebuilder:validation:XValidation:rule="self == 0 || (self >= 60 && self <= 2592000)",message="maxRuntimeSeconds must be 0 (unlimited) or between 60 and 2592000"
	MaxRuntimeSeconds *int64 `json:"maxRuntimeSeconds,omitempty"`
}

// TrainTaskSpec defines the desired state of TrainTask.
type TrainTaskSpec struct {
	// Description is a free-form note, at most 200 characters.
	// +kubebuilder:validation:MaxLength=200
	Description string `json:"description,omitempty"`

	// CompletionPolicy controls whether all roles or only the leader role must
	// exit 0 to mark the task Succeeded (defaults to All).
	// +optional
	CompletionPolicy CompletionPolicy `json:"completionPolicy,omitempty"`

	// CapacityType selects Guaranteed (default) or Spot/idle capacity tier,
	// driving Kueue priority class mapping and capacity tier labels.
	// +optional
	CapacityType CapacityType `json:"capacityType,omitempty"`

	// Image is the default training container image (required unless every role specifies its own).
	// +optional
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image,omitempty"`

	// Command is the default startup command lines joined with newlines and run via POSIX shell / bash -lc.
	// Note: unlike corev1.Container.Command, array elements are shell lines, not argv tokens;
	// prefer spec.script for multi-line shell scripts. Mutually exclusive with spec.script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Script is the default startup shell script executed via POSIX shell / bash -lc.
	// Mutually exclusive with spec.command.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	Script string `json:"script,omitempty"`

	// Workers is the number of workers (1-256, defaults to 1 when unset) for single-role jobs.
	// Cannot be set when Roles is configured.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	Workers *int32 `json:"workers,omitempty"`

	// Roles defines a heterogeneous multi-role distributed job (e.g. Ray head+worker,
	// RLHF actor+rollout+ref, MPI launcher+worker).
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=8
	Roles []RoleSpec `json:"roles,omitempty"`

	// Resources is the default per-worker compute shape.
	// +optional
	Resources WorkerResources `json:"resources,omitempty"`

	// GPUType pins workers to nodes exposing this GPU type, matched against --gpu-node-label.
	GPUType string `json:"gpuType,omitempty"`

	// InstanceTypeRef names an optional cluster-scoped compute flavor resolved via the
	// pluggable flavor adapter in memory without mutating spec.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	InstanceTypeRef string `json:"instanceTypeRef,omitempty"`

	// WorkingDir sets the container's working directory.
	// +kubebuilder:validation:MaxLength=512
	WorkingDir string `json:"workingDir,omitempty"`

	// ImagePullSecrets references secrets in the same namespace for pulling private images.
	// +kubebuilder:validation:MaxItems=16
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// ImagePullPolicy sets the image pull policy for worker containers (Always, IfNotPresent, Never).
	// +optional
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`

	// PodAnnotations adds custom annotations to rendered worker pods.
	// Reserved prefixes (kueue.x-k8s.io/, training.scclabs.dev/) are forbidden.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// NodeSelector is merged into the worker node selector.
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations are applied to every worker pod.
	// +kubebuilder:validation:MaxItems=32
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Env is injected into every worker pod as-is; never place plaintext credentials here.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=256
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +kubebuilder:validation:MaxItems=64
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// Ports exposes container ports on single-role workers and optionally creates a Service.
	// Cannot be set when Roles is configured (declare ports per role in spec.roles[].ports).
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	Ports []ContainerPortSpec `json:"ports,omitempty"`

	// Volumes mounts PVCs, Secrets, ConfigMaps, or EmptyDir scratch volumes into every worker,
	// aligned 1:1 with devbox.scclabs.dev/v1alpha1 volumes.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:XValidation:rule="self.all(v, self.filter(w, w.mountPath == v.mountPath).size() == 1)",message="volumes[].mountPath must be unique"
	Volumes []TrainTaskVolume `json:"volumes,omitempty"`

	// ModelMounts mounts external cached models read-only via the optional model catalog adapter.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	ModelMounts []ModelMountSpec `json:"modelMounts,omitempty"`

	// InitContainers defines restricted pre-start containers sharing the worker's volumes.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=4
	InitContainers []InitContainerSpec `json:"initContainers,omitempty"`

	// Sidecars defines restricted native Kubernetes sidecar containers (e.g. TensorBoard)
	// sharing task volumes and automatically stopping when the main container exits.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=4
	Sidecars []SidecarSpec `json:"sidecars,omitempty"`

	// Debug configures failure retention (hold-on-failure) for live container inspection.
	// +optional
	Debug *DebugSpec `json:"debug,omitempty"`

	// Topology configures rack/block/switch-level co-location for multi-worker jobs.
	// +optional
	Topology *TopologySpec `json:"topology,omitempty"`

	// Checkpoint configures CHECKPOINT_DIR injection and optional preStop flushing.
	// +optional
	Checkpoint *CheckpointSpec `json:"checkpoint,omitempty"`

	// ServiceAccountName overrides the worker pod ServiceAccount (requires operator opt-in).
	// +optional
	// +kubebuilder:validation:MaxLength=253
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// RuntimeClassName sets the Kubernetes RuntimeClass for worker pods.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	RuntimeClassName string `json:"runtimeClassName,omitempty"`

	// RDMA explicitly enables or disables RDMA devices and networking.
	// Nil inherits from flavor RDMA (or auto-enables for standalone workers > 1 && gpusPerWorker >= 8).
	// +optional
	RDMA *bool `json:"rdma,omitempty"`

	// MasterPort overrides the rendezvous port injected as MASTER_PORT (default 29500).
	// +optional
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	MasterPort *int32 `json:"masterPort,omitempty"`

	// TerminationGracePeriodSeconds sets the pod graceful shutdown window
	// (default 30s; 120s when checkpoint is set) to flush checkpoints on preemption or stop.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`

	// TTLSecondsAfterFinished cleans up finished round resources (JobSet, Pods, Services)
	// this many seconds after CompletionTime while keeping the TrainTask status.
	// +optional
	// +kubebuilder:validation:Minimum=0
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`

	// FaultTolerance configures automatic restarts and runtime/queue limits.
	// +kubebuilder:default={}
	FaultTolerance FaultTolerance `json:"faultTolerance,omitempty"`

	// ExcludedNodes declares user-excluded node hostnames (mutable within a runID).
	// Newly added nodes hosting active pods trigger a NodeFailure reschedule and optional
	// user-sourced fault report.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	ExcludedNodes []string `json:"excludedNodes,omitempty"`

	// ResumeToken declaratively continues a terminal task (Failed/Interrupted/Succeeded)
	// within the same RunID, preserving accumulated runtime while resetting fault budgets
	// and auto-excluded nodes. Set to any new non-empty value different from status.observedResumeToken.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	ResumeToken string `json:"resumeToken,omitempty"`

	// RunID is the user-facing run identifier. It starts at 1, stays unchanged
	// across automatic restarts and continue operations, and increments on re-run.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	RunID int32 `json:"runID,omitempty"`

	// Suspend stops the underlying JobSet and releases workers without deleting
	// the task; clearing Suspend resumes execution under the same RunID.
	Suspend bool `json:"suspend,omitempty"`
}
