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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// TrainTaskPhase is the lifecycle phase of a TrainTask:
// Queued, Starting, Running, DebugHolding, Recovering, Succeeded, Failed, Stopped, Interrupted.
type TrainTaskPhase string

const (
	// PhaseQueued means the task is waiting for resources (排队中).
	PhaseQueued TrainTaskPhase = "Queued"
	// PhaseStarting means resources are allocated and workers are being created (启动中).
	PhaseStarting TrainTaskPhase = "Starting"
	// PhaseRunning means all workers execute the startup command (运行中).
	PhaseRunning TrainTaskPhase = "Running"
	// PhaseDebugHolding means a worker exited non-zero and is retained alive for live inspection (保留现场中).
	PhaseDebugHolding TrainTaskPhase = "DebugHolding"
	// PhaseRecovering means the current round ended and the operator is preparing the next one (恢复中).
	PhaseRecovering TrainTaskPhase = "Recovering"
	// PhaseSucceeded means the task completed successfully (成功).
	PhaseSucceeded TrainTaskPhase = "Succeeded"
	// PhaseFailed means the task will not be restarted, or max runtime was reached (失败).
	PhaseFailed TrainTaskPhase = "Failed"
	// PhaseStopped means the user stopped the task (已停止).
	PhaseStopped TrainTaskPhase = "Stopped"
	// PhaseInterrupted means the task was preempted or queue-timed-out and will not restart (已中断).
	PhaseInterrupted TrainTaskPhase = "Interrupted"
)

// TrainFramework selects the distributed runtime topology and injected coordination variables.
// +kubebuilder:validation:Enum=PyTorch;Ray;MPI;Plain
type TrainFramework string

const (
	FrameworkPyTorch TrainFramework = "PyTorch"
	FrameworkRay     TrainFramework = "Ray"
	FrameworkMPI     TrainFramework = "MPI"
	FrameworkPlain   TrainFramework = "Plain"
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

// End reasons recorded on a run segment and in status.message.
const (
	ReasonSucceeded             = "Succeeded"
	ReasonExitCode              = "ExitCode"
	ReasonPreempted             = "Preempted"
	ReasonNodeFailure           = "NodeFailure"
	ReasonPreflightFailed       = "PreflightFailed"
	ReasonStartupCheckFailed    = "StartupCheckFailed"
	ReasonMaxRuntimeExceeded    = "MaxRuntimeExceeded"
	ReasonRestartsExhausted     = "RestartsExhausted"
	ReasonPreemptionsExhausted  = "PreemptionsExhausted"
	ReasonNodeFailuresExhausted = "NodeFailuresExhausted"
	ReasonQueueTimeout          = "QueueTimeout"
	ReasonUserStopped           = "UserStopped"
	ReasonStallDetected         = "StallDetected"
	ReasonGPUIdleDetected       = "GPUIdleDetected"
	ReasonDebugHolding          = "DebugHolding"
)

// Starting steps shown next to the Starting phase.
const (
	StepAllocatingResources = "AllocatingResources"
	StepPullingImage        = "PullingImage"
	StepMountingStorage     = "MountingStorage"
	StepPreflightCheck      = "PreflightCheck"
	StepStartingContainers  = "StartingContainers"
)

// WorkerResources describes the per-worker compute shape.
type WorkerResources struct {
	// GPUsPerWorker is the number of GPUs attached to every worker.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	GPUsPerWorker int32 `json:"gpusPerWorker"`

	// CPU is the CPU request/limit per worker, e.g. "16".
	// +kubebuilder:default="8"
	CPU string `json:"cpu,omitempty"`

	// Memory is the memory request/limit per worker, e.g. "64Gi".
	// +kubebuilder:default="32Gi"
	Memory string `json:"memory,omitempty"`
}

// ContainerPortSpec exposes a container port on workers and optionally creates a Service
// targeting the leader / rank-0 pod for TensorBoard, Ray Dashboard, or profiling.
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

	// Expose creates a ClusterIP Service pointing at the rank-0 / leader pod of this role.
	// +optional
	Expose bool `json:"expose,omitempty"`
}

// RoleSpec defines one heterogeneous role inside a multi-role TrainTask (e.g. head/worker,
// actor/rollout/reference, launcher/worker, ps/worker).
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

	// Image overrides spec.image for this role.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image,omitempty"`

	// Command overrides spec.command for this role.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Resources overrides spec.resources for this role.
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
	// +kubebuilder:validation:MaxItems=16
	Ports []ContainerPortSpec `json:"ports,omitempty"`

	// Env appends/overrides role-specific environment variables.
	// +optional
	// +kubebuilder:validation:MaxItems=128
	Env []corev1.EnvVar `json:"env,omitempty"`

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
	// +kubebuilder:validation:MaxItems=8
	Ports []ContainerPortSpec `json:"ports,omitempty"`

	// Env injects extra environment variables into the sidecar container.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// CPU optionally caps CPU limit (default "1", max "8").
	// +optional
	CPU string `json:"cpu,omitempty"`

	// Memory optionally caps memory limit (default "2Gi", max "32Gi").
	// +optional
	Memory string `json:"memory,omitempty"`

	// LeaderOnly runs this sidecar only on the leader / rank-0 role when multi-role is configured.
	// +optional
	LeaderOnly bool `json:"leaderOnly,omitempty"`
}

// DebugSpec configures failure inspection ("hold-on-failure") behavior.
type DebugSpec struct {
	// RetainOnFailureSeconds keeps a failed worker container alive for up to this
	// duration (60-14400s) so engineers can exec in to inspect core dumps, logs, or GPU state.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=14400
	RetainOnFailureSeconds int64 `json:"retainOnFailureSeconds,omitempty"`

	// Release ends an active DebugHolding window early and transitions the failed round
	// into normal recovery or terminal failure handling.
	// +optional
	Release bool `json:"release,omitempty"`
}

// PreflightCheckSpec runs lightweight environment checks before executing the training command.
// Failures during preflight are attributed to infrastructure (NodeFailure) rather than user restarts.
type PreflightCheckSpec struct {
	// Enabled turns on the pre-start environment verification init container.
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// CheckGPU verifies GPU device visibility matches requested gpusPerWorker (defaults true when gpus > 0).
	// +optional
	CheckGPU *bool `json:"checkGPU,omitempty"`

	// CheckRDMA verifies RDMA HCA device presence under /sys/class/infiniband (defaults true when RDMA enabled).
	// +optional
	CheckRDMA *bool `json:"checkRDMA,omitempty"`

	// CheckStorage verifies sharedStorage and checkpoint mount paths are accessible and writable as configured.
	// +optional
	CheckStorage *bool `json:"checkStorage,omitempty"`

	// CustomCommand executes an additional user-supplied POSIX shell preflight command.
	// +optional
	// +kubebuilder:validation:MaxLength=1024
	CustomCommand string `json:"customCommand,omitempty"`

	// TimeoutSeconds bounds preflight execution duration (10-600s, default 120s).
	// +optional
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=600
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
}

// ElasticSpec enables elastic worker scaling (minWorkers..maxWorkers) for PyTorch c10d jobs.
// +kubebuilder:validation:XValidation:rule="self.maxWorkers >= self.minWorkers",message="spec.elastic.maxWorkers must be >= spec.elastic.minWorkers"
type ElasticSpec struct {
	// MinWorkers is the minimum healthy worker count required to continue training.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	MinWorkers int32 `json:"minWorkers"`

	// MaxWorkers is the target initial and maximum worker count.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	MaxWorkers int32 `json:"maxWorkers"`
}

// DatasetMountSpec mounts an object-storage dataset (S3/TOS URI via CSI) or PVC read-only by default.
// +kubebuilder:validation:XValidation:rule="(has(self.uri) && size(self.uri) > 0) != (has(self.claimName) && size(self.claimName) > 0)",message="exactly one of uri or claimName must be set"
// +kubebuilder:validation:XValidation:rule="!has(self.mountPath) || (self.mountPath != '/' && self.mountPath != '/dev/shm' && !self.mountPath.startsWith('/dev/shm/') && !self.mountPath.contains('..'))",message="mountPath must be non-root, non-/dev/shm without '..'"
// +kubebuilder:validation:XValidation:rule="!has(self.subPath) || (!self.subPath.startsWith('/') && !self.subPath.contains('..'))",message="subPath must be relative without '..'"
type DatasetMountSpec struct {
	// Name uniquely identifies the dataset mount (default mountPath becomes /datasets/<name>).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// URI is an object-storage location (e.g. s3://bucket/prefix or tos://bucket/prefix) mounted via CSI.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	URI string `json:"uri,omitempty"`

	// ClaimName references a PVC directly when datasets are backed by a PersistentVolumeClaim.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	ClaimName string `json:"claimName,omitempty"`

	// MountPath inside worker containers; defaults to /datasets/<name>.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	MountPath string `json:"mountPath,omitempty"`

	// SubPath is an optional relative sub-directory inside the dataset volume.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	SubPath string `json:"subPath,omitempty"`

	// ReadOnly mounts the dataset read-only (defaults to true).
	// +optional
	ReadOnly *bool `json:"readOnly,omitempty"`

	// SecretRef names a same-namespace Secret passed to the CSI driver via nodePublishSecretRef.
	// The controller never reads this Secret directly.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	SecretRef string `json:"secretRef,omitempty"`
}

// ModelMountSpec references a warmed ModelHub cache to mount read-only.
// +kubebuilder:validation:XValidation:rule="!has(self.mountPath) || (self.mountPath != '/' && self.mountPath != '/dev/shm' && !self.mountPath.startsWith('/dev/shm/') && !self.mountPath.contains('..'))",message="mountPath must be non-root, non-/dev/shm without '..'"
type ModelMountSpec struct {
	// ModelCache is the ModelCache name to mount.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ModelCache string `json:"modelCache"`

	// MountPath is where the cache is mounted; defaults to /models/<modelCache>.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	MountPath string `json:"mountPath,omitempty"`

	// Namespace of the ModelCache; defaults to the TrainTask namespace.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace,omitempty"`
}

// ResolvedModelMount records the mount coordinates a ModelCache resolved to.
type ResolvedModelMount struct {
	ModelCache string `json:"modelCache"`
	ClaimName  string `json:"claimName"`
	MountPath  string `json:"mountPath"`
	SubPath    string `json:"subPath,omitempty"`
}

// StorageMount mounts a PVC into every worker.
// +kubebuilder:validation:XValidation:rule="self.mountPath != '/' && self.mountPath != '/dev/shm' && !self.mountPath.startsWith('/dev/shm/') && !self.mountPath.contains('..')",message="mountPath must be non-root, non-/dev/shm without '..'"
// +kubebuilder:validation:XValidation:rule="!has(self.subPath) || (!self.subPath.startsWith('/') && !self.subPath.contains('..'))",message="subPath must be relative without '..'"
type StorageMount struct {
	// ClaimName is the PVC to mount.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ClaimName string `json:"claimName"`

	// MountPath must be an absolute path.
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	MountPath string `json:"mountPath"`

	// ReadOnly mounts the volume read-only.
	// +kubebuilder:default=false
	ReadOnly bool `json:"readOnly,omitempty"`

	// SubPath is an optional sub-directory of the volume.
	// +kubebuilder:validation:MaxLength=512
	SubPath string `json:"subPath,omitempty"`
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

// StallDetectionSpec configures active hang and low-GPU-utilization detection while Running.
type StallDetectionSpec struct {
	// Enabled turns on active hang / GPU-idle detection while the task is Running.
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// LogInactivitySeconds triggers recovery when workers produce no log output
	// for this duration (minimum 60s, default 1800s).
	// +optional
	// +kubebuilder:default=1800
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=86400
	LogInactivitySeconds int64 `json:"logInactivitySeconds,omitempty"`

	// MinGPUUtilizationPercent optionally enables DCGM/Prometheus GPU idle governance:
	// if all task GPUs remain strictly below this SM utilization percentage (1-100) for
	// GPUIdleDurationSeconds, the configured Action is taken.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	MinGPUUtilizationPercent *int32 `json:"minGPUUtilizationPercent,omitempty"`

	// GPUIdleDurationSeconds is the sustained low-utilization window before triggering
	// GPU idle action (minimum 60s, default 1800s).
	// +optional
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=86400
	GPUIdleDurationSeconds int64 `json:"gpuIdleDurationSeconds,omitempty"`

	// Action controls how a confirmed stall or GPU idle condition is handled:
	// "Restart" (default), "Fail", or "Warn" (emits condition & Warning event only).
	// +optional
	// +kubebuilder:default="Restart"
	// +kubebuilder:validation:Enum=Warn;Restart;Fail
	Action string `json:"action,omitempty"`
}

// CheckpointSpec coordinates graceful checkpoint flushing on preemption or stop.
// +kubebuilder:validation:XValidation:rule="self.dir != '/' && self.dir != '/dev/shm' && !self.dir.startsWith('/dev/shm/') && !self.dir.contains('..')",message="checkpoint.dir must be non-root, non-/dev/shm without '..'"
type CheckpointSpec struct {
	// Dir is the checkpoint directory inside the container (must fall under a
	// writable sharedStorage mountPath). Injected as CHECKPOINT_DIR env var.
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

// ConfigMount mounts a ConfigMap or Secret as read-only files in every worker.
// +kubebuilder:validation:XValidation:rule="(has(self.configMapName) && size(self.configMapName) > 0) != (has(self.secretName) && size(self.secretName) > 0)",message="exactly one of configMapName or secretName must be set"
// +kubebuilder:validation:XValidation:rule="self.mountPath != '/' && self.mountPath != '/dev/shm' && !self.mountPath.startsWith('/dev/shm/') && !self.mountPath.contains('..')",message="mountPath must be non-root, non-/dev/shm without '..'"
type ConfigMount struct {
	// ConfigMapName references a ConfigMap in the same namespace.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	ConfigMapName string `json:"configMapName,omitempty"`

	// SecretName references a Secret in the same namespace (mounted read-only, default mode 0400).
	// +optional
	// +kubebuilder:validation:MaxLength=253
	SecretName string `json:"secretName,omitempty"`

	// MountPath must be an absolute path.
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	MountPath string `json:"mountPath"`

	// Items optionally projects specific keys to relative paths.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	Items []corev1.KeyToPath `json:"items,omitempty"`

	// DefaultMode sets file permissions (0-0777). Defaults to 0400 for Secrets and 0444 for ConfigMaps.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=511
	DefaultMode *int32 `json:"defaultMode,omitempty"`
}

// ScratchMount mounts a per-pod EmptyDir volume for local ephemeral data.
// +kubebuilder:validation:XValidation:rule="self.mountPath != '/' && self.mountPath != '/dev/shm' && !self.mountPath.startsWith('/dev/shm/') && !self.mountPath.contains('..')",message="mountPath must be non-root, non-/dev/shm without '..'"
type ScratchMount struct {
	// MountPath must be an absolute path.
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	MountPath string `json:"mountPath"`

	// Medium selects "" (node disk/NVMe) or "Memory".
	// +optional
	// +kubebuilder:validation:Enum="";Memory
	Medium corev1.StorageMedium `json:"medium,omitempty"`

	// SizeLimit optionally caps the scratch volume size.
	// +optional
	SizeLimit *resource.Quantity `json:"sizeLimit,omitempty"`
}

// InitContainerSpec defines a restricted pre-start container that shares the worker's volumes.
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
	// +kubebuilder:validation:MaxItems=64
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
}

// FaultTolerance captures the automatic restart configuration.
type FaultTolerance struct {
	// AutoRestart restarts the task after process failures, startup check failures
	// and node failures.
	// +optional
	// +kubebuilder:default=true
	AutoRestart bool `json:"autoRestart"`

	// MaxRestarts bounds failure-class automatic restarts (0-100, default 10).
	// Preemptions do not consume this budget.
	// +optional
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MaxRestarts int32 `json:"maxRestarts"`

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

	// QueueTimeoutSeconds bounds a single wait in the queue (default 24h).
	// +kubebuilder:default=86400
	// +kubebuilder:validation:Minimum=60
	QueueTimeoutSeconds int64 `json:"queueTimeoutSeconds,omitempty"`

	// MaxRuntimeSeconds bounds the accumulated metered time of one run
	// (1-720 hours, default 168h).
	// +kubebuilder:default=604800
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=2592000
	MaxRuntimeSeconds int64 `json:"maxRuntimeSeconds,omitempty"`

	// StallDetection configures active hang and GPU-idle detection while the task is Running.
	// +optional
	StallDetection *StallDetectionSpec `json:"stallDetection,omitempty"`
}

// TrainTaskSpec defines the desired state of TrainTask.
type TrainTaskSpec struct {
	// Description is a free-form note, at most 200 characters.
	// +kubebuilder:validation:MaxLength=200
	Description string `json:"description,omitempty"`

	// Framework selects distributed topology and coordination env conventions
	// (PyTorch default, Ray, MPI, Plain).
	// +optional
	Framework TrainFramework `json:"framework,omitempty"`

	// CompletionPolicy controls whether all roles or only the leader role must
	// exit 0 to mark the task Succeeded (defaults to All).
	// +optional
	CompletionPolicy CompletionPolicy `json:"completionPolicy,omitempty"`

	// CapacityType selects Guaranteed (default) or Spot/idle capacity tier,
	// driving Kueue priority class mapping and per-segment billing tags.
	// +optional
	CapacityType CapacityType `json:"capacityType,omitempty"`

	// Image is the default training container image (required unless every role specifies its own).
	// +optional
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image,omitempty"`

	// Command is the default startup command. Joined and run by POSIX shell / bash -lc.
	// Required unless every role specifies its own command.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Workers is the number of workers (>= 1) for single-role jobs.
	// Ignored when Roles or Elastic is set.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	Workers int32 `json:"workers,omitempty"`

	// Elastic enables elastic worker scaling (minWorkers..maxWorkers) for symmetric PyTorch jobs.
	// Mutually exclusive with Roles.
	// +optional
	Elastic *ElasticSpec `json:"elastic,omitempty"`

	// Roles defines a heterogeneous multi-role distributed job (e.g. Ray head+worker,
	// RLHF actor+rollout+ref, MPI launcher+worker). Mutually exclusive with Elastic.
	// +optional
	// +kubebuilder:validation:MaxItems=8
	Roles []RoleSpec `json:"roles,omitempty"`

	// Resources is the default per-worker compute shape.
	// +kubebuilder:default={}
	Resources WorkerResources `json:"resources,omitempty"`

	// GPUType pins workers to nodes exposing this GPU type, matched against --gpu-node-label.
	GPUType string `json:"gpuType,omitempty"`

	// InstanceTypeRef names a cluster-scoped workspace.scclabs.dev/v1alpha1 InstanceType flavor.
	// Resolved in memory without mutating spec; effective shape is recorded in status.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	InstanceTypeRef string `json:"instanceTypeRef,omitempty"`

	// WorkingDir sets the container's working directory.
	// +kubebuilder:validation:MaxLength=512
	WorkingDir string `json:"workingDir,omitempty"`

	// ImagePullSecrets references secrets in the same namespace for pulling private images.
	// +kubebuilder:validation:MaxItems=16
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// NodeSelector is merged into the worker node selector.
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations are applied to every worker pod.
	// +kubebuilder:validation:MaxItems=32
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Env is injected into every worker pod as-is; never place plaintext credentials here.
	// +kubebuilder:validation:MaxItems=256
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +kubebuilder:validation:MaxItems=64
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// Ports exposes container ports on single-role workers and optionally creates a Service.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	Ports []ContainerPortSpec `json:"ports,omitempty"`

	// SharedStorage mounts PVCs into every worker (read-write or read-only).
	// +kubebuilder:validation:MaxItems=32
	SharedStorage []StorageMount `json:"sharedStorage,omitempty"`

	// DatasetMounts mounts S3/TOS CSI datasets or dataset PVCs into every worker (read-only by default).
	// +optional
	// +kubebuilder:validation:MaxItems=32
	DatasetMounts []DatasetMountSpec `json:"datasetMounts,omitempty"`

	// ModelMounts mounts warmed ModelHub caches read-only into every worker.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	ModelMounts []ModelMountSpec `json:"modelMounts,omitempty"`

	// ConfigMounts mounts ConfigMaps or Secrets as read-only files into every worker.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	ConfigMounts []ConfigMount `json:"configMounts,omitempty"`

	// ScratchMounts mounts per-pod EmptyDir volumes for local ephemeral data.
	// +optional
	// +kubebuilder:validation:MaxItems=8
	ScratchMounts []ScratchMount `json:"scratchMounts,omitempty"`

	// InitContainers defines restricted pre-start containers sharing the worker's volumes.
	// +optional
	// +kubebuilder:validation:MaxItems=4
	InitContainers []InitContainerSpec `json:"initContainers,omitempty"`

	// Sidecars defines restricted native Kubernetes sidecar containers (e.g. TensorBoard)
	// sharing task volumes and automatically stopping when the main container exits.
	// +optional
	// +kubebuilder:validation:MaxItems=4
	Sidecars []SidecarSpec `json:"sidecars,omitempty"`

	// PreflightCheck optionally validates GPU, RDMA, and storage health before launching training.
	// +optional
	PreflightCheck *PreflightCheckSpec `json:"preflightCheck,omitempty"`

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
	// Nil inherits from InstanceType.rdma (or auto-enables for standalone workers > 1 && gpusPerWorker >= 8).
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

	// TTLSecondsAfterFinished cleans up finished round resources (TrainJob,
	// TrainingRuntime, JobSet, Pods, Services) this many seconds after CompletionTime
	// while keeping the TrainTask status.
	// +optional
	// +kubebuilder:validation:Minimum=0
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`

	// FaultTolerance configures automatic restarts, stall/GPU-idle governance, and runtime limits.
	// +kubebuilder:default={}
	FaultTolerance FaultTolerance `json:"faultTolerance,omitempty"`

	// ExcludedNodes declares user-excluded node hostnames (mutable within a runID).
	// Newly added nodes hosting active pods trigger a NodeFailure reschedule and optional
	// user-sourced Suspected NodeReport.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	ExcludedNodes []string `json:"excludedNodes,omitempty"`

	// ResumeToken declaratively continues a terminal task (Failed/Interrupted/Succeeded)
	// within the same RunID, preserving accumulated metering while resetting fault budgets
	// and auto-excluded nodes. Set to any new non-empty value different from status.observedResumeToken.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	ResumeToken string `json:"resumeToken,omitempty"`

	// RunID is the user-facing run identifier. It starts at 1, stays unchanged
	// across automatic restarts and continue operations, and increments on re-run.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	RunID int32 `json:"runID,omitempty"`

	// Suspend stops the underlying TrainJob and releases workers without deleting
	// the task; clearing Suspend resumes execution under the same RunID.
	Suspend bool `json:"suspend,omitempty"`
}

// RunSegment is one metered run segment: from the moment every worker is running
// to the moment the round ends.
type RunSegment struct {
	RunID          int32        `json:"runID"`
	Round          int32        `json:"round"`
	StartedAt      *metav1.Time `json:"startedAt,omitempty"`
	EndedAt        *metav1.Time `json:"endedAt,omitempty"`
	EndReason      string       `json:"endReason,omitempty"`
	MeteredSeconds int64        `json:"meteredSeconds"`
	Workers        int32        `json:"workers,omitempty"`
	GPUsPerWorker  int32        `json:"gpusPerWorker,omitempty"`
	// TotalGPUs records the exact GPU sum across all roles/workers for heterogeneous jobs.
	TotalGPUs int32 `json:"totalGPUs,omitempty"`
	// CapacityType records Guaranteed or Spot for differential billing.
	CapacityType CapacityType `json:"capacityType,omitempty"`
}

// EffectiveTotalGPUs returns the segment's total GPU count, supporting both
// heterogeneous TotalGPUs and legacy Workers * GPUsPerWorker records.
func (seg *RunSegment) EffectiveTotalGPUs() int64 {
	if seg.TotalGPUs > 0 {
		return int64(seg.TotalGPUs)
	}
	return int64(seg.Workers) * int64(seg.GPUsPerWorker)
}

// WorkerPod reports one worker's placement.
type WorkerPod struct {
	Name        string `json:"name"`
	Role        string `json:"role,omitempty"`
	WorkerIndex int32  `json:"workerIndex,omitempty"`
	Node        string `json:"node,omitempty"`
	Phase       string `json:"phase,omitempty"`
	Ready       bool   `json:"ready,omitempty"`
}

// ServiceEndpoint describes an exposed port endpoint created for a TrainTask.
type ServiceEndpoint struct {
	Name        string          `json:"name"`
	Role        string          `json:"role,omitempty"`
	ServiceName string          `json:"serviceName"`
	Port        int32           `json:"port"`
	Protocol    corev1.Protocol `json:"protocol,omitempty"`
	URL         string          `json:"url"`
}

// TrainTaskStatus defines the observed state of TrainTask.
type TrainTaskStatus struct {
	Phase                     TrainTaskPhase       `json:"phase,omitempty"`
	Message                   string               `json:"message,omitempty"`
	Reason                    string               `json:"reason,omitempty"`
	StartingStep              string               `json:"startingStep,omitempty"`
	RunID                     int32                `json:"runID,omitempty"`
	Round                     int32                `json:"round,omitempty"`
	StartedRound              int32                `json:"startedRound,omitempty"`
	CurrentWorkers            int32                `json:"currentWorkers,omitempty"`
	RestartCount              int32                `json:"restartCount,omitempty"`
	PreemptionCount           int32                `json:"preemptionCount,omitempty"`
	NodeFailureCount          int32                `json:"nodeFailureCount,omitempty"`
	MaxRestarts               int32                `json:"maxRestarts,omitempty"`
	MaxPreemptions            int32                `json:"maxPreemptions,omitempty"`
	MaxNodeFailures           int32                `json:"maxNodeFailures,omitempty"`
	LastFailureSummary        string               `json:"lastFailureSummary,omitempty"`
	ExcludedNodes             []string             `json:"excludedNodes,omitempty"`
	ObservedResumeToken       string               `json:"observedResumeToken,omitempty"`
	QueuedSince               *metav1.Time         `json:"queuedSince,omitempty"`
	StartingSince             *metav1.Time         `json:"startingSince,omitempty"`
	NextRoundAfter            *metav1.Time         `json:"nextRoundAfter,omitempty"`
	DebugHoldUntil            *metav1.Time         `json:"debugHoldUntil,omitempty"`
	SegmentStartedAt          *metav1.Time         `json:"segmentStartedAt,omitempty"`
	MeteredSeconds            int64                `json:"meteredSeconds,omitempty"`
	MeteredGPUSeconds         int64                `json:"meteredGPUSeconds,omitempty"`
	ArchivedMeteredSeconds    int64                `json:"archivedMeteredSeconds,omitempty"`
	ArchivedMeteredGPUSeconds int64                `json:"archivedMeteredGPUSeconds,omitempty"`
	Segments                  []RunSegment         `json:"segments,omitempty"`
	Workers                   []WorkerPod          `json:"workers,omitempty"`
	Endpoints                 []ServiceEndpoint    `json:"endpoints,omitempty"`
	StartedAt                 *metav1.Time         `json:"startedAt,omitempty"`
	CompletionTime            *metav1.Time         `json:"completionTime,omitempty"`
	ObservedGeneration        int64                `json:"observedGeneration,omitempty"`
	InstanceType              string               `json:"instanceType,omitempty"`
	Resources                 *WorkerResources     `json:"resources,omitempty"`
	GPUType                   string               `json:"gpuType,omitempty"`
	ModelMounts               []ResolvedModelMount `json:"modelMounts,omitempty"`
	Conditions                []metav1.Condition   `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Workers",type=integer,JSONPath=`.status.currentWorkers`
// +kubebuilder:printcolumn:name="GPU/Worker",type=integer,JSONPath=`.status.resources.gpusPerWorker`
// +kubebuilder:printcolumn:name="Restarts",type=string,JSONPath=`.status.restartCount`
// +kubebuilder:printcolumn:name="Preemptions",type=string,JSONPath=`.status.preemptionCount`
// +kubebuilder:printcolumn:name="NodeFailures",type=string,JSONPath=`.status.nodeFailureCount`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// TrainTask is the Schema for the traintasks API.
// It wraps a Kubeflow Trainer v2 TrainJob with queueing, multi-role orchestration,
// elastic recovery, fault isolation, failure inspection, and per-run-segment metering.
type TrainTask struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:XValidation:rule="(has(self.roles) && size(self.roles) > 0) ? self.roles.all(r, (has(r.image) && size(r.image) > 0) || (has(self.image) && size(self.image) > 0)) : (has(self.image) && size(self.image) > 0)",message="spec.image is required (or set image on every role)"
	// +kubebuilder:validation:XValidation:rule="(has(self.roles) && size(self.roles) > 0) ? self.roles.all(r, (has(r.command) && size(r.command) > 0) || (has(self.command) && size(self.command) > 0)) : (has(self.command) && size(self.command) > 0)",message="spec.command is required (or set command on every role)"
	// +kubebuilder:validation:XValidation:rule="!(has(self.roles) && size(self.roles) > 0 && has(self.elastic))",message="spec.roles and spec.elastic are mutually exclusive"
	// +kubebuilder:validation:XValidation:rule="self.runID >= oldSelf.runID",message="spec.runID cannot decrease"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.image) == has(oldSelf.image) && (!has(self.image) || self.image == oldSelf.image) && has(self.command) == has(oldSelf.command) && (!has(self.command) || self.command == oldSelf.command) && self.workers == oldSelf.workers && self.resources == oldSelf.resources)",message="image, command, workers, and resources can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.gpuType) == has(oldSelf.gpuType) && (!has(self.gpuType) || self.gpuType == oldSelf.gpuType) && has(self.instanceTypeRef) == has(oldSelf.instanceTypeRef) && (!has(self.instanceTypeRef) || self.instanceTypeRef == oldSelf.instanceTypeRef) && has(self.workingDir) == has(oldSelf.workingDir) && (!has(self.workingDir) || self.workingDir == oldSelf.workingDir) && has(self.masterPort) == has(oldSelf.masterPort) && (!has(self.masterPort) || self.masterPort == oldSelf.masterPort) && has(self.rdma) == has(oldSelf.rdma) && (!has(self.rdma) || self.rdma == oldSelf.rdma))",message="gpuType, instanceTypeRef, workingDir, masterPort, and rdma can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.modelMounts) == has(oldSelf.modelMounts) && (!has(self.modelMounts) || self.modelMounts == oldSelf.modelMounts) && has(self.sharedStorage) == has(oldSelf.sharedStorage) && (!has(self.sharedStorage) || self.sharedStorage == oldSelf.sharedStorage) && has(self.datasetMounts) == has(oldSelf.datasetMounts) && (!has(self.datasetMounts) || self.datasetMounts == oldSelf.datasetMounts) && has(self.imagePullSecrets) == has(oldSelf.imagePullSecrets) && (!has(self.imagePullSecrets) || self.imagePullSecrets == oldSelf.imagePullSecrets))",message="modelMounts, sharedStorage, datasetMounts, and imagePullSecrets can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.nodeSelector) == has(oldSelf.nodeSelector) && (!has(self.nodeSelector) || self.nodeSelector == oldSelf.nodeSelector) && has(self.tolerations) == has(oldSelf.tolerations) && (!has(self.tolerations) || self.tolerations == oldSelf.tolerations))",message="nodeSelector and tolerations can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.env) == has(oldSelf.env) && (!has(self.env) || self.env == oldSelf.env) && has(self.envFrom) == has(oldSelf.envFrom) && (!has(self.envFrom) || self.envFrom == oldSelf.envFrom))",message="env and envFrom can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.configMounts) == has(oldSelf.configMounts) && (!has(self.configMounts) || self.configMounts == oldSelf.configMounts) && has(self.scratchMounts) == has(oldSelf.scratchMounts) && (!has(self.scratchMounts) || self.scratchMounts == oldSelf.scratchMounts))",message="configMounts and scratchMounts can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.initContainers) == has(oldSelf.initContainers) && (!has(self.initContainers) || self.initContainers == oldSelf.initContainers) && has(self.sidecars) == has(oldSelf.sidecars) && (!has(self.sidecars) || self.sidecars == oldSelf.sidecars) && has(self.topology) == has(oldSelf.topology) && (!has(self.topology) || self.topology == oldSelf.topology))",message="initContainers, sidecars, and topology can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.checkpoint) == has(oldSelf.checkpoint) && (!has(self.checkpoint) || self.checkpoint == oldSelf.checkpoint) && has(self.serviceAccountName) == has(oldSelf.serviceAccountName) && (!has(self.serviceAccountName) || self.serviceAccountName == oldSelf.serviceAccountName) && has(self.runtimeClassName) == has(oldSelf.runtimeClassName) && (!has(self.runtimeClassName) || self.runtimeClassName == oldSelf.runtimeClassName))",message="checkpoint, serviceAccountName, and runtimeClassName can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.framework) == has(oldSelf.framework) && (!has(self.framework) || self.framework == oldSelf.framework) && has(self.completionPolicy) == has(oldSelf.completionPolicy) && (!has(self.completionPolicy) || self.completionPolicy == oldSelf.completionPolicy) && has(self.capacityType) == has(oldSelf.capacityType) && (!has(self.capacityType) || self.capacityType == oldSelf.capacityType) && has(self.elastic) == has(oldSelf.elastic) && (!has(self.elastic) || self.elastic == oldSelf.elastic))",message="framework, completionPolicy, capacityType, and elastic can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.roles) == has(oldSelf.roles) && (!has(self.roles) || self.roles == oldSelf.roles) && has(self.ports) == has(oldSelf.ports) && (!has(self.ports) || self.ports == oldSelf.ports) && has(self.preflightCheck) == has(oldSelf.preflightCheck) && (!has(self.preflightCheck) || self.preflightCheck == oldSelf.preflightCheck))",message="roles, ports, and preflightCheck can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="!has(self.env) || self.env.all(e, !(e.name in ['TASK_ID','RUN_ID','RESTART_COUNT','NNODES','NODE_RANK','MASTER_ADDR','MASTER_PORT','CHECKPOINT_DIR','ROLE_NAME','ROLE_INDEX','ROLE_REPLICAS','TOTAL_WORKERS','LEADER_ADDR']) && !e.name.startsWith('PET_'))",message="spec.env cannot override reserved platform variables or PET_* variables"
	// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each spec.envFrom entry must set exactly one of configMapRef or secretRef"
	// +kubebuilder:validation:XValidation:rule="!has(self.workingDir) || self.workingDir == '' || (self.workingDir.startsWith('/') && !self.workingDir.contains('..'))",message="spec.workingDir must be an absolute path without '..'"
	// +kubebuilder:validation:XValidation:rule="!has(self.instanceTypeRef) || self.instanceTypeRef == '' || (!self.instanceTypeRef.contains('/') && !self.instanceTypeRef.contains('..'))",message="spec.instanceTypeRef must be a valid resource name"
	Spec   TrainTaskSpec   `json:"spec,omitempty"`
	Status TrainTaskStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TrainTaskList contains a list of TrainTask.
type TrainTaskList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TrainTask `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &TrainTask{}, &TrainTaskList{})
		return nil
	})
}

// IsTerminal reports whether the phase is final.
func (p TrainTaskPhase) IsTerminal() bool {
	switch p {
	case PhaseSucceeded, PhaseFailed, PhaseStopped, PhaseInterrupted:
		return true
	}
	return false
}

// EffectiveCapacityType returns Guaranteed unless Spot is explicitly requested.
func (s *TrainTaskSpec) EffectiveCapacityType() CapacityType {
	if s.CapacityType == CapacitySpot {
		return CapacitySpot
	}
	return CapacityGuaranteed
}

// EffectiveFramework returns PyTorch unless another framework is configured.
func (s *TrainTaskSpec) EffectiveFramework() TrainFramework {
	if s.Framework != "" {
		return s.Framework
	}
	return FrameworkPyTorch
}

// DesiredTotalWorkers returns the target pod count for the task (summing roles,
// or using Elastic.MaxWorkers, or falling back to Workers).
func (s *TrainTaskSpec) DesiredTotalWorkers() int32 {
	if len(s.Roles) > 0 {
		var total int32
		for i := range s.Roles {
			total += max(s.Roles[i].Replicas, 1)
		}
		return total
	}
	if s.Elastic != nil && s.Elastic.MaxWorkers > 0 {
		return s.Elastic.MaxWorkers
	}
	if s.Workers > 0 {
		return s.Workers
	}
	return 1
}

// EffectiveMaxRestarts returns the failure-class budget, honouring AutoRestart.
func (s *TrainTaskSpec) EffectiveMaxRestarts() int32 {
	if !s.FaultTolerance.AutoRestart {
		return 0
	}
	return s.FaultTolerance.MaxRestarts
}

// EffectiveMaxPreemptions returns the preemption budget, honouring AutoRestart.
func (s *TrainTaskSpec) EffectiveMaxPreemptions() int32 {
	if !s.FaultTolerance.AutoRestart {
		return 0
	}
	if s.FaultTolerance.MaxPreemptions == nil {
		return 40
	}
	return *s.FaultTolerance.MaxPreemptions
}

// EffectiveMaxNodeFailures returns the node-failure budget, honouring AutoRestart.
func (s *TrainTaskSpec) EffectiveMaxNodeFailures() int32 {
	if !s.FaultTolerance.AutoRestart {
		return 0
	}
	if s.FaultTolerance.MaxNodeFailures == nil {
		return 20
	}
	return *s.FaultTolerance.MaxNodeFailures
}

// WantsRunning reports whether the task should currently hold resources.
func (s *TrainTaskSpec) WantsRunning() bool {
	return !s.Suspend
}

// LiveMeteredTotals computes total metered seconds and GPU-seconds at time now,
// dynamically including any open running segment without requiring periodic
// status writes to etcd.
func (st *TrainTaskStatus) LiveMeteredTotals(now time.Time) (int64, int64) {
	if len(st.Segments) == 0 && st.ArchivedMeteredSeconds == 0 && st.ArchivedMeteredGPUSeconds == 0 {
		return st.MeteredSeconds, st.MeteredGPUSeconds
	}
	seconds := st.ArchivedMeteredSeconds
	gpuSeconds := st.ArchivedMeteredGPUSeconds
	for i := range st.Segments {
		seg := &st.Segments[i]
		sec := seg.MeteredSeconds
		if seg.EndedAt == nil && st.SegmentStartedAt != nil && !now.IsZero() {
			sec = max(int64(now.Sub(st.SegmentStartedAt.Time).Seconds()), 0)
		}
		seconds += sec
		gpuSeconds += sec * seg.EffectiveTotalGPUs()
	}
	return seconds, gpuSeconds
}
