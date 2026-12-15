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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// TrainTaskGroupPhase summarizes the lifecycle state of a TrainTaskGroup.
type TrainTaskGroupPhase string

const (
	GroupPhasePending   TrainTaskGroupPhase = "Pending"
	GroupPhaseRunning   TrainTaskGroupPhase = "Running"
	GroupPhaseSuspended TrainTaskGroupPhase = "Suspended"
	GroupPhaseSucceeded TrainTaskGroupPhase = "Succeeded"
	GroupPhaseFailed    TrainTaskGroupPhase = "Failed"
)

// WorkerResourcesOverride selectively overrides fields of WorkerResources without CRD defaults.
type WorkerResourcesOverride struct {
	// +optional
	// +kubebuilder:validation:Minimum=0
	GPUsPerWorker *int32 `json:"gpusPerWorker,omitempty"`
	// +optional
	CPU *string `json:"cpu,omitempty"`
	// +optional
	Memory *string `json:"memory,omitempty"`
	// +optional
	EphemeralStorage *string `json:"ephemeralStorage,omitempty"`
}

// FaultToleranceOverride selectively overrides fields of FaultTolerance without CRD defaults.
type FaultToleranceOverride struct {
	// +optional
	AutoRestart *bool `json:"autoRestart,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MaxRestarts *int32 `json:"maxRestarts,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	MaxPreemptions *int32 `json:"maxPreemptions,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	MaxNodeFailures *int32 `json:"maxNodeFailures,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=60
	QueueTimeoutSeconds *int64 `json:"queueTimeoutSeconds,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=2592000
	MaxRuntimeSeconds *int64 `json:"maxRuntimeSeconds,omitempty"`
	// +optional
	StallDetection *StallDetectionSpec `json:"stallDetection,omitempty"`
}

// TrainTaskSpecOverride carries only explicitly supplied overrides on top of
// TrainTaskGroupSpec.Template. Because none of its fields carry CRD defaults,
// Kubernetes admission never overwrites template values with implicit defaults.
type TrainTaskSpecOverride struct {
	// +optional
	// +kubebuilder:validation:MaxLength=200
	Description *string `json:"description,omitempty"`
	// +optional
	Framework *TrainFramework `json:"framework,omitempty"`
	// +optional
	CompletionPolicy *CompletionPolicy `json:"completionPolicy,omitempty"`
	// +optional
	CapacityType *CapacityType `json:"capacityType,omitempty"`
	// +optional
	// +kubebuilder:validation:MinLength=1
	Image *string `json:"image,omitempty"`
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	Workers *int32 `json:"workers,omitempty"`
	// +optional
	Elastic *ElasticSpec `json:"elastic,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=8
	Roles []RoleSpec `json:"roles,omitempty"`
	// +optional
	Resources *WorkerResourcesOverride `json:"resources,omitempty"`
	// +optional
	GPUType *string `json:"gpuType,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=63
	InstanceTypeRef *string `json:"instanceTypeRef,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=512
	WorkingDir *string `json:"workingDir,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=16
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	// +optional
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	ImagePullPolicy *corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=32
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=256
	Env []corev1.EnvVar `json:"env,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=64
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=16
	Ports []ContainerPortSpec `json:"ports,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=32
	SharedStorage []StorageMount `json:"sharedStorage,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=32
	DatasetMounts []DatasetMountSpec `json:"datasetMounts,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=32
	ModelMounts []ModelMountSpec `json:"modelMounts,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=32
	ConfigMounts []ConfigMount `json:"configMounts,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=8
	ScratchMounts []ScratchMount `json:"scratchMounts,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=4
	InitContainers []InitContainerSpec `json:"initContainers,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxItems=4
	Sidecars []SidecarSpec `json:"sidecars,omitempty"`
	// +optional
	PreflightCheck *PreflightCheckSpec `json:"preflightCheck,omitempty"`
	// +optional
	Debug *DebugSpec `json:"debug,omitempty"`
	// +optional
	Topology *TopologySpec `json:"topology,omitempty"`
	// +optional
	Checkpoint *CheckpointSpec `json:"checkpoint,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=253
	ServiceAccountName *string `json:"serviceAccountName,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=253
	RuntimeClassName *string `json:"runtimeClassName,omitempty"`
	// +optional
	RDMA *bool `json:"rdma,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	MasterPort *int32 `json:"masterPort,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`
	// +optional
	FaultTolerance *FaultToleranceOverride `json:"faultTolerance,omitempty"`
}

// TrainTaskGroupMember defines one explicit named member task inside a batch group.
type TrainTaskGroupMember struct {
	// Name suffix for the generated TrainTask.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=48
	Name string `json:"name"`

	// Spec selectively overrides fields of the group's template TrainTaskSpec.
	// +optional
	Spec TrainTaskSpecOverride `json:"spec,omitempty"`
}

// GroupFailurePolicy controls early-stop behavior when member tasks fail.
type GroupFailurePolicy struct {
	// MaxFailedTasks stops creating new member tasks and suspends remaining queued
	// tasks once failedTasks reaches this threshold.
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxFailedTasks *int32 `json:"maxFailedTasks,omitempty"`

	// FailFast is shorthand for MaxFailedTasks=1.
	// +optional
	FailFast bool `json:"failFast,omitempty"`
}

// TrainTaskGroupSpec defines a batch of explicit member TrainTasks sharing a template
// with concurrency limiting and fail-fast controls.
// +kubebuilder:validation:XValidation:rule="self.members.all(m, self.members.exists_one(x, x.name == m.name))",message="spec.members names must be unique"
type TrainTaskGroupSpec struct {
	// Template provides default TrainTaskSpec fields inherited by every member.
	// +optional
	Template TrainTaskSpec `json:"template,omitempty"`

	// Members enumerates explicit child tasks (1-256).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=256
	Members []TrainTaskGroupMember `json:"members"`

	// MaxParallelism bounds how many member TrainTasks run concurrently.
	// Unset or 0 allows all members to run at once.
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxParallelism *int32 `json:"maxParallelism,omitempty"`

	// Suspend pauses active member tasks without deleting the group.
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// FailurePolicy configures fail-fast or failure-count thresholds.
	// +optional
	FailurePolicy *GroupFailurePolicy `json:"failurePolicy,omitempty"`
}

// TrainTaskGroupStatus summarizes progress across member TrainTasks.
type TrainTaskGroupStatus struct {
	Phase              TrainTaskGroupPhase `json:"phase,omitempty"`
	TotalTasks         int32               `json:"totalTasks,omitempty"`
	QueuedTasks        int32               `json:"queuedTasks,omitempty"`
	RunningTasks       int32               `json:"runningTasks,omitempty"`
	SucceededTasks     int32               `json:"succeededTasks,omitempty"`
	FailedTasks        int32               `json:"failedTasks,omitempty"`
	ObservedGeneration int64               `json:"observedGeneration,omitempty"`
	Conditions         []metav1.Condition  `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=ttg
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Total",type=integer,JSONPath=`.status.totalTasks`
// +kubebuilder:printcolumn:name="Succeeded",type=integer,JSONPath=`.status.succeededTasks`
// +kubebuilder:printcolumn:name="Failed",type=integer,JSONPath=`.status.failedTasks`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// TrainTaskGroup is the Schema for the traintaskgroups API.
// It fans out named batch member jobs into owned TrainTasks with concurrency control.
type TrainTaskGroup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TrainTaskGroupSpec   `json:"spec,omitempty"`
	Status TrainTaskGroupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TrainTaskGroupList contains a list of TrainTaskGroup.
type TrainTaskGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TrainTaskGroup `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &TrainTaskGroup{}, &TrainTaskGroupList{})
		return nil
	})
}
