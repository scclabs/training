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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TrainTaskPhase is the lifecycle phase of a TrainTask:
// Queued, Starting, Running, DebugHolding, Recovering, Succeeded, Failed, Stopped, Interrupted.
type TrainTaskPhase string

const (
	// PhaseQueued means the task is waiting for resources.
	PhaseQueued TrainTaskPhase = "Queued"
	// PhaseStarting means resources are allocated and workers are being created.
	PhaseStarting TrainTaskPhase = "Starting"
	// PhaseRunning means all workers execute the startup command.
	PhaseRunning TrainTaskPhase = "Running"
	// PhaseDebugHolding means a worker exited non-zero and is retained alive for live inspection.
	PhaseDebugHolding TrainTaskPhase = "DebugHolding"
	// PhaseRecovering means the current round ended and the operator is preparing the next one.
	PhaseRecovering TrainTaskPhase = "Recovering"
	// PhaseSucceeded means the task completed successfully.
	PhaseSucceeded TrainTaskPhase = "Succeeded"
	// PhaseFailed means the task will not be restarted, or max runtime was reached.
	PhaseFailed TrainTaskPhase = "Failed"
	// PhaseStopped means the user suspended the task.
	PhaseStopped TrainTaskPhase = "Stopped"
	// PhaseInterrupted means the task was preempted or queue-timed-out and will not restart.
	PhaseInterrupted TrainTaskPhase = "Interrupted"
)

// Standard status condition types for TrainTask.
const (
	// ConditionAdmitted reports whether the current round is admitted by Kueue
	// (or queueing is disabled). True = admitted, False = waiting in queue or rejected.
	ConditionAdmitted = "Admitted"
	// ConditionWorkersReady reports whether all workers of the current round are running and ready.
	ConditionWorkersReady = "WorkersReady"
	// ConditionStopped reports whether the task is suspended by the user.
	ConditionStopped = "Stopped"
	// ConditionDebugHolding reports an active hold-on-failure inspection window.
	ConditionDebugHolding = "DebugHolding"
	// ConditionSpecValid reports defense-in-depth spec validation state when invalid.
	ConditionSpecValid = "SpecValid"
	// ConditionInstanceTypeReady reports whether spec.instanceTypeRef / role instanceTypeRefs resolved.
	ConditionInstanceTypeReady = "InstanceTypeReady"
	// ConditionModelMountsReady reports whether spec.modelMounts resolved.
	ConditionModelMountsReady = "ModelMountsReady"
)

// Standard status condition reasons for TrainTask.
const (
	ConditionReasonAdmitted          = "Admitted"
	ConditionReasonNotAdmitted       = "NotAdmitted"
	ConditionReasonAdmissionRejected = "AdmissionRejected"
)

// End reasons recorded in status.reason and events.
const (
	ReasonSucceeded             = "Succeeded"
	ReasonExitCode              = "ExitCode"
	ReasonPreempted             = "Preempted"
	ReasonNodeFailure           = "NodeFailure"
	ReasonStartupCheckFailed    = "StartupCheckFailed"
	ReasonMaxRuntimeExceeded    = "MaxRuntimeExceeded"
	ReasonRestartsExhausted     = "RestartsExhausted"
	ReasonPreemptionsExhausted  = "PreemptionsExhausted"
	ReasonNodeFailuresExhausted = "NodeFailuresExhausted"
	ReasonQueueTimeout          = "QueueTimeout"
	ReasonUserStopped           = "UserStopped"
	ReasonDebugHolding          = "DebugHolding"
)

// Starting steps shown next to the Starting phase.
const (
	StepAllocatingResources = "AllocatingResources"
	StepPullingImage        = "PullingImage"
	StepMountingStorage     = "MountingStorage"
	StepStartingContainers  = "StartingContainers"
)

// ResolvedModelMount records the mount coordinates a model cache resolved to.
type ResolvedModelMount struct {
	ModelCache string `json:"modelCache"`
	ClaimName  string `json:"claimName"`
	MountPath  string `json:"mountPath"`
	SubPath    string `json:"subPath,omitempty"`
}

// WorkerSummary provides a compact count summary of worker pod states.
type WorkerSummary struct {
	Total     int32 `json:"total"`
	Pending   int32 `json:"pending,omitempty"`
	Running   int32 `json:"running,omitempty"`
	Ready     int32 `json:"ready,omitempty"`
	Succeeded int32 `json:"succeeded,omitempty"`
	Failed    int32 `json:"failed,omitempty"`
}

// RoleResourceSummary records the effective resolved compute shape of one role
// in a multi-role TrainTask (bounded by the 8-role CRD limit, preserving O(1) status).
type RoleResourceSummary struct {
	Name         string           `json:"name"`
	Replicas     int32            `json:"replicas"`
	InstanceType string           `json:"instanceType,omitempty"`
	GPUType      string           `json:"gpuType,omitempty"`
	Resources    *WorkerResources `json:"resources,omitempty"`
}

// ServiceEndpoint describes an exposed port endpoint created for a TrainTask.
type ServiceEndpoint struct {
	Name        string          `json:"name"`
	Role        string          `json:"role,omitempty"`
	ServiceName string          `json:"serviceName"`
	Port        int32           `json:"port"`
	Protocol    corev1.Protocol `json:"protocol,omitempty"`
	AppProtocol string          `json:"appProtocol,omitempty"`
	URL         string          `json:"url"`
}

// TrainTaskStatus defines the O(1) control-plane observed state of TrainTask.
// Detailed time-sliced billing is delegated to the dedicated metering subsystem.
type TrainTaskStatus struct {
	Phase              TrainTaskPhase `json:"phase,omitempty"`
	Message            string         `json:"message,omitempty"`
	Reason             string         `json:"reason,omitempty"`
	StartingStep       string         `json:"startingStep,omitempty"`
	RunID              int32          `json:"runID,omitempty"`
	Round              int32          `json:"round,omitempty"`
	StartedRound       int32          `json:"startedRound,omitempty"`
	CurrentWorkers     int32          `json:"currentWorkers,omitempty"`
	ResolvedTotalGPUs  int32          `json:"resolvedTotalGPUs,omitempty"`
	RestartCount       int32          `json:"restartCount,omitempty"`
	PreemptionCount    int32          `json:"preemptionCount,omitempty"`
	NodeFailureCount   int32          `json:"nodeFailureCount,omitempty"`
	MaxRestarts        int32          `json:"maxRestarts,omitempty"`
	MaxPreemptions     int32          `json:"maxPreemptions,omitempty"`
	MaxNodeFailures    int32          `json:"maxNodeFailures,omitempty"`
	LastFailureSummary string         `json:"lastFailureSummary,omitempty"`
	// +listType=set
	ExcludedNodes             []string       `json:"excludedNodes,omitempty"`
	ObservedResumeToken       string         `json:"observedResumeToken,omitempty"`
	ObservedDebugReleaseToken string         `json:"observedDebugReleaseToken,omitempty"`
	QueuedSince               *metav1.Time   `json:"queuedSince,omitempty"`
	StartingSince             *metav1.Time   `json:"startingSince,omitempty"`
	NextRoundAfter            *metav1.Time   `json:"nextRoundAfter,omitempty"`
	DebugHoldUntil            *metav1.Time   `json:"debugHoldUntil,omitempty"`
	SegmentStartedAt          *metav1.Time   `json:"segmentStartedAt,omitempty"`
	MeteredSeconds            int64          `json:"meteredSeconds,omitempty"`
	WorkerSummary             *WorkerSummary `json:"workerSummary,omitempty"`
	// +listType=atomic
	Endpoints          []ServiceEndpoint `json:"endpoints,omitempty"`
	StartedAt          *metav1.Time      `json:"startedAt,omitempty"`
	CompletionTime     *metav1.Time      `json:"completionTime,omitempty"`
	ObservedGeneration int64             `json:"observedGeneration,omitempty"`
	InstanceType       string            `json:"instanceType,omitempty"`
	Resources          *WorkerResources  `json:"resources,omitempty"`
	GPUType            string            `json:"gpuType,omitempty"`
	// +kubebuilder:validation:MaxItems=8
	Roles       []RoleResourceSummary `json:"roles,omitempty"`
	ModelMounts []ResolvedModelMount  `json:"modelMounts,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// IsTerminal reports whether the phase is final (inactive).
// Note: PhaseStopped represents a user-suspended task and is excluded from finished-task GC.
func (p TrainTaskPhase) IsTerminal() bool {
	switch p {
	case PhaseSucceeded, PhaseFailed, PhaseStopped, PhaseInterrupted:
		return true
	}
	return false
}

// LiveMeteredSeconds computes total active runtime seconds at time now,
// dynamically including any currently running round without periodic etcd writes.
func (st *TrainTaskStatus) LiveMeteredSeconds(now time.Time) int64 {
	seconds := st.MeteredSeconds
	if st.SegmentStartedAt != nil && !now.IsZero() {
		seconds += max(int64(now.Sub(st.SegmentStartedAt.Time).Seconds()), 0)
	}
	return seconds
}
