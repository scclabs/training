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
	// PhaseStopped means the user stopped the task.
	PhaseStopped TrainTaskPhase = "Stopped"
	// PhaseInterrupted means the task was preempted or queue-timed-out and will not restart.
	PhaseInterrupted TrainTaskPhase = "Interrupted"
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

// ResolvedModelMount records the mount coordinates a model cache resolved to.
type ResolvedModelMount struct {
	ModelCache string `json:"modelCache"`
	ClaimName  string `json:"claimName"`
	MountPath  string `json:"mountPath"`
	SubPath    string `json:"subPath,omitempty"`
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

// WorkerSummary provides a compact count summary of worker pod states.
type WorkerSummary struct {
	Total   int32 `json:"total"`
	Pending int32 `json:"pending,omitempty"`
	Running int32 `json:"running,omitempty"`
	Ready   int32 `json:"ready,omitempty"`
	Failed  int32 `json:"failed,omitempty"`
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
	ResolvedTotalGPUs         int32                `json:"resolvedTotalGPUs,omitempty"`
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
	WorkerSummary             *WorkerSummary       `json:"workerSummary,omitempty"`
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

// IsTerminal reports whether the phase is final.
func (p TrainTaskPhase) IsTerminal() bool {
	switch p {
	case PhaseSucceeded, PhaseFailed, PhaseStopped, PhaseInterrupted:
		return true
	}
	return false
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
