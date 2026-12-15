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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Workers",type=integer,JSONPath=`.status.currentWorkers`
// +kubebuilder:printcolumn:name="GPUs",type=integer,JSONPath=`.status.resolvedTotalGPUs`
// +kubebuilder:printcolumn:name="Restarts",type=string,JSONPath=`.status.restartCount`
// +kubebuilder:printcolumn:name="Preemptions",type=string,JSONPath=`.status.preemptionCount`
// +kubebuilder:printcolumn:name="NodeFailures",type=string,JSONPath=`.status.nodeFailureCount`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// TrainTask is the Schema for the traintasks API.
// It orchestrates distributed GPU training with queueing, multi-role topology,
// elastic recovery, fault isolation, failure inspection, and per-run-segment metering.
type TrainTask struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:XValidation:rule="(has(self.roles) && size(self.roles) > 0) ? self.roles.all(r, (has(r.image) && size(r.image) > 0) || (has(self.image) && size(self.image) > 0)) : (has(self.image) && size(self.image) > 0)",message="spec.image is required (or set image on every role)"
	// +kubebuilder:validation:XValidation:rule="(has(self.roles) && size(self.roles) > 0) ? self.roles.all(r, (has(r.command) && size(r.command) > 0) || (has(self.command) && size(self.command) > 0)) : (has(self.command) && size(self.command) > 0)",message="spec.command is required (or set command on every role)"
	// +kubebuilder:validation:XValidation:rule="!(has(self.roles) && size(self.roles) > 0 && has(self.elastic))",message="spec.roles and spec.elastic are mutually exclusive"
	// +kubebuilder:validation:XValidation:rule="!has(self.checkpoint) || (has(self.sharedStorage) && self.sharedStorage.exists(s, (!has(s.readOnly) || !s.readOnly) && (s.mountPath.endsWith('/') ? self.checkpoint.dir.startsWith(s.mountPath) : (self.checkpoint.dir == s.mountPath || self.checkpoint.dir.startsWith(s.mountPath + '/')))))",message="spec.checkpoint.dir must reside under a writable spec.sharedStorage mountPath"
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
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.terminationGracePeriodSeconds) == has(oldSelf.terminationGracePeriodSeconds) && (!has(self.terminationGracePeriodSeconds) || self.terminationGracePeriodSeconds == oldSelf.terminationGracePeriodSeconds) && ((has(self.debug) && has(self.debug.retainOnFailureSeconds)) ? self.debug.retainOnFailureSeconds : 0) == ((has(oldSelf.debug) && has(oldSelf.debug.retainOnFailureSeconds)) ? oldSelf.debug.retainOnFailureSeconds : 0) && has(self.imagePullPolicy) == has(oldSelf.imagePullPolicy) && (!has(self.imagePullPolicy) || self.imagePullPolicy == oldSelf.imagePullPolicy) && has(self.podAnnotations) == has(oldSelf.podAnnotations) && (!has(self.podAnnotations) || self.podAnnotations == oldSelf.podAnnotations))",message="terminationGracePeriodSeconds, debug.retainOnFailureSeconds, imagePullPolicy, and podAnnotations can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="!has(self.podAnnotations) || self.podAnnotations.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('trainjob.scclabs.dev/'))",message="spec.podAnnotations cannot use reserved kueue.x-k8s.io/ or trainjob.scclabs.dev/ prefixes"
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
