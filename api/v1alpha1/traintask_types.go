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
// +kubebuilder:resource:shortName=tt,categories=all
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Workers",type=integer,JSONPath=`.status.currentWorkers`
// +kubebuilder:printcolumn:name="GPUs",type=integer,JSONPath=`.status.resolvedTotalGPUs`
// +kubebuilder:printcolumn:name="Restarts",type=integer,JSONPath=`.status.restartCount`
// +kubebuilder:printcolumn:name="Preemptions",type=integer,JSONPath=`.status.preemptionCount`
// +kubebuilder:printcolumn:name="NodeFailures",type=integer,JSONPath=`.status.nodeFailureCount`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="!has(self.metadata.name) || self.metadata.name == '' || (size(self.metadata.name) <= 63 && self.metadata.name.matches('^[a-z].*'))",message="metadata.name must be <= 63 characters and start with a lowercase letter [a-z] to satisfy Kubernetes label and JobSet DNS-1035 requirements"

// TrainTask is the Schema for the traintasks API.
// It orchestrates distributed training and RL workloads on native JobSet with
// composable mechanisms, heterogeneous multi-role topology, fault isolation, and failure inspection.
type TrainTask struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:XValidation:rule="self.roles.all(r, (has(r.image) && size(r.image) > 0) || (has(self.image) && size(self.image) > 0))",message="spec.image is required (or set image on every role)"
	// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="spec.script is mutually exclusive with spec.command and spec.args"
	// +kubebuilder:validation:XValidation:rule="self.roles.all(r, (has(r.command) && size(r.command) > 0) || (has(r.args) && size(r.args) > 0) || (has(r.script) && size(r.script) > 0) || (has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0) || (has(self.script) && size(self.script) > 0))",message="every role must specify command, args, or script (directly or inherited from spec)"
	// +kubebuilder:validation:XValidation:rule="!has(self.leaderRole) || self.leaderRole == '' || self.roles.exists(r, r.name == self.leaderRole)",message="spec.leaderRole must reference a defined role in spec.roles[]"
	// +kubebuilder:validation:XValidation:rule="!has(self.successPolicy) || !has(self.successPolicy.targetRoles) || self.successPolicy.targetRoles.all(rn, self.roles.exists(r, r.name == rn))",message="spec.successPolicy.targetRoles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="self.roles.all(r, !has(r.dependsOn) || r.dependsOn.all(d, self.roles.exists(u, u.name == d.role)))",message="roles[].dependsOn entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="self.roles.all(r, !has(r.dependsOn) || r.dependsOn.all(d, !self.roles.exists(u, u.name == d.role && has(u.dependsOn) && u.dependsOn.exists(ud, ud.role == r.name))))",message="roles[].dependsOn cannot contain a 2-role dependency cycle"
	// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-') && (type(self.resources[k]) == int ? self.resources[k] > 0 : quantity(self.resources[k]).compareTo(quantity('0')) > 0))",message="spec.resources entries must be > 0 and cannot request hugepages-*"
	// +kubebuilder:validation:XValidation:rule="[0,1,2].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="[3,4,5].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="[6,7].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="!has(self.volumes) || self.volumes.all(v, !has(v.roles) || v.roles.all(rn, self.roles.exists(r, r.name == rn)))",message="volumes[].roles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.volumes) || self.volumes.all(v, self.volumes.filter(w, w.mountPath == v.mountPath && (!has(v.roles) || size(v.roles) == 0 || !has(w.roles) || size(w.roles) == 0 || v.roles.exists(rn, rn in w.roles))).size() == 1)",message="volumes[].mountPath must be unique within any shared role scope"
	// +kubebuilder:validation:XValidation:rule="!has(self.initContainers) || self.initContainers.all(c, !has(c.roles) || size(c.roles) == 0 || c.roles.all(rn, self.roles.exists(r, r.name == rn)))",message="initContainers[].roles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.sidecars) || self.sidecars.all(s, !has(s.roles) || size(s.roles) == 0 || s.roles.all(rn, self.roles.exists(r, r.name == rn)))",message="sidecars[].roles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.hostfile) || !has(self.hostfile.roles) || self.hostfile.roles.all(rn, self.roles.exists(r, r.name == rn))",message="spec.hostfile.roles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.ssh) || (self.ssh.serverRoles.all(rn, self.roles.exists(r, r.name == rn)) && (!has(self.ssh.clientRoles) || self.ssh.clientRoles.all(rn, self.roles.exists(r, r.name == rn))))",message="spec.ssh serverRoles and clientRoles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.preflight) || ((!has(self.preflight.roles) || self.preflight.roles.all(rn, self.roles.exists(r, r.name == rn))) && (!has(self.preflight.commandRoles) || self.preflight.commandRoles.all(rn, self.roles.exists(r, r.name == rn))))",message="spec.preflight roles and commandRoles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.podLabels) || self.podLabels.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('training.scclabs.dev/') && !k.startsWith('app.kubernetes.io/') && !k.startsWith('jobset.sigs.k8s.io/'))",message="spec.podLabels cannot use reserved kueue.x-k8s.io/, training.scclabs.dev/, app.kubernetes.io/, or jobset.sigs.k8s.io/ prefixes"
	// +kubebuilder:validation:XValidation:rule="!has(self.podAnnotations) || self.podAnnotations.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('training.scclabs.dev/') && !k.startsWith('jobset.sigs.k8s.io/'))",message="spec.podAnnotations cannot use reserved kueue.x-k8s.io/, training.scclabs.dev/, or jobset.sigs.k8s.io/ prefixes"
	// +kubebuilder:validation:XValidation:rule="!has(self.env) || self.env.all(e, !(e.name in ['TASK_ID','RUN_ID','RESTART_COUNT','CHECKPOINT_DIR','ROLE_NAME','ROLE_INDEX','ROLE_REPLICAS','ROLE_LEADER_ADDR','TOTAL_WORKERS','LEADER_ADDR','JOBSET_DNS_SUBDOMAIN','TRAINING_HOSTFILE','TRAINING_TOPOLOGY_FILE','TRAINING_SSH_CONFIG','TRAINING_PREFLIGHT_RESULT_FILE']))",message="spec.env cannot override reserved platform variables"
	// +kubebuilder:validation:XValidation:rule="self.roles.all(r, has(r.rendezvousScope) && r.rendezvousScope == 'None') || !has(self.env) || self.env.all(e, !(e.name in ['NNODES','NODE_RANK','MASTER_ADDR','MASTER_PORT']) && !e.name.startsWith('PET_'))",message="spec.env cannot override rendezvous variables (NNODES, NODE_RANK, MASTER_ADDR, MASTER_PORT, PET_*) unless all roles set rendezvousScope to None"
	// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each spec.envFrom entry must set exactly one of configMapRef or secretRef"
	// +kubebuilder:validation:XValidation:rule="!has(self.workingDir) || self.workingDir == '' || (self.workingDir.startsWith('/') && !self.workingDir.split('/').exists(seg, seg == '..'))",message="spec.workingDir must be an absolute path without '..'"
	// +kubebuilder:validation:XValidation:rule="self.runID >= oldSelf.runID",message="spec.runID cannot decrease"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.image) == has(oldSelf.image) && (!has(self.image) || self.image == oldSelf.image) && has(self.command) == has(oldSelf.command) && (!has(self.command) || self.command == oldSelf.command) && has(self.args) == has(oldSelf.args) && (!has(self.args) || self.args == oldSelf.args) && has(self.script) == has(oldSelf.script) && (!has(self.script) || self.script == oldSelf.script))",message="image, command, args, and script can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (((!has(self.resources) || size(self.resources) == 0) == (!has(oldSelf.resources) || size(oldSelf.resources) == 0)) && (!has(self.resources) || size(self.resources) == 0 || (size(self.resources) == size(oldSelf.resources) && self.resources.all(k, k in oldSelf.resources && (type(self.resources[k]) == int ? (type(oldSelf.resources[k]) == int ? self.resources[k] == oldSelf.resources[k] : (quantity(oldSelf.resources[k]).isInteger() && quantity(oldSelf.resources[k]).asInteger() == self.resources[k])) : (type(oldSelf.resources[k]) == int ? (quantity(self.resources[k]).isInteger() && quantity(self.resources[k]).asInteger() == oldSelf.resources[k]) : quantity(self.resources[k]).compareTo(quantity(oldSelf.resources[k])) == 0))))))",message="resources can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.leaderRole) == has(oldSelf.leaderRole) && (!has(self.leaderRole) || self.leaderRole == oldSelf.leaderRole) && has(self.successPolicy) == has(oldSelf.successPolicy) && (!has(self.successPolicy) || self.successPolicy == oldSelf.successPolicy) && has(self.workingDir) == has(oldSelf.workingDir) && (!has(self.workingDir) || self.workingDir == oldSelf.workingDir) && has(self.masterPort) == has(oldSelf.masterPort) && (!has(self.masterPort) || self.masterPort == oldSelf.masterPort) && has(self.rdma) == has(oldSelf.rdma) && (!has(self.rdma) || self.rdma == oldSelf.rdma))",message="leaderRole, successPolicy, workingDir, masterPort, and rdma can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.volumes) == has(oldSelf.volumes) && (!has(self.volumes) || self.volumes == oldSelf.volumes) && has(self.imagePullSecrets) == has(oldSelf.imagePullSecrets) && (!has(self.imagePullSecrets) || self.imagePullSecrets == oldSelf.imagePullSecrets) && has(self.imagePullPolicy) == has(oldSelf.imagePullPolicy) && (!has(self.imagePullPolicy) || self.imagePullPolicy == oldSelf.imagePullPolicy))",message="volumes, imagePullSecrets, and imagePullPolicy can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (((!has(self.nodeSelector) || size(self.nodeSelector) == 0) == (!has(oldSelf.nodeSelector) || size(oldSelf.nodeSelector) == 0)) && (!has(self.nodeSelector) || size(self.nodeSelector) == 0 || self.nodeSelector == oldSelf.nodeSelector) && has(self.tolerations) == has(oldSelf.tolerations) && (!has(self.tolerations) || self.tolerations == oldSelf.tolerations) && ((!has(self.podLabels) || size(self.podLabels) == 0) == (!has(oldSelf.podLabels) || size(oldSelf.podLabels) == 0)) && (!has(self.podLabels) || size(self.podLabels) == 0 || self.podLabels == oldSelf.podLabels) && ((!has(self.podAnnotations) || size(self.podAnnotations) == 0) == (!has(oldSelf.podAnnotations) || size(oldSelf.podAnnotations) == 0)) && (!has(self.podAnnotations) || size(self.podAnnotations) == 0 || self.podAnnotations == oldSelf.podAnnotations))",message="nodeSelector, tolerations, podLabels, and podAnnotations can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.env) == has(oldSelf.env) && (!has(self.env) || self.env == oldSelf.env) && has(self.envFrom) == has(oldSelf.envFrom) && (!has(self.envFrom) || self.envFrom == oldSelf.envFrom))",message="env and envFrom can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.topology) == has(oldSelf.topology) && (!has(self.topology) || self.topology == oldSelf.topology) && has(self.spreadPolicy) == has(oldSelf.spreadPolicy) && (!has(self.spreadPolicy) || self.spreadPolicy == oldSelf.spreadPolicy) && has(self.checkpoint) == has(oldSelf.checkpoint) && (!has(self.checkpoint) || self.checkpoint == oldSelf.checkpoint) && has(self.preStopCommand) == has(oldSelf.preStopCommand) && (!has(self.preStopCommand) || self.preStopCommand == oldSelf.preStopCommand))",message="topology, spreadPolicy, checkpoint, and preStopCommand can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.schedulerName) == has(oldSelf.schedulerName) && (!has(self.schedulerName) || self.schedulerName == oldSelf.schedulerName) && has(self.priorityClassName) == has(oldSelf.priorityClassName) && (!has(self.priorityClassName) || self.priorityClassName == oldSelf.priorityClassName) && has(self.securityContext) == has(oldSelf.securityContext) && (!has(self.securityContext) || self.securityContext == oldSelf.securityContext) && has(self.serviceAccountName) == has(oldSelf.serviceAccountName) && (!has(self.serviceAccountName) || self.serviceAccountName == oldSelf.serviceAccountName) && has(self.runtimeClassName) == has(oldSelf.runtimeClassName) && (!has(self.runtimeClassName) || self.runtimeClassName == oldSelf.runtimeClassName))",message="schedulerName, priorityClassName, securityContext, serviceAccountName, and runtimeClassName can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.hostfile) == has(oldSelf.hostfile) && (!has(self.hostfile) || self.hostfile == oldSelf.hostfile) && has(self.ssh) == has(oldSelf.ssh) && (!has(self.ssh) || self.ssh == oldSelf.ssh) && has(self.preflight) == has(oldSelf.preflight) && (!has(self.preflight) || self.preflight == oldSelf.preflight) && has(self.terminationGracePeriodSeconds) == has(oldSelf.terminationGracePeriodSeconds) && (!has(self.terminationGracePeriodSeconds) || self.terminationGracePeriodSeconds == oldSelf.terminationGracePeriodSeconds) && ((has(self.debug) && has(self.debug.retainOnFailureSeconds)) ? self.debug.retainOnFailureSeconds : 0) == ((has(oldSelf.debug) && has(oldSelf.debug.retainOnFailureSeconds)) ? oldSelf.debug.retainOnFailureSeconds : 0))",message="hostfile, ssh, preflight, terminationGracePeriodSeconds, and debug.retainOnFailureSeconds can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.initContainers) == has(oldSelf.initContainers) && (!has(self.initContainers) || self.initContainers == oldSelf.initContainers) && has(self.sidecars) == has(oldSelf.sidecars) && (!has(self.sidecars) || self.sidecars == oldSelf.sidecars))",message="initContainers and sidecars can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [0,1,2,3,4,5,6,7].all(i, i >= size(self.roles) || (self.roles[i].name == oldSelf.roles[i].name && self.roles[i].replicas == oldSelf.roles[i].replicas && has(self.roles[i].image) == has(oldSelf.roles[i].image) && (!has(self.roles[i].image) || self.roles[i].image == oldSelf.roles[i].image) && has(self.roles[i].command) == has(oldSelf.roles[i].command) && (!has(self.roles[i].command) || self.roles[i].command == oldSelf.roles[i].command) && has(self.roles[i].args) == has(oldSelf.roles[i].args) && (!has(self.roles[i].args) || self.roles[i].args == oldSelf.roles[i].args) && has(self.roles[i].script) == has(oldSelf.roles[i].script) && (!has(self.roles[i].script) || self.roles[i].script == oldSelf.roles[i].script) && has(self.roles[i].workingDir) == has(oldSelf.roles[i].workingDir) && (!has(self.roles[i].workingDir) || self.roles[i].workingDir == oldSelf.roles[i].workingDir) && has(self.roles[i].rdma) == has(oldSelf.roles[i].rdma) && (!has(self.roles[i].rdma) || self.roles[i].rdma == oldSelf.roles[i].rdma) && has(self.roles[i].ports) == has(oldSelf.roles[i].ports) && (!has(self.roles[i].ports) || self.roles[i].ports == oldSelf.roles[i].ports))))",message="roles execution fields can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [0,1,2,3,4,5,6,7].all(i, i >= size(self.roles) || (has(self.roles[i].env) == has(oldSelf.roles[i].env) && (!has(self.roles[i].env) || self.roles[i].env == oldSelf.roles[i].env) && has(self.roles[i].envFrom) == has(oldSelf.roles[i].envFrom) && (!has(self.roles[i].envFrom) || self.roles[i].envFrom == oldSelf.roles[i].envFrom) && ((!has(self.roles[i].podLabels) || size(self.roles[i].podLabels) == 0) == (!has(oldSelf.roles[i].podLabels) || size(oldSelf.roles[i].podLabels) == 0)) && (!has(self.roles[i].podLabels) || size(self.roles[i].podLabels) == 0 || self.roles[i].podLabels == oldSelf.roles[i].podLabels) && ((!has(self.roles[i].podAnnotations) || size(self.roles[i].podAnnotations) == 0) == (!has(oldSelf.roles[i].podAnnotations) || size(oldSelf.roles[i].podAnnotations) == 0)) && (!has(self.roles[i].podAnnotations) || size(self.roles[i].podAnnotations) == 0 || self.roles[i].podAnnotations == oldSelf.roles[i].podAnnotations) && ((!has(self.roles[i].nodeSelector) || size(self.roles[i].nodeSelector) == 0) == (!has(oldSelf.roles[i].nodeSelector) || size(oldSelf.roles[i].nodeSelector) == 0)) && (!has(self.roles[i].nodeSelector) || size(self.roles[i].nodeSelector) == 0 || self.roles[i].nodeSelector == oldSelf.roles[i].nodeSelector) && has(self.roles[i].tolerations) == has(oldSelf.roles[i].tolerations) && (!has(self.roles[i].tolerations) || self.roles[i].tolerations == oldSelf.roles[i].tolerations))))",message="roles env and scheduling fields can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [0,1,2,3,4,5,6,7].all(i, i >= size(self.roles) || (has(self.roles[i].topology) == has(oldSelf.roles[i].topology) && (!has(self.roles[i].topology) || self.roles[i].topology == oldSelf.roles[i].topology) && has(self.roles[i].spreadPolicy) == has(oldSelf.roles[i].spreadPolicy) && (!has(self.roles[i].spreadPolicy) || self.roles[i].spreadPolicy == oldSelf.roles[i].spreadPolicy) && has(self.roles[i].dependsOn) == has(oldSelf.roles[i].dependsOn) && (!has(self.roles[i].dependsOn) || self.roles[i].dependsOn == oldSelf.roles[i].dependsOn) && has(self.roles[i].readyCheck) == has(oldSelf.roles[i].readyCheck) && (!has(self.roles[i].readyCheck) || self.roles[i].readyCheck == oldSelf.roles[i].readyCheck) && has(self.roles[i].rendezvousScope) == has(oldSelf.roles[i].rendezvousScope) && (!has(self.roles[i].rendezvousScope) || self.roles[i].rendezvousScope == oldSelf.roles[i].rendezvousScope) && has(self.roles[i].restartPolicy) == has(oldSelf.roles[i].restartPolicy) && (!has(self.roles[i].restartPolicy) || self.roles[i].restartPolicy == oldSelf.roles[i].restartPolicy) && has(self.roles[i].maxPodFailures) == has(oldSelf.roles[i].maxPodFailures) && (!has(self.roles[i].maxPodFailures) || self.roles[i].maxPodFailures == oldSelf.roles[i].maxPodFailures) && has(self.roles[i].preStopCommand) == has(oldSelf.roles[i].preStopCommand) && (!has(self.roles[i].preStopCommand) || self.roles[i].preStopCommand == oldSelf.roles[i].preStopCommand) && has(self.roles[i].slots) == has(oldSelf.roles[i].slots) && (!has(self.roles[i].slots) || self.roles[i].slots == oldSelf.roles[i].slots))))",message="roles topology and mechanism fields can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [0].all(i, i >= size(self.roles) || (((!has(self.roles[i].resources) || size(self.roles[i].resources) == 0) == (!has(oldSelf.roles[i].resources) || size(oldSelf.roles[i].resources) == 0)) && (!has(self.roles[i].resources) || size(self.roles[i].resources) == 0 || (size(self.roles[i].resources) == size(oldSelf.roles[i].resources) && self.roles[i].resources.all(k, k in oldSelf.roles[i].resources && (type(self.roles[i].resources[k]) == int ? (type(oldSelf.roles[i].resources[k]) == int ? self.roles[i].resources[k] == oldSelf.roles[i].resources[k] : (quantity(oldSelf.roles[i].resources[k]).isInteger() && quantity(oldSelf.roles[i].resources[k]).asInteger() == self.roles[i].resources[k])) : (type(oldSelf.roles[i].resources[k]) == int ? (quantity(self.roles[i].resources[k]).isInteger() && quantity(self.roles[i].resources[k]).asInteger() == oldSelf.roles[i].resources[k]) : quantity(self.roles[i].resources[k]).compareTo(quantity(oldSelf.roles[i].resources[k])) == 0))))))))",message="roles[].resources can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [1].all(i, i >= size(self.roles) || (((!has(self.roles[i].resources) || size(self.roles[i].resources) == 0) == (!has(oldSelf.roles[i].resources) || size(oldSelf.roles[i].resources) == 0)) && (!has(self.roles[i].resources) || size(self.roles[i].resources) == 0 || (size(self.roles[i].resources) == size(oldSelf.roles[i].resources) && self.roles[i].resources.all(k, k in oldSelf.roles[i].resources && (type(self.roles[i].resources[k]) == int ? (type(oldSelf.roles[i].resources[k]) == int ? self.roles[i].resources[k] == oldSelf.roles[i].resources[k] : (quantity(oldSelf.roles[i].resources[k]).isInteger() && quantity(oldSelf.roles[i].resources[k]).asInteger() == self.roles[i].resources[k])) : (type(oldSelf.roles[i].resources[k]) == int ? (quantity(self.roles[i].resources[k]).isInteger() && quantity(self.roles[i].resources[k]).asInteger() == oldSelf.roles[i].resources[k]) : quantity(self.roles[i].resources[k]).compareTo(quantity(oldSelf.roles[i].resources[k])) == 0))))))))",message="roles[].resources can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [2].all(i, i >= size(self.roles) || (((!has(self.roles[i].resources) || size(self.roles[i].resources) == 0) == (!has(oldSelf.roles[i].resources) || size(oldSelf.roles[i].resources) == 0)) && (!has(self.roles[i].resources) || size(self.roles[i].resources) == 0 || (size(self.roles[i].resources) == size(oldSelf.roles[i].resources) && self.roles[i].resources.all(k, k in oldSelf.roles[i].resources && (type(self.roles[i].resources[k]) == int ? (type(oldSelf.roles[i].resources[k]) == int ? self.roles[i].resources[k] == oldSelf.roles[i].resources[k] : (quantity(oldSelf.roles[i].resources[k]).isInteger() && quantity(oldSelf.roles[i].resources[k]).asInteger() == self.roles[i].resources[k])) : (type(oldSelf.roles[i].resources[k]) == int ? (quantity(self.roles[i].resources[k]).isInteger() && quantity(self.roles[i].resources[k]).asInteger() == oldSelf.roles[i].resources[k]) : quantity(self.roles[i].resources[k]).compareTo(quantity(oldSelf.roles[i].resources[k])) == 0))))))))",message="roles[].resources can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [3].all(i, i >= size(self.roles) || (((!has(self.roles[i].resources) || size(self.roles[i].resources) == 0) == (!has(oldSelf.roles[i].resources) || size(oldSelf.roles[i].resources) == 0)) && (!has(self.roles[i].resources) || size(self.roles[i].resources) == 0 || (size(self.roles[i].resources) == size(oldSelf.roles[i].resources) && self.roles[i].resources.all(k, k in oldSelf.roles[i].resources && (type(self.roles[i].resources[k]) == int ? (type(oldSelf.roles[i].resources[k]) == int ? self.roles[i].resources[k] == oldSelf.roles[i].resources[k] : (quantity(oldSelf.roles[i].resources[k]).isInteger() && quantity(oldSelf.roles[i].resources[k]).asInteger() == self.roles[i].resources[k])) : (type(oldSelf.roles[i].resources[k]) == int ? (quantity(self.roles[i].resources[k]).isInteger() && quantity(self.roles[i].resources[k]).asInteger() == oldSelf.roles[i].resources[k]) : quantity(self.roles[i].resources[k]).compareTo(quantity(oldSelf.roles[i].resources[k])) == 0))))))))",message="roles[].resources can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [4].all(i, i >= size(self.roles) || (((!has(self.roles[i].resources) || size(self.roles[i].resources) == 0) == (!has(oldSelf.roles[i].resources) || size(oldSelf.roles[i].resources) == 0)) && (!has(self.roles[i].resources) || size(self.roles[i].resources) == 0 || (size(self.roles[i].resources) == size(oldSelf.roles[i].resources) && self.roles[i].resources.all(k, k in oldSelf.roles[i].resources && (type(self.roles[i].resources[k]) == int ? (type(oldSelf.roles[i].resources[k]) == int ? self.roles[i].resources[k] == oldSelf.roles[i].resources[k] : (quantity(oldSelf.roles[i].resources[k]).isInteger() && quantity(oldSelf.roles[i].resources[k]).asInteger() == self.roles[i].resources[k])) : (type(oldSelf.roles[i].resources[k]) == int ? (quantity(self.roles[i].resources[k]).isInteger() && quantity(self.roles[i].resources[k]).asInteger() == oldSelf.roles[i].resources[k]) : quantity(self.roles[i].resources[k]).compareTo(quantity(oldSelf.roles[i].resources[k])) == 0))))))))",message="roles[].resources can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [5].all(i, i >= size(self.roles) || (((!has(self.roles[i].resources) || size(self.roles[i].resources) == 0) == (!has(oldSelf.roles[i].resources) || size(oldSelf.roles[i].resources) == 0)) && (!has(self.roles[i].resources) || size(self.roles[i].resources) == 0 || (size(self.roles[i].resources) == size(oldSelf.roles[i].resources) && self.roles[i].resources.all(k, k in oldSelf.roles[i].resources && (type(self.roles[i].resources[k]) == int ? (type(oldSelf.roles[i].resources[k]) == int ? self.roles[i].resources[k] == oldSelf.roles[i].resources[k] : (quantity(oldSelf.roles[i].resources[k]).isInteger() && quantity(oldSelf.roles[i].resources[k]).asInteger() == self.roles[i].resources[k])) : (type(oldSelf.roles[i].resources[k]) == int ? (quantity(self.roles[i].resources[k]).isInteger() && quantity(self.roles[i].resources[k]).asInteger() == oldSelf.roles[i].resources[k]) : quantity(self.roles[i].resources[k]).compareTo(quantity(oldSelf.roles[i].resources[k])) == 0))))))))",message="roles[].resources can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [6].all(i, i >= size(self.roles) || (((!has(self.roles[i].resources) || size(self.roles[i].resources) == 0) == (!has(oldSelf.roles[i].resources) || size(oldSelf.roles[i].resources) == 0)) && (!has(self.roles[i].resources) || size(self.roles[i].resources) == 0 || (size(self.roles[i].resources) == size(oldSelf.roles[i].resources) && self.roles[i].resources.all(k, k in oldSelf.roles[i].resources && (type(self.roles[i].resources[k]) == int ? (type(oldSelf.roles[i].resources[k]) == int ? self.roles[i].resources[k] == oldSelf.roles[i].resources[k] : (quantity(oldSelf.roles[i].resources[k]).isInteger() && quantity(oldSelf.roles[i].resources[k]).asInteger() == self.roles[i].resources[k])) : (type(oldSelf.roles[i].resources[k]) == int ? (quantity(self.roles[i].resources[k]).isInteger() && quantity(self.roles[i].resources[k]).asInteger() == oldSelf.roles[i].resources[k]) : quantity(self.roles[i].resources[k]).compareTo(quantity(oldSelf.roles[i].resources[k])) == 0))))))))",message="roles[].resources can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (size(self.roles) == size(oldSelf.roles) && [7].all(i, i >= size(self.roles) || (((!has(self.roles[i].resources) || size(self.roles[i].resources) == 0) == (!has(oldSelf.roles[i].resources) || size(oldSelf.roles[i].resources) == 0)) && (!has(self.roles[i].resources) || size(self.roles[i].resources) == 0 || (size(self.roles[i].resources) == size(oldSelf.roles[i].resources) && self.roles[i].resources.all(k, k in oldSelf.roles[i].resources && (type(self.roles[i].resources[k]) == int ? (type(oldSelf.roles[i].resources[k]) == int ? self.roles[i].resources[k] == oldSelf.roles[i].resources[k] : (quantity(oldSelf.roles[i].resources[k]).isInteger() && quantity(oldSelf.roles[i].resources[k]).asInteger() == self.roles[i].resources[k])) : (type(oldSelf.roles[i].resources[k]) == int ? (quantity(self.roles[i].resources[k]).isInteger() && quantity(self.roles[i].resources[k]).asInteger() == oldSelf.roles[i].resources[k]) : quantity(self.roles[i].resources[k]).compareTo(quantity(oldSelf.roles[i].resources[k])) == 0))))))))",message="roles[].resources can only change with a re-run (increment spec.runID)"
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

// EffectiveLeaderRole returns spec.leaderRole if set, else spec.roles[0].name.
func (s *TrainTaskSpec) EffectiveLeaderRole() string {
	if s.LeaderRole != "" {
		return s.LeaderRole
	}
	if len(s.Roles) > 0 {
		return s.Roles[0].Name
	}
	return ""
}

// DesiredTotalWorkers returns the target pod count summed across spec.roles[].
func (s *TrainTaskSpec) DesiredTotalWorkers() int32 {
	var total int32
	for i := range s.Roles {
		total += max(s.Roles[i].Replicas, 1)
	}
	return total
}

// EffectiveAutoRestart returns true unless AutoRestart is explicitly set to false.
func (s *TrainTaskSpec) EffectiveAutoRestart() bool {
	if s.FaultTolerance.AutoRestart == nil {
		return true
	}
	return *s.FaultTolerance.AutoRestart
}

// EffectiveMaxRestarts returns the failure-class budget, honouring AutoRestart.
func (s *TrainTaskSpec) EffectiveMaxRestarts() int32 {
	if !s.EffectiveAutoRestart() {
		return 0
	}
	if s.FaultTolerance.MaxRestarts == nil {
		return 10
	}
	return *s.FaultTolerance.MaxRestarts
}

// EffectiveMaxPreemptions returns the preemption budget, honouring AutoRestart.
func (s *TrainTaskSpec) EffectiveMaxPreemptions() int32 {
	if !s.EffectiveAutoRestart() {
		return 0
	}
	if s.FaultTolerance.MaxPreemptions == nil {
		return 40
	}
	return *s.FaultTolerance.MaxPreemptions
}

// EffectiveMaxNodeFailures returns the node-failure budget, honouring AutoRestart.
func (s *TrainTaskSpec) EffectiveMaxNodeFailures() int32 {
	if !s.EffectiveAutoRestart() {
		return 0
	}
	if s.FaultTolerance.MaxNodeFailures == nil {
		return 20
	}
	return *s.FaultTolerance.MaxNodeFailures
}

// EffectiveQueueTimeoutSeconds returns the queue wait timeout in seconds (0 = unlimited, default 86400).
func (s *TrainTaskSpec) EffectiveQueueTimeoutSeconds() int64 {
	if s.FaultTolerance.QueueTimeoutSeconds == nil {
		return 86400
	}
	return *s.FaultTolerance.QueueTimeoutSeconds
}

// EffectiveMaxRuntimeSeconds returns the max active runtime limit in seconds (0 = unlimited, default 604800).
func (s *TrainTaskSpec) EffectiveMaxRuntimeSeconds() int64 {
	if s.FaultTolerance.MaxRuntimeSeconds == nil {
		return 604800
	}
	return *s.FaultTolerance.MaxRuntimeSeconds
}

// EffectiveStartupTimeoutSeconds returns the role startup timeout in seconds (default 900).
func (s *TrainTaskSpec) EffectiveStartupTimeoutSeconds() int64 {
	if s.FaultTolerance.StartupTimeoutSeconds == nil || *s.FaultTolerance.StartupTimeoutSeconds <= 0 {
		return 900
	}
	return *s.FaultTolerance.StartupTimeoutSeconds
}

// WantsRunning reports whether the task should currently hold resources.
func (s *TrainTaskSpec) WantsRunning() bool {
	return !s.Suspend
}
