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

// SuccessPolicyOperator controls how TargetRoles are evaluated for round completion.
// +kubebuilder:validation:Enum=All;Any
type SuccessPolicyOperator string

const (
	// SuccessPolicyOperatorAll requires all target roles to exit 0 (default).
	SuccessPolicyOperatorAll SuccessPolicyOperator = "All"
	// SuccessPolicyOperatorAny marks the round Succeeded once any target role exits 0.
	SuccessPolicyOperatorAny SuccessPolicyOperator = "Any"
)

// SuccessPolicySpec defines which roles determine round success, aligned with JobSet SuccessPolicy.
type SuccessPolicySpec struct {
	// Operator selects All (default) or Any evaluation across TargetRoles.
	// +optional
	// +kubebuilder:default=All
	Operator SuccessPolicyOperator `json:"operator,omitempty"`

	// TargetRoles lists role names evaluated by Operator. Empty means all roles in spec.roles[].
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	TargetRoles []string `json:"targetRoles,omitempty"`
}

// RoleDependencyStatus defines the upstream role condition required before a dependent role starts.
// +kubebuilder:validation:Enum=Ready;Complete
type RoleDependencyStatus string

const (
	// RoleDependencyReady waits until all pods of the referenced role are Ready.
	RoleDependencyReady RoleDependencyStatus = "Ready"
	// RoleDependencyComplete waits until the referenced role completes with exit code 0.
	RoleDependencyComplete RoleDependencyStatus = "Complete"
)

// RoleDependencySpec declares a startup ordering dependency on another role in spec.roles[].
type RoleDependencySpec struct {
	// Role names the upstream role in spec.roles[].
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=24
	// +kubebuilder:validation:Pattern=`^[a-z]([-a-z0-9]*[a-z0-9])?$`
	Role string `json:"role"`

	// Status selects Ready or Complete as the startup gate.
	Status RoleDependencyStatus `json:"status"`
}

// SpreadPolicy controls per-role host anti-affinity across replicas.
// +kubebuilder:validation:Enum=Preferred;Required;None
type SpreadPolicy string

const (
	// SpreadPolicyPreferred prefers placing replicas of the same role on distinct hosts (default).
	SpreadPolicyPreferred SpreadPolicy = "Preferred"
	// SpreadPolicyRequired enforces at most one replica of the role per host (forced when hostNetwork=true).
	SpreadPolicyRequired SpreadPolicy = "Required"
	// SpreadPolicyNone disables anti-affinity so replicas can bin-pack onto shared hosts.
	SpreadPolicyNone SpreadPolicy = "None"
)

// RoleRestartPolicy controls the failure blast radius of a role.
// +kubebuilder:validation:Enum=Round;Pod
type RoleRestartPolicy string

const (
	// RoleRestartPolicyRound ends and restarts the whole round on failure (default, for tightly coupled collectives).
	RoleRestartPolicyRound RoleRestartPolicy = "Round"
	// RoleRestartPolicyPod recreates only the failed pod in-place up to maxPodFailures without disrupting peer roles.
	RoleRestartPolicyPod RoleRestartPolicy = "Pod"
)

// RendezvousScope controls whether and how MASTER_ADDR / PET_* rendezvous variables are injected for a role.
// +kubebuilder:validation:Enum=Task;Role;None
type RendezvousScope string

const (
	// RendezvousScopeTask points MASTER_ADDR / PET_MASTER_ADDR to spec.leaderRole rank-0 (default).
	RendezvousScopeTask RendezvousScope = "Task"
	// RendezvousScopeRole points MASTER_ADDR / PET_MASTER_ADDR to this role's own rank-0 (ROLE_LEADER_ADDR).
	RendezvousScopeRole RendezvousScope = "Role"
	// RendezvousScopeNone omits MASTER_* / NNODES / NODE_RANK / PET_* injection for non-collective roles.
	RendezvousScopeNone RendezvousScope = "None"
)

// TopologySpec controls rack/block/switch-level co-location for multi-worker jobs.
// +kubebuilder:validation:XValidation:rule="((has(self.required) && size(self.required) > 0) ? 1 : 0) + ((has(self.preferred) && size(self.preferred) > 0) ? 1 : 0) + ((has(self.unconstrained) && self.unconstrained) ? 1 : 0) <= 1",message="topology.required, topology.preferred, and topology.unconstrained are mutually exclusive"
type TopologySpec struct {
	// Required enforces strict placement within a single topology domain label,
	// e.g. "topology.kubernetes.io/zone" or "cloud.provider.com/topology-block".
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$`
	Required string `json:"required,omitempty"`

	// Preferred expresses a soft preference for co-location within a topology domain.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$`
	Preferred string `json:"preferred,omitempty"`

	// Unconstrained explicitly opts a role out of topology placement constraints (both Kueue TAS and standalone PodAffinity).
	// +optional
	Unconstrained bool `json:"unconstrained,omitempty"`
}

// PodSecurityContextSpec exposes only safe UID/GID identity controls (compatible with PSA restricted).
type PodSecurityContextSpec struct {
	// RunAsUser sets the UID for worker containers.
	// +optional
	// +kubebuilder:validation:Minimum=0
	RunAsUser *int64 `json:"runAsUser,omitempty"`

	// RunAsGroup sets the primary GID for worker containers.
	// +optional
	// +kubebuilder:validation:Minimum=0
	RunAsGroup *int64 `json:"runAsGroup,omitempty"`

	// FSGroup sets the supplemental filesystem group for mounted volumes.
	// +optional
	// +kubebuilder:validation:Minimum=0
	FSGroup *int64 `json:"fsGroup,omitempty"`

	// RunAsNonRoot requires containers to run as a non-root user.
	// +optional
	RunAsNonRoot *bool `json:"runAsNonRoot,omitempty"`
}

// TCPSocketProbeSpec checks readiness by opening a TCP connection on Port.
type TCPSocketProbeSpec struct {
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

// HTTPGetProbeSpec checks readiness by issuing an HTTP(S) GET request.
type HTTPGetProbeSpec struct {
	// +optional
	// +kubebuilder:default="/"
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	Path string `json:"path,omitempty"`

	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`

	// +optional
	// +kubebuilder:validation:Enum=HTTP;HTTPS
	Scheme corev1.URIScheme `json:"scheme,omitempty"`
}

// ExecProbeSpec checks readiness by executing Command directly as argv (not via shell).
type ExecProbeSpec struct {
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	Command []string `json:"command"`
}

// ReadyCheckSpec defines a restricted startup probe orthogonal to DebugHolding's readinessProbe.
// +kubebuilder:validation:XValidation:rule="(has(self.tcpSocket) ? 1 : 0) + (has(self.httpGet) ? 1 : 0) + (has(self.exec) ? 1 : 0) == 1",message="readyCheck must specify exactly one of tcpSocket, httpGet, or exec"
type ReadyCheckSpec struct {
	// +optional
	TCPSocket *TCPSocketProbeSpec `json:"tcpSocket,omitempty"`

	// +optional
	HTTPGet *HTTPGetProbeSpec `json:"httpGet,omitempty"`

	// +optional
	Exec *ExecProbeSpec `json:"exec,omitempty"`

	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=600
	InitialDelaySeconds int32 `json:"initialDelaySeconds,omitempty"`

	// +optional
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=60
	PeriodSeconds int32 `json:"periodSeconds,omitempty"`

	// +optional
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=30
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`

	// +optional
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=360
	FailureThreshold int32 `json:"failureThreshold,omitempty"`
}

// HostfileFormat selects the line format written to /var/run/training/hostfile.
// +kubebuilder:validation:Enum=OpenMPI;Plain;Both
type HostfileFormat string

const (
	// HostfileFormatOpenMPI writes "<host> slots=<N>" lines.
	HostfileFormatOpenMPI HostfileFormat = "OpenMPI"
	// HostfileFormatPlain writes one "<host>" per line.
	HostfileFormatPlain HostfileFormat = "Plain"
	// HostfileFormatBoth writes OpenMPI format to hostfile and plain hostnames to hostfile.plain.
	HostfileFormatBoth HostfileFormat = "Both"
)

// HostfileSpec enables zero-ConfigMap deterministic hostfile & topology.json materialization
// via the system training-bootstrap initContainer.
type HostfileSpec struct {
	// Format selects OpenMPI (default), Plain, or Both.
	// +optional
	// +kubebuilder:default=OpenMPI
	Format HostfileFormat `json:"format,omitempty"`

	// Roles limits which roles are written into hostfile; empty includes all roles in spec.roles[].
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	Roles []string `json:"roles,omitempty"`
}

// SSHSpec enables inter-pod SSH connectivity across roles. When SecretName is omitted,
// the controller automatically generates a per-task immutable Ed25519 Secret (owned by
// the TrainTask via garbage collection) using write-only secrets create RBAC. When Image
// and --sshd-image are unset and --runtime-image is configured, the operator injects a
// pure-Go static ssh/sshd helper so user images need not pre-install OpenSSH.
// +kubebuilder:validation:XValidation:rule="(!has(self.privateKeyFile) || !(self.privateKeyFile in ['.', '..'])) && (!has(self.authorizedKeysFile) || !(self.authorizedKeysFile in ['.', '..'])) && (!has(self.hostKeyFile) || !(self.hostKeyFile in ['.', '..']))",message="SSH key filenames must not be '.' or '..'"
type SSHSpec struct {
	// SecretName optionally names an existing Secret in the same namespace containing SSH keys.
	// When omitted, the controller auto-generates an immutable Ed25519 keypair Secret for the task.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`
	SecretName string `json:"secretName,omitempty"`

	// Port is the non-privileged sshd listening port (default 2222).
	// +optional
	// +kubebuilder:default=2222
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`

	// ServerRoles lists roles running sshd (in-process inside the main container when using the
	// built-in runtime or script mode, or as a non-privileged native sidecar when an external sshd image is set).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	// +listType=set
	ServerRoles []string `json:"serverRoles"`

	// ClientRoles lists roles receiving /var/run/training/ssh/config and SSH client integration;
	// empty defaults to all roles in spec.roles[] (supporting both launcher->worker and symmetric worker-0->worker-N topologies).
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	ClientRoles []string `json:"clientRoles,omitempty"`

	// Image optionally overrides the sshd sidecar image (falls back to --sshd-image; when both are
	// unset and --runtime-image is configured, the built-in pure-Go ssh/sshd helper is injected).
	// +optional
	Image string `json:"image,omitempty"`

	// PrivateKeyFile names the private key file inside the SSH Secret (default "id_rsa";
	// auto-generated Secrets provide both "id_rsa" and "id_ed25519").
	// +optional
	// +kubebuilder:default="id_rsa"
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._-]+$`
	PrivateKeyFile string `json:"privateKeyFile,omitempty"`

	// AuthorizedKeysFile names the authorized_keys file inside the SSH Secret (default "authorized_keys").
	// +optional
	// +kubebuilder:default="authorized_keys"
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._-]+$`
	AuthorizedKeysFile string `json:"authorizedKeysFile,omitempty"`

	// HostKeyFile optionally names a pre-generated SSH host key inside the SSH Secret
	// (default "ssh_host_ed25519_key" when present, as auto-generated Secrets provide);
	// when absent, an ephemeral ed25519 host key is generated automatically.
	// +optional
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._-]+$`
	HostKeyFile string `json:"hostKeyFile,omitempty"`
}

// PortExposeTarget selects which pods receive traffic from an exposed port Service.
// +kubebuilder:validation:Enum=Leader;All
type PortExposeTarget string

const (
	// PortExposeTargetLeader routes Service traffic to the rank-0 / leader pod of the role (default).
	PortExposeTargetLeader PortExposeTarget = "Leader"
	// PortExposeTargetAll load-balances Service traffic across all replicas of the role.
	PortExposeTargetAll PortExposeTarget = "All"
)

// ContainerPortSpec exposes a container port on workers and optionally creates a Service
// targeting the leader / rank-0 pod (or all role pods) for TensorBoard, Ray Dashboard, or profiling.
// +kubebuilder:validation:XValidation:rule="!has(self.exposeTarget) || (has(self.expose) && self.expose)",message="exposeTarget requires expose=true"
type ContainerPortSpec struct {
	// Name uniquely identifies the port within the task (IANA RFC 6335 service name, <=15 chars).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=15
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="!self.contains('--') && self.matches('.*[a-z].*')",message="port name must contain at least one lowercase letter [a-z] and must not contain consecutive hyphens '--'"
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
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`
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

// RoleSpec defines one role inside a TrainTask (single-role or heterogeneous multi-role).
// +kubebuilder:validation:XValidation:rule="self.name != 'role' && self.name != 'pet' && !self.name.startsWith('pet-')",message="role.name cannot collide with reserved platform environment prefixes (role, pet, pet-*)"
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="role.script is mutually exclusive with role.command and role.args"
// +kubebuilder:validation:XValidation:rule="!has(self.workingDir) || size(self.workingDir) == 0 || (self.workingDir.startsWith('/') && !self.workingDir.split('/').exists(seg, seg == '..'))",message="role.workingDir must be an absolute path without '..'"
// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-'))",message="role.resources cannot request hugepages-*"
// +kubebuilder:validation:XValidation:rule="!has(self.podLabels) || self.podLabels.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('training.scclabs.dev/') && !k.startsWith('app.kubernetes.io/') && !k.startsWith('jobset.sigs.k8s.io/'))",message="role.podLabels cannot use reserved kueue.x-k8s.io/, training.scclabs.dev/, app.kubernetes.io/, or jobset.sigs.k8s.io/ prefixes"
// +kubebuilder:validation:XValidation:rule="!has(self.podAnnotations) || self.podAnnotations.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('training.scclabs.dev/') && !k.startsWith('jobset.sigs.k8s.io/'))",message="role.podAnnotations cannot use reserved kueue.x-k8s.io/, training.scclabs.dev/, or jobset.sigs.k8s.io/ prefixes"
// +kubebuilder:validation:XValidation:rule="!has(self.dependsOn) || self.dependsOn.all(d, d.role != self.name)",message="role cannot depend on itself"
// +kubebuilder:validation:XValidation:rule="!has(self.maxPodFailures) || (has(self.restartPolicy) && self.restartPolicy == 'Pod')",message="role.maxPodFailures is only allowed when role.restartPolicy is Pod"
// +kubebuilder:validation:XValidation:rule="!has(self.env) || self.env.all(e, !(e.name in ['TASK_ID','RUN_ID','RESTART_COUNT','CHECKPOINT_DIR','ROLE_NAME','ROLE_INDEX','ROLE_REPLICAS','ROLE_LEADER_ADDR','TOTAL_WORKERS','LEADER_ADDR','JOBSET_DNS_SUBDOMAIN','TRAINING_HOSTFILE','TRAINING_TOPOLOGY_FILE','TRAINING_SSH_CONFIG','TRAINING_PREFLIGHT_RESULT_FILE']))",message="role.env cannot override reserved platform variables"
// +kubebuilder:validation:XValidation:rule="(has(self.rendezvousScope) && self.rendezvousScope == 'None') || !has(self.env) || self.env.all(e, !(e.name in ['NNODES','NODE_RANK','MASTER_ADDR','MASTER_PORT']) && !e.name.startsWith('PET_'))",message="role.env cannot override rendezvous variables (NNODES, NODE_RANK, MASTER_ADDR, MASTER_PORT, PET_*) unless rendezvousScope is None"
// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each role.envFrom entry must set exactly one of configMapRef or secretRef"
type RoleSpec struct {
	// Name uniquely identifies the role (DNS-1035 label starting with [a-z], <=24 chars to fit JobSet's 63-char DNS-1035 pod name budget).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=24
	// +kubebuilder:validation:Pattern=`^[a-z]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Replicas is the number of pods for this role (1-256).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	Replicas int32 `json:"replicas"`

	// Image overrides spec.image for this role.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image,omitempty"`

	// Command sets Kubernetes-native exec argv for this role (replaces top-level command/args/script atomically).
	// Mutually exclusive with role.script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Args sets Kubernetes-native exec args for this role (replaces top-level command/args/script atomically;
	// may be set alone to reuse the container image's ENTRYPOINT). Mutually exclusive with role.script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	Args []string `json:"args,omitempty"`

	// Script runs a non-login POSIX shell script for this role (replaces top-level command/args/script atomically).
	// Mutually exclusive with role.command and role.args.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	Script string `json:"script,omitempty"`

	// WorkingDir overrides spec.workingDir for this role.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	WorkingDir string `json:"workingDir,omitempty"`

	// Resources merges per-role Kubernetes ResourceList keys over spec.resources and renders symmetrically
	// into container Requests == Limits (Guaranteed QoS). Omitting GPU keys creates a CPU-only role.
	// +optional
	// +kubebuilder:validation:MaxProperties=8
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`

	// RDMA explicitly enables or disables RDMA devices/networking for this role, overriding spec.rdma.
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

	// PodLabels merges role-specific custom labels into this role's PodTemplate
	// (e.g. external mutating webhook selectors such as workspace.scclabs.dev/instance-type).
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	PodLabels map[string]string `json:"podLabels,omitempty"`

	// PodAnnotations merges role-specific custom annotations into this role's PodTemplate
	// (e.g. Multus network annotations).
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// NodeSelector merges role-specific node selector constraints (e.g. nvidia.com/gpu.product).
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations appends role-specific tolerations.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Topology overrides spec.topology for this role (supports unconstrained: true to opt out of GPU topology domains).
	// +optional
	Topology *TopologySpec `json:"topology,omitempty"`

	// SpreadPolicy overrides spec.spreadPolicy for this role (Preferred, Required, or None).
	// +optional
	SpreadPolicy SpreadPolicy `json:"spreadPolicy,omitempty"`

	// DependsOn declares startup ordering gates on other roles (AND semantics, max 5).
	// +optional
	// +listType=map
	// +listMapKey=role
	// +kubebuilder:validation:MaxItems=5
	DependsOn []RoleDependencySpec `json:"dependsOn,omitempty"`

	// ReadyCheck renders as the main container's startupProbe so dependsOn: Ready waits for real service readiness.
	// +optional
	ReadyCheck *ReadyCheckSpec `json:"readyCheck,omitempty"`

	// RendezvousScope controls MASTER_ADDR / PET_* injection (Task, Role, or None).
	// +optional
	RendezvousScope RendezvousScope `json:"rendezvousScope,omitempty"`

	// RestartPolicy controls failure blast radius for this role (Round or Pod; defaults to Round).
	// +optional
	RestartPolicy RoleRestartPolicy `json:"restartPolicy,omitempty"`

	// MaxPodFailures sets the per-role child Job backoffLimit when RestartPolicy is Pod (1-100, default 10).
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	MaxPodFailures *int32 `json:"maxPodFailures,omitempty"`

	// PreStopCommand overrides spec.preStopCommand for this role's container preStop lifecycle hook.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	PreStopCommand string `json:"preStopCommand,omitempty"`

	// Slots explicitly overrides the per-pod process slot count written into spec.hostfile and topology.json.
	// +optional
	// +kubebuilder:validation:Minimum=1
	Slots *int32 `json:"slots,omitempty"`
}

// EffectiveRestartPolicy returns Pod only when explicitly configured, otherwise Round.
func (r RoleSpec) EffectiveRestartPolicy() RoleRestartPolicy {
	if r.RestartPolicy == RoleRestartPolicyPod {
		return RoleRestartPolicyPod
	}
	return RoleRestartPolicyRound
}

// EffectiveRendezvousScope returns Role or None when explicitly configured, otherwise Task.
func (r RoleSpec) EffectiveRendezvousScope() RendezvousScope {
	switch r.RendezvousScope {
	case RendezvousScopeRole, RendezvousScopeNone:
		return r.RendezvousScope
	default:
		return RendezvousScopeTask
	}
}

// EffectiveMaxPodFailures returns the configured backoffLimit for Pod-restart roles (default 10).
func (r RoleSpec) EffectiveMaxPodFailures() int32 {
	if r.MaxPodFailures != nil && *r.MaxPodFailures > 0 {
		return *r.MaxPodFailures
	}
	return 10
}

// HasExecutionSpec reports whether the role declares any execution override (command, args, or script).
func (r RoleSpec) HasExecutionSpec() bool {
	return len(r.Command) > 0 || len(r.Args) > 0 || r.Script != ""
}

// SidecarSpec defines a restricted native Kubernetes sidecar container (restartPolicy=Always
// initContainer) that runs alongside the worker and terminates cleanly when the main container exits.
// +kubebuilder:validation:XValidation:rule="!(self.name in ['node', 'training-bootstrap', 'training-sshd'])",message="sidecar.name collides with a reserved operator container name"
// +kubebuilder:validation:XValidation:rule="!(has(self.leaderOnly) && self.leaderOnly && has(self.roles) && size(self.roles) > 0)",message="sidecar.leaderOnly and sidecar.roles are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="sidecar.script is mutually exclusive with sidecar.command and sidecar.args"
// +kubebuilder:validation:XValidation:rule="(has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0) || (has(self.script) && size(self.script) > 0)",message="sidecar requires at least one of command, args, or script"
// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-') && !k.startsWith('rdma/') && !(k in ['nvidia.com/gpu', 'nvidia.com/hostdev', 'amd.com/gpu']) && !k.startsWith('nvidia.com/mig-') && !k.startsWith('huawei.com/') && (type(self.resources[k]) == int ? self.resources[k] > 0 : quantity(self.resources[k]).compareTo(quantity('0')) > 0))",message="sidecar.resources entries must be > 0 and cannot request hugepages-*, GPU, or RDMA resources"
// +kubebuilder:validation:XValidation:rule="!has(self.env) || self.env.all(e, !(e.name in ['TASK_ID','RUN_ID','RESTART_COUNT','NNODES','NODE_RANK','MASTER_ADDR','MASTER_PORT','CHECKPOINT_DIR','ROLE_NAME','ROLE_INDEX','ROLE_REPLICAS','ROLE_LEADER_ADDR','TOTAL_WORKERS','LEADER_ADDR','JOBSET_DNS_SUBDOMAIN','TRAINING_HOSTFILE','TRAINING_TOPOLOGY_FILE','TRAINING_SSH_CONFIG','TRAINING_PREFLIGHT_RESULT_FILE']) && !e.name.startsWith('PET_'))",message="sidecar.env cannot override reserved platform variables or PET_* variables"
// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each sidecar.envFrom entry must set exactly one of configMapRef or secretRef"
type SidecarSpec struct {
	// Name identifies the sidecar container within the pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Image is the container image for the sidecar.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Command sets Kubernetes-native exec argv for the sidecar. Mutually exclusive with Script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Args sets Kubernetes-native exec args for the sidecar. Mutually exclusive with Script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	Args []string `json:"args,omitempty"`

	// Script runs a non-login POSIX shell script for the sidecar. Mutually exclusive with Command and Args.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	Script string `json:"script,omitempty"`

	// Ports optionally exposes ports served by the sidecar (e.g. TensorBoard :6006, Ray :8265).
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

	// Resources sets symmetric Requests == Limits (Guaranteed QoS) for the sidecar (defaults to 500m CPU, 1Gi memory).
	// +optional
	// +kubebuilder:validation:MaxProperties=6
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`

	// ReadyCheck renders as the native sidecar's startupProbe so the main container starts only after readiness.
	// +optional
	ReadyCheck *ReadyCheckSpec `json:"readyCheck,omitempty"`

	// LeaderOnly runs this sidecar only on the effective leader role. Mutually exclusive with Roles.
	// +optional
	LeaderOnly bool `json:"leaderOnly,omitempty"`

	// Roles restricts this sidecar to the listed role names in spec.roles[]. Mutually exclusive with LeaderOnly.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	Roles []string `json:"roles,omitempty"`
}

// InitContainerSpec defines a restricted pre-start container that shares the role's volumes.
// +kubebuilder:validation:XValidation:rule="!(self.name in ['node', 'training-bootstrap', 'training-sshd'])",message="initContainer.name collides with a reserved operator container name"
// +kubebuilder:validation:XValidation:rule="!(has(self.leaderOnly) && self.leaderOnly && has(self.roles) && size(self.roles) > 0)",message="initContainer.leaderOnly and initContainer.roles are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="initContainer.script is mutually exclusive with initContainer.command and initContainer.args"
// +kubebuilder:validation:XValidation:rule="(has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0) || (has(self.script) && size(self.script) > 0)",message="initContainer requires at least one of command, args, or script"
// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-') && !k.startsWith('rdma/') && !(k in ['nvidia.com/gpu', 'nvidia.com/hostdev', 'amd.com/gpu']) && !k.startsWith('nvidia.com/mig-') && !k.startsWith('huawei.com/') && (type(self.resources[k]) == int ? self.resources[k] > 0 : quantity(self.resources[k]).compareTo(quantity('0')) > 0))",message="initContainer.resources entries must be > 0 and cannot request hugepages-*, GPU, or RDMA resources"
// +kubebuilder:validation:XValidation:rule="!has(self.env) || self.env.all(e, !(e.name in ['TASK_ID','RUN_ID','RESTART_COUNT','NNODES','NODE_RANK','MASTER_ADDR','MASTER_PORT','CHECKPOINT_DIR','ROLE_NAME','ROLE_INDEX','ROLE_REPLICAS','ROLE_LEADER_ADDR','TOTAL_WORKERS','LEADER_ADDR','JOBSET_DNS_SUBDOMAIN','TRAINING_HOSTFILE','TRAINING_TOPOLOGY_FILE','TRAINING_SSH_CONFIG','TRAINING_PREFLIGHT_RESULT_FILE']) && !e.name.startsWith('PET_'))",message="initContainer.env cannot override reserved platform variables or PET_* variables"
// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each initContainer.envFrom entry must set exactly one of configMapRef or secretRef"
type InitContainerSpec struct {
	// Name identifies the init container within the pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Image is the container image for the init container.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Command sets Kubernetes-native exec argv for the init container. Mutually exclusive with Script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Args sets Kubernetes-native exec args for the init container. Mutually exclusive with Script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	Args []string `json:"args,omitempty"`

	// Script runs a non-login POSIX shell script for the init container. Mutually exclusive with Command and Args.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	Script string `json:"script,omitempty"`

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

	// Resources sets symmetric Requests == Limits (Guaranteed QoS) for the init container (defaults to 1 CPU, 2Gi memory).
	// +optional
	// +kubebuilder:validation:MaxProperties=6
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`

	// LeaderOnly runs this init container only on the effective leader role. Mutually exclusive with Roles.
	// +optional
	LeaderOnly bool `json:"leaderOnly,omitempty"`

	// Roles restricts this init container to the listed role names in spec.roles[]. Mutually exclusive with LeaderOnly.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	Roles []string `json:"roles,omitempty"`
}

// PreflightFailurePolicy controls how the controller responds to preflight failures.
// +kubebuilder:validation:Enum=IsolateAndRetry;FailFast
type PreflightFailurePolicy string

const (
	// PreflightFailurePolicyIsolateAndRetry isolates minority faulty nodes into status.excludedNodes
	// under the NodeFailure budget and reschedules, while avoiding node exclusion on majority/config errors.
	PreflightFailurePolicyIsolateAndRetry PreflightFailurePolicy = "IsolateAndRetry"
	// PreflightFailurePolicyFailFast ends the TrainTask immediately as Failed(PreflightFailed) without retrying.
	PreflightFailurePolicyFailFast PreflightFailurePolicy = "FailFast"
)

// PreflightBuiltinChecks configures zero-dependency built-in hardware and mount checks
// executed by training-runtime before any custom preflight command.
type PreflightBuiltinChecks struct {
	// GPU verifies accelerator device visibility and healthy count (defaults true when role uses GPUs).
	// +optional
	GPU *bool `json:"gpu,omitempty"`

	// RDMA verifies InfiniBand/RoCE devices in /sys/class/infiniband and active port state
	// (defaults true when role enables RDMA).
	// +optional
	RDMA *bool `json:"rdma,omitempty"`

	// MinRDMAPorts optionally requires at least this many ACTIVE RDMA ports per pod (1-32).
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=32
	MinRDMAPorts int32 `json:"minRDMAPorts,omitempty"`

	// MinRDMARateGbps optionally requires each active RDMA port rate to be >= this value in Gbps (1-1600).
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1600
	MinRDMARateGbps int32 `json:"minRDMARateGbps,omitempty"`

	// Storage verifies declared volumes and local checkpoint.dir are mounted and writable as configured
	// (defaults true when PVC volumes or local checkpoint.dir are present).
	// +optional
	Storage *bool `json:"storage,omitempty"`
}

// PreflightSpec configures in-place pre-start verification executed inside the main container
// before the training workload begins, sharing the exact allocated GPUs, RDMA HCAs, and mounts.
// +kubebuilder:validation:XValidation:rule="!(has(self.disabled) && self.disabled && (has(self.checks) || (has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0) || (has(self.script) && size(self.script) > 0) || (has(self.roles) && size(self.roles) > 0) || (has(self.commandRoles) && size(self.commandRoles) > 0)))",message="preflight.disabled=true cannot be combined with checks, command, args, script, roles, or commandRoles"
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="preflight.script is mutually exclusive with preflight.command and preflight.args"
// +kubebuilder:validation:XValidation:rule="!(has(self.args) && size(self.args) > 0) || (has(self.command) && size(self.command) > 0)",message="preflight.args requires preflight.command"
// +kubebuilder:validation:XValidation:rule="!(has(self.commandRoles) && size(self.commandRoles) > 0) || (has(self.command) && size(self.command) > 0) || (has(self.script) && size(self.script) > 0)",message="preflight.commandRoles requires preflight command or script"
type PreflightSpec struct {
	// Disabled explicitly opts out of cluster-level default preflight when operator defaults are enabled.
	// +optional
	Disabled bool `json:"disabled,omitempty"`

	// Roles restricts built-in preflight checks to the listed spec.roles[].name entries; empty applies to all roles.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	Roles []string `json:"roles,omitempty"`

	// Checks configures built-in GPU, RDMA, and storage checks (auto-enabled when omitted and !Disabled).
	// +optional
	Checks *PreflightBuiltinChecks `json:"checks,omitempty"`

	// Command sets a custom exec argv preflight check (e.g. NCCL bandwidth verifier). Mutually exclusive with Script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Args sets arguments for Command. Requires Command and is mutually exclusive with Script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	Args []string `json:"args,omitempty"`

	// Script runs a non-login POSIX shell custom preflight check. Mutually exclusive with Command and Args.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32768
	Script string `json:"script,omitempty"`

	// CommandRoles restricts custom command/args/script execution to specific roles (e.g. [launcher] in MPI topologies
	// while workers run built-in checks). Empty defaults to Roles (or all roles if Roles is empty).
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	CommandRoles []string `json:"commandRoles,omitempty"`

	// TimeoutSeconds bounds total preflight execution duration per pod (10-1800s, default 180s).
	// +optional
	// +kubebuilder:default=180
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=1800
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`

	// FailurePolicy selects IsolateAndRetry (default) or FailFast.
	// +optional
	// +kubebuilder:default=IsolateAndRetry
	FailurePolicy PreflightFailurePolicy `json:"failurePolicy,omitempty"`
}

// EffectiveFailurePolicy returns IsolateAndRetry unless FailFast is explicitly selected.
func (p *PreflightSpec) EffectiveFailurePolicy() PreflightFailurePolicy {
	if p != nil && p.FailurePolicy == PreflightFailurePolicyFailFast {
		return PreflightFailurePolicyFailFast
	}
	return PreflightFailurePolicyIsolateAndRetry
}

// EffectiveTimeoutSeconds returns TimeoutSeconds when positive, otherwise fallback (default 180).
func (p *PreflightSpec) EffectiveTimeoutSeconds(fallback int32) int32 {
	if p != nil && p.TimeoutSeconds > 0 {
		return p.TimeoutSeconds
	}
	if fallback > 0 {
		return fallback
	}
	return 180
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
}

// TrainTaskVolume defines a controlled volume mount attached to all roles or scoped to specific roles.
// +kubebuilder:validation:XValidation:rule="!['dshm', 'shm', 'training-runtime', 'training-ssh-key'].exists(r, r == self.name)",message="volumes[].name uses a reserved operator volume name"
// +kubebuilder:validation:XValidation:rule="(has(self.persistentVolumeClaim) ? 1 : 0) + (has(self.secret) ? 1 : 0) + (has(self.configMap) ? 1 : 0) + (has(self.emptyDir) ? 1 : 0) == 1",message="volumes[] must specify exactly one of persistentVolumeClaim, secret, configMap, or emptyDir"
// +kubebuilder:validation:XValidation:rule="!has(self.persistentVolumeClaim) || (has(self.persistentVolumeClaim.claimName) && self.persistentVolumeClaim.claimName.size() > 0)",message="volumes[].persistentVolumeClaim.claimName is required"
// +kubebuilder:validation:XValidation:rule="!has(self.secret) || (has(self.secret.secretName) && self.secret.secretName.size() > 0)",message="volumes[].secret.secretName is required"
// +kubebuilder:validation:XValidation:rule="!has(self.configMap) || (has(self.configMap.name) && self.configMap.name.size() > 0)",message="volumes[].configMap.name is required"
// +kubebuilder:validation:XValidation:rule="!has(self.emptyDir) || !has(self.emptyDir.medium) || size(self.emptyDir.medium) == 0 || self.emptyDir.medium == 'Memory'",message="volumes[].emptyDir.medium must be empty or Memory (HugePages is forbidden)"
// +kubebuilder:validation:XValidation:rule="!has(self.emptyDir) || !has(self.emptyDir.medium) || self.emptyDir.medium != 'Memory' || has(self.emptyDir.sizeLimit)",message="volumes[].emptyDir.sizeLimit is required when medium is Memory"
// +kubebuilder:validation:XValidation:rule="!has(self.emptyDir) || !has(self.emptyDir.sizeLimit) || (type(self.emptyDir.sizeLimit) == int ? self.emptyDir.sizeLimit > 0 : (size(self.emptyDir.sizeLimit) > 0 && !self.emptyDir.sizeLimit.startsWith('-') && !(self.emptyDir.sizeLimit in ['0', '+0', '0.0', '0.00', '00', '000', '0e0', '0E0', '0n', '0u', '0m', '0k', '0M', '0G', '0T', '0P', '0E', '0Ki', '0Mi', '0Gi', '0Ti', '0Pi', '0Ei', '0.0Ki', '0.0Mi', '0.0Gi', '0.0Ti'])))",message="volumes[].emptyDir.sizeLimit must be > 0"
// +kubebuilder:validation:XValidation:rule="!has(self.subPath) || size(self.subPath) == 0 || (!self.subPath.startsWith('/') && !self.subPath.endsWith('/') && !self.subPath.contains('//') && !self.subPath.split('/').exists(seg, seg == '.' || seg == '..'))",message="volumes[].subPath must be a clean relative path without leading/trailing '/', '//', '.' or '..'"
// +kubebuilder:validation:XValidation:rule="self.mountPath.startsWith('/') && self.mountPath != '/'",message="volumes[].mountPath must be a non-root absolute path"
// +kubebuilder:validation:XValidation:rule="!self.mountPath.endsWith('/') && !self.mountPath.contains('//') && !self.mountPath.split('/').exists(seg, seg == '.' || seg == '..')",message="volumes[].mountPath must be a clean normalized path without trailing '/', '//', '.' or '..'"
// +kubebuilder:validation:XValidation:rule="!(self.mountPath in ['/var', '/var/run']) && !['/dev/shm', '/var/run/training', '/proc', '/sys', '/dev'].exists(p, self.mountPath == p || self.mountPath.startsWith(p + '/'))",message="volumes[].mountPath must not shadow or mount inside reserved operator or kernel pseudo-filesystem paths"
type TrainTaskVolume struct {
	// Name identifies the volume and must follow DNS-1123 label rules.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// MountPath is where the volume is mounted inside containers.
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

	// Roles restricts this volume mount to the listed role names in spec.roles[]; empty mounts on all roles.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	Roles []string `json:"roles,omitempty"`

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

// CheckpointSpec coordinates CHECKPOINT_DIR injection and extended graceful shutdown windows.
// +kubebuilder:validation:XValidation:rule="(self.dir.startsWith('/') && self.dir != '/' && !self.dir.endsWith('/') && !self.dir.contains('//') && !self.dir.split('/').exists(seg, seg == '.' || seg == '..') && !(self.dir in ['/var', '/var/run']) && !['/dev/shm', '/var/run/training', '/proc', '/sys', '/dev'].exists(p, self.dir == p || self.dir.startsWith(p + '/'))) || self.dir.matches('^(s3|oss|gs|cos|az)://[^ \\t\\n\\r]+$')",message="checkpoint.dir must be a clean non-root local path outside reserved paths or an object storage URI (s3/oss/gs/cos/az://...)"
type CheckpointSpec struct {
	// Dir is the checkpoint directory path or object storage URI injected as CHECKPOINT_DIR.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Dir string `json:"dir"`
}

// FaultTolerance captures automatic restart budgets, fast-fail exit codes, and runtime/queue/startup timeouts.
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

	// StartupTimeoutSeconds bounds how long a role waits to become Ready before failing the round
	// (60-7200s, default 900s; automatically extended to accommodate readyCheck probe windows).
	// +optional
	// +kubebuilder:default=900
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=7200
	StartupTimeoutSeconds *int64 `json:"startupTimeoutSeconds,omitempty"`

	// FastFailExitCodes lists container exit codes (1-255, max 16) that immediately transition the task
	// to Failed (FastFailExitCode) without consuming restart budgets.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:XValidation:rule="self.all(c, c >= 1 && c <= 255)",message="fastFailExitCodes entries must be between 1 and 255"
	FastFailExitCodes []int32 `json:"fastFailExitCodes,omitempty"`
}

// TrainTaskSpec defines the desired state of TrainTask.
type TrainTaskSpec struct {
	// Description is a free-form note, at most 200 characters.
	// +optional
	// +kubebuilder:validation:MaxLength=200
	Description string `json:"description,omitempty"`

	// Image is the default training container image (required unless every role specifies its own).
	// +optional
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image,omitempty"`

	// Command sets the default Kubernetes-native exec argv inherited by roles without execution overrides.
	// Mutually exclusive with spec.script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Args sets the default Kubernetes-native exec args inherited by roles without execution overrides.
	// May be set alone to reuse the container image's ENTRYPOINT. Mutually exclusive with spec.script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	Args []string `json:"args,omitempty"`

	// Script sets the default non-login POSIX shell script inherited by roles without execution overrides.
	// Mutually exclusive with spec.command and spec.args.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	Script string `json:"script,omitempty"`

	// Roles defines the workload topology (1-8 roles, each rendered as an Indexed JobSet ReplicatedJob).
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	Roles []RoleSpec `json:"roles"`

	// LeaderRole explicitly selects the coordinator role (<=24 chars, must exist in spec.roles[]).
	// Defaults to spec.roles[0].name when unset.
	// +optional
	// +kubebuilder:validation:MaxLength=24
	LeaderRole string `json:"leaderRole,omitempty"`

	// SuccessPolicy controls round completion evaluation (All/Any across TargetRoles).
	// Defaults to All roles in spec.roles[] when unset.
	// +optional
	SuccessPolicy *SuccessPolicySpec `json:"successPolicy,omitempty"`

	// Resources defines default Kubernetes-native ResourceList keys inherited and merged per role
	// (rendered symmetrically as Requests == Limits for Guaranteed QoS).
	// +optional
	// +kubebuilder:validation:MaxProperties=12
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`

	// WorkingDir sets the default container working directory.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	WorkingDir string `json:"workingDir,omitempty"`

	// ImagePullSecrets references secrets in the same namespace for pulling private images.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// ImagePullPolicy sets the image pull policy for worker containers (Always, IfNotPresent, Never).
	// +optional
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`

	// PodLabels adds shared custom labels to all rendered worker pods
	// (e.g. external mutating webhook selectors). Reserved prefixes are forbidden.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	PodLabels map[string]string `json:"podLabels,omitempty"`

	// PodAnnotations adds shared custom annotations to all rendered worker pods.
	// Reserved prefixes (kueue.x-k8s.io/, training.scclabs.dev/, jobset.sigs.k8s.io/) are forbidden.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// NodeSelector is merged into every role's pod nodeSelector.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations are applied to every worker pod.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Env is injected into every worker pod as-is; never place plaintext credentials here.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=256
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// Volumes mounts PVCs, Secrets, ConfigMaps, or EmptyDir scratch volumes into all or selected roles.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=32
	Volumes []TrainTaskVolume `json:"volumes,omitempty"`

	// InitContainers defines restricted pre-start containers sharing the role's volumes.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=4
	InitContainers []InitContainerSpec `json:"initContainers,omitempty"`

	// Sidecars defines restricted native Kubernetes sidecar containers (e.g. TensorBoard, Ray head)
	// sharing role volumes and automatically stopping when the main container exits.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=4
	Sidecars []SidecarSpec `json:"sidecars,omitempty"`

	// Debug configures failure retention (hold-on-failure) for live container inspection.
	// +optional
	Debug *DebugSpec `json:"debug,omitempty"`

	// Topology configures default rack/block/switch-level co-location for roles.
	// +optional
	Topology *TopologySpec `json:"topology,omitempty"`

	// SpreadPolicy configures default host anti-affinity across replicas of each role (defaults to Preferred).
	// +optional
	SpreadPolicy SpreadPolicy `json:"spreadPolicy,omitempty"`

	// Checkpoint configures CHECKPOINT_DIR injection and extended graceful shutdown windows.
	// +optional
	Checkpoint *CheckpointSpec `json:"checkpoint,omitempty"`

	// PreStopCommand sets the default shell command executed by kubelet's preStop lifecycle hook before SIGTERM.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	PreStopCommand string `json:"preStopCommand,omitempty"`

	// SchedulerName selects an optional custom Kubernetes scheduler (e.g. volcano, yunikorn, kai-scheduler).
	// +optional
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	SchedulerName string `json:"schedulerName,omitempty"`

	// PriorityClassName sets the native Kubernetes Pod PriorityClassName (for standalone preemption without Kueue).
	// +optional
	// +kubebuilder:validation:MaxLength=253
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// SecurityContext sets safe pod-level UID/GID identity controls (runAsUser, runAsGroup, fsGroup, runAsNonRoot).
	// +optional
	SecurityContext *PodSecurityContextSpec `json:"securityContext,omitempty"`

	// ServiceAccountName overrides the worker pod ServiceAccount (requires operator opt-in).
	// +optional
	// +kubebuilder:validation:MaxLength=253
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// RuntimeClassName sets the Kubernetes RuntimeClass for worker pods.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	RuntimeClassName string `json:"runtimeClassName,omitempty"`

	// RDMA explicitly enables or disables RDMA devices and networking for roles (unless overridden per role).
	// When nil, RDMA is enabled only when a role explicitly declares RDMA extended resources in resources.
	// +optional
	RDMA *bool `json:"rdma,omitempty"`

	// MasterPort overrides the rendezvous port injected as MASTER_PORT (default 29500).
	// +optional
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	MasterPort *int32 `json:"masterPort,omitempty"`

	// Hostfile enables zero-ConfigMap deterministic hostfile & topology.json generation into /var/run/training/.
	// +optional
	Hostfile *HostfileSpec `json:"hostfile,omitempty"`

	// SSH enables inter-pod SSH connectivity across roles using built-in non-privileged pure-Go ssh/sshd
	// (with optional write-only auto-generated immutable Ed25519 Secret when secretName is omitted).
	// +optional
	SSH *SSHSpec `json:"ssh,omitempty"`

	// Preflight configures optional in-place hardware, storage, and collective pre-start checks.
	// +optional
	Preflight *PreflightSpec `json:"preflight,omitempty"`

	// TerminationGracePeriodSeconds sets the pod graceful shutdown window
	// (default 30s; 120s when checkpoint or preStopCommand is set) to flush checkpoints on preemption or stop.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`

	// TTLSecondsAfterFinished cleans up finished round resources (JobSet, Pods, Services)
	// this many seconds after CompletionTime while keeping the TrainTask status.
	// +optional
	// +kubebuilder:validation:Minimum=0
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`

	// FaultTolerance configures automatic restarts, fast-fail codes, and runtime/queue/startup timeouts.
	// +kubebuilder:default={}
	FaultTolerance FaultTolerance `json:"faultTolerance,omitempty"`

	// ExcludedNodes declares user-excluded node hostnames (mutable within a runID).
	// Newly added nodes hosting active pods trigger a NodeFailure reschedule and fault event.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern=`^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`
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
