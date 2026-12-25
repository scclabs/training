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

package inject

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
)

const (
	// RuntimeHostfilePath is the default materialized hostfile path inside worker pods.
	RuntimeHostfilePath = naming.PlatformRuntimePath + "/hostfile"
	// RuntimeHostfilePlain is the plain hostname list emitted when hostfile format is Both.
	RuntimeHostfilePlain = naming.PlatformRuntimePath + "/hostfile.plain"
	// RuntimeTopologyJSONPath is the structured topology metadata file written by training-bootstrap.
	RuntimeTopologyJSONPath = naming.PlatformRuntimePath + "/topology.json"
	// RuntimeSSHDir holds generated ssh/sshd configs and known_hosts.
	RuntimeSSHDir = naming.PlatformRuntimePath + "/ssh"
	// RuntimeSSHKnownHostsPath holds the pinned host key entry for inter-pod SSH.
	RuntimeSSHKnownHostsPath = RuntimeSSHDir + "/known_hosts"
	// RuntimeSSHConfigPath holds the client ssh_config file.
	RuntimeSSHConfigPath = RuntimeSSHDir + "/config"
	// RuntimeSSHDConfigPath holds the sshd_config file.
	RuntimeSSHDConfigPath = RuntimeSSHDir + "/sshd_config"
	// RuntimeSSHKeysDir is the read-only Secret mount directory for SSH keys.
	RuntimeSSHKeysDir = naming.PlatformRuntimePath + "/ssh-keys"

	// DefaultSSHPrivateKeyFile is the default private key filename inside SSH Secrets.
	DefaultSSHPrivateKeyFile = "id_rsa"
	// DefaultSSHAuthorizedKeysFile is the default authorized_keys filename inside SSH Secrets.
	DefaultSSHAuthorizedKeysFile = "authorized_keys"
	// DefaultSSHHostKeyFile is the default host key filename inside SSH Secrets.
	DefaultSSHHostKeyFile = "ssh_host_ed25519_key"

	sshPortName     = "ssh"
	sshPortFallback = "training-ssh"
)

var (
	runtimeEmptyDirLimit = resource.MustParse("32Mi")
	systemContainerCPU   = resource.MustParse("100m")
	systemContainerMem   = resource.MustParse("128Mi")
)

// BuiltinSSHDArgs holds CLI parameters for the pure-Go in-container or sidecar SSH server.
type BuiltinSSHDArgs struct {
	Port               int32
	AuthorizedKeysPath string
	HostKeyPath        string
	BinDir             string
}

func (a BuiltinSSHDArgs) effectivePort() int32 {
	if a.Port >= 1024 {
		return a.Port
	}
	return runtimehelper.DefaultSSHPort
}

func (a BuiltinSSHDArgs) effectiveBinDir() string {
	if a.BinDir != "" {
		return a.BinDir
	}
	return runtimehelper.RuntimeBinDir
}

// DefaultBuiltinSSHDArgs returns standard paths under RuntimeSSHKeysDir for auto-generated Secrets.
func DefaultBuiltinSSHDArgs(port int32) BuiltinSSHDArgs {
	if port < 1024 {
		port = runtimehelper.DefaultSSHPort
	}
	return BuiltinSSHDArgs{
		Port:               port,
		AuthorizedKeysPath: RuntimeSSHKeysDir + "/" + DefaultSSHAuthorizedKeysFile,
		HostKeyPath:        RuntimeSSHKeysDir + "/" + DefaultSSHHostKeyFile,
		BinDir:             runtimehelper.RuntimeBinDir,
	}
}

// WrapCommandWithBuiltinSSHD wraps command/args with training-runtime run-with-sshd.
func WrapCommandWithBuiltinSSHD(command, args []string, sshd BuiltinSSHDArgs) ([]string, []string) {
	prefix := make([]string, 0, 10+len(command))
	prefix = append(prefix,
		runtimehelper.RuntimeBinaryPath,
		"run-with-sshd",
		"--port", strconv.Itoa(int(sshd.effectivePort())),
		"--authorized-keys", sshd.AuthorizedKeysPath,
		"--bin-dir", sshd.effectiveBinDir(),
		"--host-key", sshd.HostKeyPath,
		"--",
	)
	prefix = append(prefix, command...)
	return prefix, args
}

// RuntimeEmptyDirVolume returns the 32Mi ephemeral volume backing /var/run/training.
func RuntimeEmptyDirVolume() corev1.Volume {
	lim := runtimeEmptyDirLimit.DeepCopy()
	return corev1.Volume{
		Name: naming.RuntimeVolumeName,
		EmptyDir: &corev1.EmptyDirVolumeSource{
			SizeLimit: &lim,
		},
	}
}

// RuntimeVolumeMount returns the VolumeMount for /var/run/training.
func RuntimeVolumeMount() corev1.VolumeMount {
	return corev1.VolumeMount{
		Name:      naming.RuntimeVolumeName,
		MountPath: naming.PlatformRuntimePath,
	}
}

// SSHSecretVolume returns the read-only Secret volume mounting SSH keys.
func SSHSecretVolume(secretName string, mode int32) corev1.Volume {
	return corev1.Volume{
		Name: naming.SSHKeyVolumeName,
		Secret: &corev1.SecretVolumeSource{
			SecretName:  secretName,
			DefaultMode: &mode,
		},
	}
}

// SSHKeyVolumeMount returns the read-only VolumeMount for RuntimeSSHKeysDir.
func SSHKeyVolumeMount() corev1.VolumeMount {
	return corev1.VolumeMount{
		Name:      naming.SSHKeyVolumeName,
		MountPath: RuntimeSSHKeysDir,
		ReadOnly:  true,
	}
}

// HardenedSystemSecurityContext builds the non-privileged, non-root SecurityContext used for
// distroless training-bootstrap and built-in training-sshd system containers (UID 65532).
// Explicitly pinning RunAsUser/RunAsGroup to 65532 prevents inheriting pod-level runAsUser=0,
// which would otherwise fail with CreateContainerConfigError under runAsNonRoot=true.
func HardenedSystemSecurityContext(relaxed bool) *corev1.SecurityContext {
	sc := &corev1.SecurityContext{
		Privileged:   new(false),
		RunAsNonRoot: new(true),
		RunAsUser:    new(int64(65532)),
		RunAsGroup:   new(int64(65532)),
	}
	if !relaxed {
		sc.AllowPrivilegeEscalation = new(false)
		sc.Capabilities = &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}
		sc.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
	}
	return sc
}

// BuiltinBootstrapInitContainer builds the pure-Go training-bootstrap initContainer
// that materializes hostfile, topology.json, SSH configs, preflight.json, and /var/run/training/bin.
func BuiltinBootstrapInitContainer(
	runtimeImage string,
	pullPolicy corev1.PullPolicy,
	cfg runtimehelper.BootstrapConfig,
	mounts []corev1.VolumeMount,
	secCtx *corev1.SecurityContext,
) corev1.Container {
	cfgJSON, _ := json.Marshal(cfg)
	res := corev1.ResourceList{
		corev1.ResourceCPU:    systemContainerCPU.DeepCopy(),
		corev1.ResourceMemory: systemContainerMem.DeepCopy(),
	}
	return corev1.Container{
		Name:            naming.ReservedContainerBootstrap,
		Image:           strings.TrimSpace(runtimeImage),
		ImagePullPolicy: pullPolicy,
		Command:         []string{runtimehelper.ContainerBinaryPath, "bootstrap"},
		Env: []corev1.EnvVar{{
			Name:  runtimehelper.BootstrapConfigEnv,
			Value: string(cfgJSON),
		}},
		VolumeMounts: mounts,
		Resources: corev1.ResourceRequirements{
			Requests: res,
			Limits:   res.DeepCopy(),
		},
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          secCtx,
	}
}

// SSHDStartupProbe returns a TCP startupProbe targeting the SSH server port.
func SSHDStartupProbe(port int32) *corev1.Probe {
	if port < 1024 {
		port = runtimehelper.DefaultSSHPort
	}
	return &corev1.Probe{
		TCPSocket: &corev1.TCPSocketAction{
			Port: intstr.FromInt32(port),
		},
		PeriodSeconds:    2,
		TimeoutSeconds:   2,
		FailureThreshold: 30,
	}
}

// AppendSSHDPort appends the TCP SSH port to ports unless that port number is already present.
func AppendSSHDPort(ports []corev1.ContainerPort, port int32) []corev1.ContainerPort {
	return AppendSSHDPortForPod(nil, ports, port)
}

// AppendSSHDPortForPod appends the TCP SSH port to ports using a name unique across all
// containers and initContainers in podSpec (and ports itself).
func AppendSSHDPortForPod(podSpec *corev1.PodSpec, ports []corev1.ContainerPort, port int32) []corev1.ContainerPort {
	if port < 1024 {
		port = runtimehelper.DefaultSSHPort
	}
	used := make(map[string]struct{}, len(ports)+4)
	for _, p := range ports {
		if p.ContainerPort == port {
			return ports
		}
		if p.Name != "" {
			used[p.Name] = struct{}{}
		}
	}
	collectPodPortNames(podSpec, used)
	return append(ports, corev1.ContainerPort{
		Name:          pickUniqueSSHPortName(used),
		ContainerPort: port,
		Protocol:      corev1.ProtocolTCP,
	})
}

// PickSSHPortName returns "ssh" unless any container in podSpec already declares a port named "ssh",
// in which case it selects an unused fallback name ("training-ssh", "training-ssh-2", ...) so Pod
// validation never rejects duplicate port names.
func PickSSHPortName(podSpec *corev1.PodSpec) string {
	used := make(map[string]struct{}, 4)
	collectPodPortNames(podSpec, used)
	return pickUniqueSSHPortName(used)
}

func collectPodPortNames(podSpec *corev1.PodSpec, used map[string]struct{}) {
	if podSpec == nil {
		return
	}
	for i := range podSpec.Containers {
		for _, p := range podSpec.Containers[i].Ports {
			if p.Name != "" {
				used[p.Name] = struct{}{}
			}
		}
	}
	for i := range podSpec.InitContainers {
		for _, p := range podSpec.InitContainers[i].Ports {
			if p.Name != "" {
				used[p.Name] = struct{}{}
			}
		}
	}
}

func pickUniqueSSHPortName(used map[string]struct{}) string {
	if _, taken := used[sshPortName]; !taken {
		return sshPortName
	}
	if _, taken := used[sshPortFallback]; !taken {
		return sshPortFallback
	}
	for n := 2; ; n++ {
		cand := fmt.Sprintf("tr-ssh-%d", n)
		if _, taken := used[cand]; !taken {
			return cand
		}
	}
}

// BuiltinSSHDSidecar builds a zero-privilege native Kubernetes sidecar (restartPolicy=Always
// initContainer) running the bootstrapped pure-Go SSH server inside workerImage when the main
// container uses an implicit ENTRYPOINT, so incoming SSH sessions have full access to the worker
// image's shell and user/MPI binaries without requiring OpenSSH in the image.
func BuiltinSSHDSidecar(
	workerImage string,
	pullPolicy corev1.PullPolicy,
	workingDir string,
	sshd BuiltinSSHDArgs,
	mounts []corev1.VolumeMount,
	env []corev1.EnvVar,
	envFrom []corev1.EnvFromSource,
	secCtx *corev1.SecurityContext,
) corev1.Container {
	port := sshd.effectivePort()
	always := corev1.ContainerRestartPolicyAlways
	res := corev1.ResourceList{
		corev1.ResourceCPU:    systemContainerCPU.DeepCopy(),
		corev1.ResourceMemory: systemContainerMem.DeepCopy(),
	}
	sidecarEnv := make([]corev1.EnvVar, len(env), len(env)+1)
	copy(sidecarEnv, env)
	if !slices.ContainsFunc(sidecarEnv, func(e corev1.EnvVar) bool { return e.Name == "NVIDIA_VISIBLE_DEVICES" }) {
		sidecarEnv = append(sidecarEnv, corev1.EnvVar{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"})
	}
	sidecarMounts := slices.Clone(mounts)
	if !slices.ContainsFunc(sidecarMounts, func(m corev1.VolumeMount) bool { return m.Name == naming.RuntimeVolumeName }) {
		sidecarMounts = append(sidecarMounts, RuntimeVolumeMount())
	}
	c := corev1.Container{
		Name:            naming.ReservedContainerSSHD,
		Image:           strings.TrimSpace(workerImage),
		ImagePullPolicy: pullPolicy,
		Command: []string{
			runtimehelper.RuntimeBinaryPath,
			"sshd",
			"--port", strconv.Itoa(int(port)),
			"--authorized-keys", sshd.AuthorizedKeysPath,
			"--bin-dir", sshd.effectiveBinDir(),
			"--host-key", sshd.HostKeyPath,
		},
		RestartPolicy: &always,
		Env:           sidecarEnv,
		EnvFrom:       envFrom,
		Ports: []corev1.ContainerPort{{
			Name:          sshPortName,
			ContainerPort: port,
			Protocol:      corev1.ProtocolTCP,
		}},
		VolumeMounts: sidecarMounts,
		Resources: corev1.ResourceRequirements{
			Requests: res,
			Limits:   res.DeepCopy(),
		},
		StartupProbe:             SSHDStartupProbe(port),
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          secCtx,
	}
	if workingDir != "" {
		c.WorkingDir = workingDir
	}
	return c
}

// DiscoveryEnvVars builds standard environment variables for preflight, hostfile, and SSH launchers.
func DiscoveryEnvVars(
	hasPreflight, hasHostfile bool,
	hostfileFormat string,
	isSSHClient, builtinSSH, relaxedSecurity bool,
) []corev1.EnvVar {
	var env []corev1.EnvVar
	if hasPreflight {
		env = append(env, corev1.EnvVar{
			Name:  runtimehelper.PreflightResultEnv,
			Value: runtimehelper.PreflightResultPath,
		})
	}
	if hasHostfile {
		env = append(env,
			corev1.EnvVar{Name: "TRAINING_HOSTFILE", Value: RuntimeHostfilePath},
			corev1.EnvVar{Name: "TRAINING_TOPOLOGY_FILE", Value: RuntimeTopologyJSONPath},
			corev1.EnvVar{Name: "OMPI_MCA_orte_default_hostfile", Value: RuntimeHostfilePath},
			corev1.EnvVar{Name: "PRTE_MCA_prte_default_hostfile", Value: RuntimeHostfilePath},
		)
		switch hostfileFormat {
		case "Plain":
			env = append(env,
				corev1.EnvVar{Name: "HYDRA_HOST_FILE", Value: RuntimeHostfilePath},
				corev1.EnvVar{Name: "I_MPI_HYDRA_HOST_FILE", Value: RuntimeHostfilePath},
			)
		case "Both":
			env = append(env,
				corev1.EnvVar{Name: "HYDRA_HOST_FILE", Value: RuntimeHostfilePlain},
				corev1.EnvVar{Name: "I_MPI_HYDRA_HOST_FILE", Value: RuntimeHostfilePlain},
			)
		}
	}
	if (hasHostfile || isSSHClient) && !relaxedSecurity {
		env = append(env,
			corev1.EnvVar{Name: "OMPI_MCA_hwloc_base_binding_policy", Value: "none"},
			corev1.EnvVar{Name: "PRTE_MCA_hwloc_default_binding_policy", Value: "none"},
		)
	}
	if isSSHClient {
		env = append(env,
			corev1.EnvVar{Name: "TRAINING_SSH_CONFIG", Value: RuntimeSSHConfigPath},
			corev1.EnvVar{Name: "OMPI_MCA_plm_rsh_args", Value: "-F " + RuntimeSSHConfigPath},
			corev1.EnvVar{Name: "OMPI_MCA_orte_keep_fqdn_hostnames", Value: "1"},
			corev1.EnvVar{Name: "PRTE_MCA_plm_ssh_args", Value: "-F " + RuntimeSSHConfigPath},
			corev1.EnvVar{Name: "PRTE_MCA_prte_keep_fqdn_hostnames", Value: "1"},
			corev1.EnvVar{Name: "PDSH_SSH_ARGS_APPEND", Value: "-F " + RuntimeSSHConfigPath},
		)
		if builtinSSH {
			env = append(env,
				corev1.EnvVar{Name: "OMPI_MCA_plm_rsh_agent", Value: runtimehelper.SSHClientBinaryPath},
				corev1.EnvVar{Name: "PRTE_MCA_plm_ssh_agent", Value: runtimehelper.SSHClientBinaryPath},
				corev1.EnvVar{Name: "HYDRA_LAUNCHER", Value: sshPortName},
				corev1.EnvVar{Name: "HYDRA_LAUNCHER_EXEC", Value: runtimehelper.SSHClientBinaryPath},
				corev1.EnvVar{Name: "I_MPI_HYDRA_BOOTSTRAP", Value: sshPortName},
				corev1.EnvVar{Name: "I_MPI_HYDRA_BOOTSTRAP_EXEC", Value: runtimehelper.SSHClientBinaryPath},
				corev1.EnvVar{Name: "PDSH_RCMD_TYPE", Value: sshPortName},
			)
		}
	}
	return env
}

// MergeMissingEnv appends vars from extras whose Name does not already exist in base.
func MergeMissingEnv(base, extras []corev1.EnvVar) []corev1.EnvVar {
	if len(extras) == 0 {
		return base
	}
	existing := make(map[string]struct{}, len(base))
	for _, e := range base {
		existing[e.Name] = struct{}{}
	}
	out := base
	for _, e := range extras {
		if _, exists := existing[e.Name]; exists {
			continue
		}
		existing[e.Name] = struct{}{}
		out = append(out, e)
	}
	return out
}

// EnsureAutoSSHSecret blindly creates an immutable Ed25519 SSH keypair Secret owned by owner.
// It uses strictly write-only secrets create RBAC and tolerates AlreadyExists idempotently.
func EnsureAutoSSHSecret(
	ctx context.Context,
	c client.Client,
	namespace, secretName string,
	labels map[string]string,
	owner metav1.OwnerReference,
) (created bool, err error) {
	privPEM, authorizedKey, err := runtimehelper.GenerateEd25519KeyPair()
	if err != nil {
		return false, fmt.Errorf("generate ssh keypair: %w", err)
	}
	hostPrivPEM, _, err := runtimehelper.GenerateEd25519KeyPair()
	if err != nil {
		return false, fmt.Errorf("generate ssh host key: %w", err)
	}

	secret := &corev1.Secret{
		Name:            secretName,
		Namespace:       namespace,
		Labels:          labels,
		OwnerReferences: []metav1.OwnerReference{owner},
		Immutable:       new(true),
		Type:            corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			DefaultSSHPrivateKeyFile:     privPEM,
			"id_ed25519":                 privPEM,
			DefaultSSHAuthorizedKeysFile: authorizedKey,
			DefaultSSHHostKeyFile:        hostPrivPEM,
		},
	}

	if err := c.Create(ctx, secret); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return false, nil
		}
		return false, fmt.Errorf("create auto SSH secret %s: %w", secretName, err)
	}
	return true, nil
}
