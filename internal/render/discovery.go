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

package render

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
)

const (
	runtimeHostfilePath          = naming.PlatformRuntimePath + "/hostfile"
	runtimeHostfilePlain         = naming.PlatformRuntimePath + "/hostfile.plain"
	runtimeTopologyJSONPath      = naming.PlatformRuntimePath + "/topology.json"
	runtimeSSHDir                = naming.PlatformRuntimePath + "/ssh"
	runtimeSSHKnownHostsPath     = runtimeSSHDir + "/known_hosts"
	runtimeSSHConfigPath         = runtimeSSHDir + "/config"
	runtimeSSHDConfigPath        = runtimeSSHDir + "/sshd_config"
	runtimeSSHDRuntimeConfigPath = runtimeSSHDir + "/sshd_runtime_config"
	runtimeSSHKeysDir            = naming.PlatformRuntimePath + "/ssh-keys"
)

var (
	runtimeEmptyDirLimit = resource.MustParse("32Mi")
	systemContainerCPU   = resource.MustParse("100m")
	systemContainerMem   = resource.MustParse("128Mi")
)

// EffectiveSSHSecretName returns spec.ssh.secretName if set, or the deterministic
// auto-generated per-task Secret name when secretName is omitted.
func EffectiveSSHSecretName(task *trainingv1alpha1.TrainTask) string {
	if task == nil || task.Spec.SSH == nil {
		return ""
	}
	if task.Spec.SSH.SecretName != "" {
		return task.Spec.SSH.SecretName
	}
	return naming.AutoSSHSecretName(task.Name, string(task.UID))
}

func effectiveSSHPort(ssh *trainingv1alpha1.SSHSpec) int32 {
	if ssh != nil && ssh.Port >= 1024 {
		return ssh.Port
	}
	return runtimehelper.DefaultSSHPort
}

func effectiveSSHPrivateKeyFile(ssh *trainingv1alpha1.SSHSpec) string {
	if ssh != nil && ssh.PrivateKeyFile != "" {
		return ssh.PrivateKeyFile
	}
	return "id_rsa"
}

func effectiveSSHAuthorizedKeysFile(ssh *trainingv1alpha1.SSHSpec) string {
	if ssh != nil && ssh.AuthorizedKeysFile != "" {
		return ssh.AuthorizedKeysFile
	}
	return "authorized_keys"
}

func effectiveSSHHostKeyFile(ssh *trainingv1alpha1.SSHSpec) string {
	if ssh != nil && ssh.HostKeyFile != "" {
		return ssh.HostKeyFile
	}
	return "ssh_host_ed25519_key"
}

func usesBuiltinRuntime(opts Options) bool {
	img := strings.TrimSpace(opts.RuntimeImage)
	return img != "" && !strings.EqualFold(img, "none") && !strings.EqualFold(img, "disabled")
}

func usesBuiltinSSH(spec *trainingv1alpha1.TrainTaskSpec, opts Options) bool {
	return spec.SSH != nil && usesBuiltinRuntime(opts) && spec.SSH.Image == "" && opts.SSHDImage == ""
}

func usesBuiltinBootstrap(spec *trainingv1alpha1.TrainTaskSpec, opts Options) bool {
	return usesBuiltinSSH(spec, opts) || (usesBuiltinRuntime(opts) && opts.BootstrapImage == "")
}

func isSSHServerRole(spec *trainingv1alpha1.TrainTaskSpec, roleName string) bool {
	return spec.SSH != nil && slices.Contains(spec.SSH.ServerRoles, roleName)
}

// usesBuiltinInContainerSSHD reports whether an SSH server role should wrap its
// main container entrypoint with the injected pure-Go training-runtime sshd.
// Running sshd in-process inside the main container gives SSH-spawned workloads
// full access to GPUs, RDMA, /dev/shm, and cgroup resources without needing
// OpenSSH or Linux privsep capabilities in user images.
func usesBuiltinInContainerSSHD(spec *trainingv1alpha1.TrainTaskSpec, rr resolvedRole, opts Options) bool {
	return isSSHServerRole(spec, rr.name) && usesBuiltinSSH(spec, opts) &&
		(rr.script != "" || len(rr.command) > 0)
}

// usesLegacyInContainerSSHD reports whether a script-based SSH server role
// should launch image-provided /usr/sbin/sshd inside the main container when
// built-in runtime injection is disabled. Only non-root pods qualify so the
// hardened main container never gains OpenSSH privsep capabilities; root pods
// run sshd in a dedicated native sidecar instead.
func usesLegacyInContainerSSHD(spec *trainingv1alpha1.TrainTaskSpec, rr resolvedRole, opts Options) bool {
	return !usesBuiltinSSH(spec, opts) && isSSHServerRole(spec, rr.name) && rr.script != "" &&
		spec.SSH.Image == "" && opts.SSHDImage == "" && podRunsNonRoot(spec.SecurityContext)
}

func usesInContainerSSHD(spec *trainingv1alpha1.TrainTaskSpec, rr resolvedRole, opts Options) bool {
	return usesBuiltinInContainerSSHD(spec, rr, opts) || usesLegacyInContainerSSHD(spec, rr, opts)
}

func isSSHClientRole(spec *trainingv1alpha1.TrainTaskSpec, roleName string) bool {
	if spec.SSH == nil {
		return false
	}
	if len(spec.SSH.ClientRoles) == 0 {
		return true
	}
	return slices.Contains(spec.SSH.ClientRoles, roleName)
}

func needsRuntimeDiscovery(spec *trainingv1alpha1.TrainTaskSpec, roleName string, hasPreflight bool) bool {
	return hasPreflight || spec.Hostfile != nil || isSSHServerRole(spec, roleName) || isSSHClientRole(spec, roleName)
}

func appendDiscoveryVolumes(
	task *trainingv1alpha1.TrainTask,
	roleName string,
	hasPreflight bool,
	volumes []corev1.Volume,
	mounts []corev1.VolumeMount,
	opts Options,
) ([]corev1.Volume, []corev1.VolumeMount, []corev1.VolumeMount) {
	spec := &task.Spec
	if !needsRuntimeDiscovery(spec, roleName, hasPreflight) {
		return volumes, mounts, nil
	}
	lim := runtimeEmptyDirLimit
	volumes = append(volumes, corev1.Volume{
		Name: naming.RuntimeVolumeName,
		EmptyDir: &corev1.EmptyDirVolumeSource{
			SizeLimit: &lim,
		},
	})
	runtimeMount := corev1.VolumeMount{
		Name:      naming.RuntimeVolumeName,
		MountPath: naming.PlatformRuntimePath,
	}
	mounts = append(mounts, runtimeMount)
	bootstrapMounts := make([]corev1.VolumeMount, 1, 2)
	bootstrapMounts[0] = runtimeMount

	if isSSHServerRole(spec, roleName) || isSSHClientRole(spec, roleName) {
		// Built-in pure-Go SSH tolerates 0444 read-only Secret mounts so non-root
		// containers can read root:root kubelet Secret files without fsGroup;
		// legacy OpenSSH clients require strict 0400 permissions on private keys.
		mode := int32(0o400)
		if usesBuiltinSSH(spec, opts) {
			mode = 0o444
		}
		volumes = append(volumes, corev1.Volume{
			Name: naming.SSHKeyVolumeName,
			Secret: &corev1.SecretVolumeSource{
				SecretName:  EffectiveSSHSecretName(task),
				DefaultMode: &mode,
			},
		})
		sshMount := corev1.VolumeMount{
			Name:      naming.SSHKeyVolumeName,
			MountPath: runtimeSSHKeysDir,
			ReadOnly:  true,
		}
		mounts = append(mounts, sshMount)
		bootstrapMounts = append(bootstrapMounts, sshMount)
	}
	return volumes, mounts, bootstrapMounts
}

func discoveryEnv(spec *trainingv1alpha1.TrainTaskSpec, roleName string, hasPreflight bool, opts Options) []corev1.EnvVar {
	var env []corev1.EnvVar
	if hasPreflight {
		env = append(env, corev1.EnvVar{
			Name:  runtimehelper.PreflightResultEnv,
			Value: runtimehelper.PreflightResultPath,
		})
	}
	if spec.Hostfile != nil {
		env = append(env,
			corev1.EnvVar{Name: "TRAINING_HOSTFILE", Value: runtimeHostfilePath},
			corev1.EnvVar{Name: "TRAINING_TOPOLOGY_FILE", Value: runtimeTopologyJSONPath},
			corev1.EnvVar{Name: "OMPI_MCA_orte_default_hostfile", Value: runtimeHostfilePath},
			corev1.EnvVar{Name: "PRTE_MCA_prte_default_hostfile", Value: runtimeHostfilePath},
		)
		switch spec.Hostfile.Format {
		case trainingv1alpha1.HostfileFormatPlain:
			env = append(env,
				corev1.EnvVar{Name: "HYDRA_HOST_FILE", Value: runtimeHostfilePath},
				corev1.EnvVar{Name: "I_MPI_HYDRA_HOST_FILE", Value: runtimeHostfilePath},
			)
		case trainingv1alpha1.HostfileFormatBoth:
			env = append(env,
				corev1.EnvVar{Name: "HYDRA_HOST_FILE", Value: runtimeHostfilePlain},
				corev1.EnvVar{Name: "I_MPI_HYDRA_HOST_FILE", Value: runtimeHostfilePlain},
			)
		}
	}
	isClient := isSSHClientRole(spec, roleName)
	if (spec.Hostfile != nil || isClient) && !opts.RelaxedWorkerSecurity {
		env = append(env,
			corev1.EnvVar{Name: "OMPI_MCA_hwloc_base_binding_policy", Value: "none"},
			corev1.EnvVar{Name: "PRTE_MCA_hwloc_default_binding_policy", Value: "none"},
		)
	}
	if isClient {
		env = append(env,
			corev1.EnvVar{Name: "TRAINING_SSH_CONFIG", Value: runtimeSSHConfigPath},
			corev1.EnvVar{Name: "OMPI_MCA_plm_rsh_args", Value: "-F " + runtimeSSHConfigPath},
			corev1.EnvVar{Name: "OMPI_MCA_orte_keep_fqdn_hostnames", Value: "1"},
			corev1.EnvVar{Name: "PDSH_SSH_ARGS_APPEND", Value: "-F " + runtimeSSHConfigPath},
		)
		if usesBuiltinSSH(spec, opts) {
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

func resolveRoleSlots(rr resolvedRole, opts Options) int32 {
	if rr.slots != nil && *rr.slots > 0 {
		return *rr.slots
	}
	if gpus := ExtractRoleGPUs(rr.resources, opts); gpus > 0 {
		return gpus
	}
	if cpu, ok := rr.resources[corev1.ResourceCPU]; ok && cpu.Value() > 0 {
		return int32(cpu.Value())
	}
	return 1
}

func renderBootstrapInitContainer(
	task *trainingv1alpha1.TrainTask,
	roundName string,
	rr resolvedRole,
	allRoles []resolvedRole,
	pf *runtimehelper.PreflightBootstrap,
	mounts []corev1.VolumeMount,
	opts Options,
) *corev1.Container {
	spec := &task.Spec
	if !needsRuntimeDiscovery(spec, rr.name, pf != nil) {
		return nil
	}

	res := corev1.ResourceList{
		corev1.ResourceCPU:    systemContainerCPU.DeepCopy(),
		corev1.ResourceMemory: systemContainerMem.DeepCopy(),
	}

	if pf != nil || usesBuiltinBootstrap(spec, opts) {
		return renderBuiltinBootstrapInitContainer(task, roundName, rr, allRoles, pf, mounts, res, opts)
	}

	var b strings.Builder
	b.WriteString("set -eu\n")
	b.WriteString("mkdir -p " + naming.PlatformRuntimePath + "\n")

	if spec.Hostfile != nil {
		writeHostfileBootstrap(&b, spec.Hostfile, roundName, allRoles, opts)
	}
	if isSSHClientRole(spec, rr.name) {
		writeSSHClientBootstrap(&b, spec.SSH)
	}
	if isSSHServerRole(spec, rr.name) {
		writeSSHServerBootstrap(&b, spec.SSH)
	}

	img := opts.BootstrapImage
	if img == "" {
		img = rr.image
	}
	return &corev1.Container{
		Name:            naming.ReservedContainerBootstrap,
		Image:           img,
		ImagePullPolicy: spec.ImagePullPolicy,
		Command:         []string{posixShell, "-c", b.String()},
		VolumeMounts:    mounts,
		Resources: corev1.ResourceRequirements{
			Requests: res,
			Limits:   res.DeepCopy(),
		},
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          workerSecurityContext(opts, false),
	}
}

func renderBuiltinBootstrapInitContainer(
	task *trainingv1alpha1.TrainTask,
	roundName string,
	rr resolvedRole,
	allRoles []resolvedRole,
	pf *runtimehelper.PreflightBootstrap,
	mounts []corev1.VolumeMount,
	res corev1.ResourceList,
	opts Options,
) *corev1.Container {
	spec := &task.Spec
	cfg := runtimehelper.BootstrapConfig{
		RuntimeDir:    naming.PlatformRuntimePath,
		BinDir:        runtimehelper.RuntimeBinDir,
		InstallBinary: usesBuiltinSSH(spec, opts) || pf != nil,
		Preflight:     pf,
	}
	if spec.Hostfile != nil {
		format := string(spec.Hostfile.Format)
		if format == "" {
			format = string(trainingv1alpha1.HostfileFormatOpenMPI)
		}
		roles := make([]runtimehelper.HostfileRole, 0, len(allRoles))
		for _, r := range allRoles {
			if len(spec.Hostfile.Roles) == 0 || slices.Contains(spec.Hostfile.Roles, r.name) {
				roles = append(roles, runtimehelper.HostfileRole{
					Name:     r.name,
					Replicas: r.replicas,
					Slots:    resolveRoleSlots(r, opts),
				})
			}
		}
		cfg.Hostfile = &runtimehelper.HostfileBootstrap{
			JobSet: roundName,
			Format: format,
			Roles:  roles,
		}
	}
	if isSSHClientRole(spec, rr.name) {
		cfg.SSHClient = &runtimehelper.SSHClientBootstrap{
			Port:           effectiveSSHPort(spec.SSH),
			PrivateKeyPath: runtimeSSHKeysDir + "/" + effectiveSSHPrivateKeyFile(spec.SSH),
			ConfigPath:     runtimeSSHConfigPath,
			HostKeyPath:    runtimeSSHKeysDir + "/" + effectiveSSHHostKeyFile(spec.SSH),
			KnownHostsPath: runtimeSSHKnownHostsPath,
		}
	}
	if isSSHServerRole(spec, rr.name) {
		cfg.SSHServer = &runtimehelper.SSHServerBootstrap{
			Port:               effectiveSSHPort(spec.SSH),
			AuthorizedKeysPath: runtimeSSHKeysDir + "/" + effectiveSSHAuthorizedKeysFile(spec.SSH),
			HostKeyPath:        runtimeSSHKeysDir + "/" + effectiveSSHHostKeyFile(spec.SSH),
			ConfigPath:         runtimeSSHDConfigPath,
		}
	}
	cfgJSON, _ := json.Marshal(cfg)

	return &corev1.Container{
		Name:            naming.ReservedContainerBootstrap,
		Image:           strings.TrimSpace(opts.RuntimeImage),
		ImagePullPolicy: spec.ImagePullPolicy,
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
		SecurityContext:          workerSecurityContext(opts, false),
	}
}

func writeHostfileBootstrap(
	b *strings.Builder,
	hf *trainingv1alpha1.HostfileSpec,
	roundName string,
	allRoles []resolvedRole,
	opts Options,
) {
	format := hf.Format
	if format == "" {
		format = trainingv1alpha1.HostfileFormatOpenMPI
	}
	included := make([]resolvedRole, 0, len(allRoles))
	for _, r := range allRoles {
		if len(hf.Roles) == 0 || slices.Contains(hf.Roles, r.name) {
			included = append(included, r)
		}
	}

	b.WriteString(": > " + runtimeHostfilePath + "\n")
	if format == trainingv1alpha1.HostfileFormatBoth {
		b.WriteString(": > " + runtimeHostfilePlain + "\n")
	}
	b.WriteString("printf '{\"jobSet\":\"%s\",\"roles\":[' '" + roundName + "' > " + runtimeTopologyJSONPath + "\n")
	for idx, role := range included {
		slots := resolveRoleSlots(role, opts)
		roleFile := runtimeHostfilePath + "." + role.name
		b.WriteString(": > " + roleFile + "\n")
		if idx > 0 {
			b.WriteString("printf ',' >> " + runtimeTopologyJSONPath + "\n")
		}
		fmt.Fprintf(b, "printf '{\"name\":\"%s\",\"replicas\":%d,\"slots\":%d,\"hosts\":[' >> %s\n",
			role.name, role.replicas, slots, runtimeTopologyJSONPath)
		fmt.Fprintf(b, "i=0; while [ \"$i\" -lt %d ]; do\n", role.replicas)
		fmt.Fprintf(b, "  h=\"%s-%s-0-${i}.%s\"\n", roundName, role.name, roundName)
		switch format {
		case trainingv1alpha1.HostfileFormatPlain:
			fmt.Fprintf(b, "  printf '%%s\\n' \"$h\" >> %s\n", roleFile)
			fmt.Fprintf(b, "  printf '%%s\\n' \"$h\" >> %s\n", runtimeHostfilePath)
		case trainingv1alpha1.HostfileFormatBoth:
			fmt.Fprintf(b, "  printf '%%s slots=%d\\n' \"$h\" >> %s\n", slots, roleFile)
			fmt.Fprintf(b, "  printf '%%s slots=%d\\n' \"$h\" >> %s\n", slots, runtimeHostfilePath)
			fmt.Fprintf(b, "  printf '%%s\\n' \"$h\" >> %s\n", runtimeHostfilePlain)
		default:
			fmt.Fprintf(b, "  printf '%%s slots=%d\\n' \"$h\" >> %s\n", slots, roleFile)
			fmt.Fprintf(b, "  printf '%%s slots=%d\\n' \"$h\" >> %s\n", slots, runtimeHostfilePath)
		}
		fmt.Fprintf(b, "  if [ \"$i\" -gt 0 ]; then printf ',' >> %s; fi\n", runtimeTopologyJSONPath)
		fmt.Fprintf(b, "  printf '\"%%s\"' \"$h\" >> %s\n", runtimeTopologyJSONPath)
		b.WriteString("  i=$((i + 1))\n")
		b.WriteString("done\n")
		b.WriteString("printf ']}' >> " + runtimeTopologyJSONPath + "\n")
	}
	b.WriteString("printf ']}\\n' >> " + runtimeTopologyJSONPath + "\n")
}

func writeSSHClientBootstrap(b *strings.Builder, ssh *trainingv1alpha1.SSHSpec) {
	port := effectiveSSHPort(ssh)
	privKey := effectiveSSHPrivateKeyFile(ssh)
	hostKey := effectiveSSHHostKeyFile(ssh)
	b.WriteString("mkdir -p " + runtimeSSHDir + "\n")
	fmt.Fprintf(b, "if [ -f %s/%s ] && ssh-keygen -y -f %s/%s >/dev/null 2>&1; then\n",
		runtimeSSHKeysDir, hostKey, runtimeSSHKeysDir, hostKey)
	fmt.Fprintf(b, "  printf '[*]:%d %%s\\n' \"$(ssh-keygen -y -f %s/%s)\" > %s\n",
		port, runtimeSSHKeysDir, hostKey, runtimeSSHKnownHostsPath)
	b.WriteString("  chmod 0644 " + runtimeSSHKnownHostsPath + "\n")
	b.WriteString("  STRICT=yes\n")
	b.WriteString("  UKH=" + runtimeSSHKnownHostsPath + "\n")
	b.WriteString("else\n")
	b.WriteString("  STRICT=no\n")
	b.WriteString("  UKH=/dev/null\n")
	b.WriteString("fi\n")
	fmt.Fprintf(b, "cat > %s <<EOF\n", runtimeSSHConfigPath)
	b.WriteString("Host *\n")
	fmt.Fprintf(b, "  Port %d\n", port)
	fmt.Fprintf(b, "  IdentityFile %s/%s\n", runtimeSSHKeysDir, privKey)
	b.WriteString("  StrictHostKeyChecking $STRICT\n")
	b.WriteString("  UserKnownHostsFile $UKH\n")
	b.WriteString("  LogLevel ERROR\n")
	b.WriteString("EOF\n")
	b.WriteString("chmod 0600 " + runtimeSSHConfigPath + "\n")
}

func writeSSHServerBootstrap(b *strings.Builder, ssh *trainingv1alpha1.SSHSpec) {
	port := effectiveSSHPort(ssh)
	authKeys := effectiveSSHAuthorizedKeysFile(ssh)
	hostKey := effectiveSSHHostKeyFile(ssh)
	b.WriteString("mkdir -p " + runtimeSSHDir + "\n")
	fmt.Fprintf(b, "if [ -f %s/%s ]; then\n", runtimeSSHKeysDir, hostKey)
	fmt.Fprintf(b, "  HOST_KEY=%s/%s\n", runtimeSSHKeysDir, hostKey)
	b.WriteString("else\n")
	b.WriteString("  HOST_KEY=" + runtimeSSHDir + "/ssh_host_ed25519_key\n")
	b.WriteString("  if [ ! -f \"$HOST_KEY\" ]; then ssh-keygen -t ed25519 -N '' -f \"$HOST_KEY\" >/dev/null; chmod 0600 \"$HOST_KEY\"; fi\n")
	b.WriteString("fi\n")
	fmt.Fprintf(b, "cat > %s <<EOF\n", runtimeSSHDConfigPath)
	fmt.Fprintf(b, "Port %d\n", port)
	b.WriteString("HostKey $HOST_KEY\n")
	fmt.Fprintf(b, "AuthorizedKeysFile %s/%s\n", runtimeSSHKeysDir, authKeys)
	fmt.Fprintf(b, "PidFile %s/sshd.pid\n", runtimeSSHDir)
	b.WriteString("UsePAM no\n")
	b.WriteString("StrictModes no\n")
	b.WriteString("PasswordAuthentication no\n")
	b.WriteString("KbdInteractiveAuthentication no\n")
	b.WriteString("PubkeyAuthentication yes\n")
	b.WriteString("PermitRootLogin prohibit-password\n")
	b.WriteString("AcceptEnv " + runtimehelper.AcceptEnvSpec + "\n")
	b.WriteString("Subsystem sftp internal-sftp\n")
	b.WriteString("LogLevel ERROR\n")
	b.WriteString("EOF\n")
}

func sshdStartupProbe(ssh *trainingv1alpha1.SSHSpec) *corev1.Probe {
	port := effectiveSSHPort(ssh)
	return &corev1.Probe{
		TCPSocket: &corev1.TCPSocketAction{
			Port: intstr.FromInt32(port),
		},
		PeriodSeconds:    2,
		TimeoutSeconds:   2,
		FailureThreshold: 30,
	}
}

func podRunsNonRoot(sc *trainingv1alpha1.PodSecurityContextSpec) bool {
	if sc == nil {
		return false
	}
	if sc.RunAsNonRoot != nil && *sc.RunAsNonRoot {
		return true
	}
	return sc.RunAsUser != nil && *sc.RunAsUser > 0
}

// sshdSecurityContext keeps legacy OpenSSH server containers non-privileged with
// allowPrivilegeEscalation=false and always drops ALL Linux capabilities.
// When the pod explicitly runs as non-root (PSA restricted), OpenSSH skips
// privilege separation and no capabilities are added. When running as UID 0
// (standard CUDA/MPI images), only the minimal capabilities required by OpenSSH
// privsep (SYS_CHROOT, SETUID, SETGID, DAC_OVERRIDE) are added back.
func sshdSecurityContext(spec *trainingv1alpha1.TrainTaskSpec, opts Options, rdmaOn bool) *corev1.SecurityContext {
	secCtx := &corev1.SecurityContext{
		Privileged: new(false),
	}
	if !opts.RelaxedWorkerSecurity {
		secCtx.AllowPrivilegeEscalation = new(false)
		caps := &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}
		if !podRunsNonRoot(spec.SecurityContext) {
			caps.Add = append(caps.Add, "SYS_CHROOT", "SETUID", "SETGID", "DAC_OVERRIDE")
		}
		if rdmaOn && !opts.DisallowRDMAIPCLock {
			caps.Add = append(caps.Add, capIPCLock)
		}
		secCtx.Capabilities = caps
	}
	return secCtx
}

func builtinRuntimePathPreamble() string {
	return `export PATH="` + runtimehelper.RuntimeBinDir + `${PATH:+:$PATH}"` + "\n"
}

func wrapWithBuiltinSSHD(ssh *trainingv1alpha1.SSHSpec, command, args []string) ([]string, []string) {
	prefix := make([]string, 0, 10+len(command))
	prefix = append(prefix,
		runtimehelper.RuntimeBinaryPath,
		"run-with-sshd",
		"--port", strconv.Itoa(int(effectiveSSHPort(ssh))),
		"--authorized-keys", runtimeSSHKeysDir+"/"+effectiveSSHAuthorizedKeysFile(ssh),
		"--bin-dir", runtimehelper.RuntimeBinDir,
	)
	prefix = append(prefix, "--host-key", runtimeSSHKeysDir+"/"+effectiveSSHHostKeyFile(ssh))
	prefix = append(prefix, "--")
	prefix = append(prefix, command...)
	return prefix, args
}

func inContainerSSHDPreamble() string {
	return `if [ ! -x /usr/sbin/sshd ]; then
  echo "training: /usr/sbin/sshd not found in worker image; install openssh-server or set spec.ssh.image" >&2
  exit 127
fi
mkdir -p /run/sshd 2>/dev/null || true
cp ` + runtimeSSHDConfigPath + ` ` + runtimeSSHDRuntimeConfigPath + `
_tr_setenv=""
if [ -n "${PATH:-}" ]; then
  _tr_path=$(printf '%s' "$PATH" | tr -d '\r\n"')
  _tr_setenv="\"PATH=${_tr_path}\""
fi
if [ -n "${LD_LIBRARY_PATH:-}" ]; then
  _tr_ld=$(printf '%s' "$LD_LIBRARY_PATH" | tr -d '\r\n"')
  _tr_setenv="${_tr_setenv:+${_tr_setenv} }\"LD_LIBRARY_PATH=${_tr_ld}\""
fi
if [ -n "$_tr_setenv" ]; then
  printf 'SetEnv %s\n' "$_tr_setenv" >> ` + runtimeSSHDRuntimeConfigPath + `
fi
/usr/sbin/sshd -e -f ` + runtimeSSHDRuntimeConfigPath + ` || exit $?
`
}

func renderSSHDSidecar(
	spec *trainingv1alpha1.TrainTaskSpec,
	rr resolvedRole,
	mounts []corev1.VolumeMount,
	env []corev1.EnvVar,
	opts Options,
) *corev1.Container {
	if !isSSHServerRole(spec, rr.name) || usesInContainerSSHD(spec, rr, opts) {
		return nil
	}
	port := effectiveSSHPort(spec.SSH)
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

	var img string
	var cmd []string
	var secCtx *corev1.SecurityContext
	if usesBuiltinSSH(spec, opts) {
		img = strings.TrimSpace(opts.RuntimeImage)
		cmd = make([]string, 0, 10)
		cmd = append(cmd,
			runtimehelper.ContainerBinaryPath,
			"sshd",
			"--port", strconv.Itoa(int(port)),
			"--authorized-keys", runtimeSSHKeysDir+"/"+effectiveSSHAuthorizedKeysFile(spec.SSH),
			"--bin-dir", runtimehelper.RuntimeBinDir,
			"--host-key", runtimeSSHKeysDir+"/"+effectiveSSHHostKeyFile(spec.SSH),
		)
		secCtx = workerSecurityContext(opts, false)
	} else {
		img = spec.SSH.Image
		if img == "" {
			img = opts.SSHDImage
		}
		if img == "" {
			img = rr.image
		}
		cmd = []string{"/usr/sbin/sshd", "-D", "-e", "-f", runtimeSSHDConfigPath}
		secCtx = sshdSecurityContext(spec, opts, false)
	}

	c := &corev1.Container{
		Name:            naming.ReservedContainerSSHD,
		Image:           img,
		ImagePullPolicy: spec.ImagePullPolicy,
		Command:         cmd,
		RestartPolicy:   &always,
		Env:             sidecarEnv,
		EnvFrom:         rr.envFrom,
		Ports: []corev1.ContainerPort{{
			Name:          sshPortName,
			ContainerPort: port,
			Protocol:      corev1.ProtocolTCP,
		}},
		VolumeMounts: mounts,
		Resources: corev1.ResourceRequirements{
			Requests: res,
			Limits:   res.DeepCopy(),
		},
		StartupProbe:             sshdStartupProbe(spec.SSH),
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          secCtx,
	}
	if rr.workingDir != "" {
		c.WorkingDir = rr.workingDir
	}
	return c
}

func dynamicPETNprocScriptPreamble() string {
	return `if [ -z "${PET_NPROC_PER_NODE:-}" ]; then
  _n=""
  for _v in "${NVIDIA_VISIBLE_DEVICES:-}" "${CUDA_VISIBLE_DEVICES:-}" "${ROCR_VISIBLE_DEVICES:-}" "${ASCEND_RT_VISIBLE_DEVICES:-}"; do
    if [ -n "$_v" ] && [ "$_v" != "all" ] && [ "$_v" != "none" ] && [ "$_v" != "void" ] && [ "$_v" != "NoDevFiles" ]; then
      _n=$(printf '%s' "$_v" | awk -F',' '{print NF}')
      break
    fi
  done
  if [ -z "$_n" ]; then
    _c=0
    for _d in /dev/nvidia[0-9]* /dev/davinci[0-9]*; do
      if [ -e "$_d" ]; then _c=$((_c + 1)); fi
    done
    if [ "$_c" -gt 0 ]; then _n=$_c; fi
  fi
  if [ -z "$_n" ] && command -v nvidia-smi >/dev/null 2>&1; then
    _n=$(nvidia-smi -L 2>/dev/null | wc -l | tr -d ' ')
  fi
  if [ -z "$_n" ] || [ "$_n" -lt 1 ] 2>/dev/null; then _n=1; fi
  export PET_NPROC_PER_NODE="$_n"
fi
`
}

const (
	accFamilyNVIDIA = "nvidia"
	accFamilyAMD    = "amd"
	accFamilyAscend = "ascend"
)

func acceleratorProbeFamily(resName corev1.ResourceName) string {
	s := string(resName)
	switch {
	case s == string(GPUKey) || strings.HasPrefix(s, "nvidia.com/"):
		return accFamilyNVIDIA
	case strings.HasPrefix(s, "amd.com/"):
		return accFamilyAMD
	case strings.HasPrefix(s, "huawei.com/"):
		return accFamilyAscend
	default:
		return ""
	}
}

func isValidShellEnvName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		isLetter := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// dynamicDefaultEnvScriptPreamble generates a POSIX shell snippet that applies
// operator --default-env-by-resource defaults at container startup when a role's
// resources are left empty for an external Mutating Webhook to inject.
// User-specified env vars and runtime envFrom/webhook-injected vars always win.
func dynamicDefaultEnvScriptPreamble(defaultEnvs []compiledResourceEnv, userEnv []corev1.EnvVar) string {
	if len(defaultEnvs) == 0 {
		return ""
	}
	userKeys := make(map[string]struct{}, len(userEnv))
	for _, e := range userEnv {
		userKeys[e.Name] = struct{}{}
	}

	familyOrder := []string{accFamilyNVIDIA, accFamilyAMD, accFamilyAscend}
	byFamily := make(map[string][]corev1.EnvVar, 3)
	seenInFamily := make(map[string]map[string]struct{}, 3)

	for i := range defaultEnvs {
		fam := acceleratorProbeFamily(defaultEnvs[i].resName)
		if fam == "" {
			continue
		}
		seen := seenInFamily[fam]
		if seen == nil {
			seen = make(map[string]struct{}, len(defaultEnvs[i].envs))
			seenInFamily[fam] = seen
		}
		for _, ev := range defaultEnvs[i].envs {
			if !isValidShellEnvName(ev.Name) {
				continue
			}
			if _, overridden := userKeys[ev.Name]; overridden {
				continue
			}
			if _, dup := seen[ev.Name]; dup {
				continue
			}
			seen[ev.Name] = struct{}{}
			byFamily[fam] = append(byFamily[fam], ev)
		}
	}
	if len(byFamily) == 0 {
		return ""
	}

	var b strings.Builder
	for _, fam := range familyOrder {
		envs := byFamily[fam]
		if len(envs) == 0 {
			continue
		}
		switch fam {
		case accFamilyNVIDIA:
			b.WriteString("_tr_has_acc=0\n")
			b.WriteString(`for _v in "${NVIDIA_VISIBLE_DEVICES:-}" "${CUDA_VISIBLE_DEVICES:-}"; do` + "\n")
			b.WriteString(`  if [ -n "$_v" ] && [ "$_v" != "all" ] && [ "$_v" != "none" ] && [ "$_v" != "void" ] && [ "$_v" != "NoDevFiles" ]; then _tr_has_acc=1; break; fi` + "\n")
			b.WriteString("done\n")
			b.WriteString(`if [ "$_tr_has_acc" = 0 ]; then for _d in /dev/nvidia[0-9]*; do if [ -e "$_d" ]; then _tr_has_acc=1; break; fi; done; fi` + "\n")
			b.WriteString(`if [ "$_tr_has_acc" = 0 ] && command -v nvidia-smi >/dev/null 2>&1; then if [ "$(nvidia-smi -L 2>/dev/null | wc -l | tr -d ' ')" -gt 0 ] 2>/dev/null; then _tr_has_acc=1; fi; fi` + "\n")
		case accFamilyAMD:
			b.WriteString("_tr_has_acc=0\n")
			b.WriteString(`for _v in "${ROCR_VISIBLE_DEVICES:-}" "${HIP_VISIBLE_DEVICES:-}"; do` + "\n")
			b.WriteString(`  if [ -n "$_v" ] && [ "$_v" != "all" ] && [ "$_v" != "none" ] && [ "$_v" != "void" ] && [ "$_v" != "NoDevFiles" ]; then _tr_has_acc=1; break; fi` + "\n")
			b.WriteString("done\n")
			b.WriteString(`if [ "$_tr_has_acc" = 0 ] && [ -e /dev/kfd ]; then _tr_has_acc=1; fi` + "\n")
		case accFamilyAscend:
			b.WriteString("_tr_has_acc=0\n")
			b.WriteString(`if [ -n "${ASCEND_RT_VISIBLE_DEVICES:-}" ] && [ "${ASCEND_RT_VISIBLE_DEVICES}" != "all" ] && [ "${ASCEND_RT_VISIBLE_DEVICES}" != "none" ] && [ "${ASCEND_RT_VISIBLE_DEVICES}" != "void" ] && [ "${ASCEND_RT_VISIBLE_DEVICES}" != "NoDevFiles" ]; then _tr_has_acc=1; fi` + "\n")
			b.WriteString(`if [ "$_tr_has_acc" = 0 ]; then for _d in /dev/davinci[0-9]*; do if [ -e "$_d" ]; then _tr_has_acc=1; break; fi; done; fi` + "\n")
		}
		b.WriteString(`if [ "$_tr_has_acc" = 1 ]; then` + "\n")
		for _, ev := range envs {
			fmt.Fprintf(&b, "  if [ -z \"${%s+x}\" ]; then export %s=%s; fi\n",
				ev.Name, ev.Name, shellSingleQuote(ev.Value))
		}
		b.WriteString("fi\n")
	}
	b.WriteString("unset _tr_has_acc _v _d 2>/dev/null || true\n")
	return b.String()
}
