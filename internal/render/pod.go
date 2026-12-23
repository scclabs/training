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
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/inject"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

const jobCompletionIndexFieldPath = "metadata.annotations['batch.kubernetes.io/job-completion-index']"

var (
	defaultSidecarCPU    = resource.MustParse("500m")
	defaultSidecarMemory = resource.MustParse("1Gi")
	defaultInitCPU       = resource.MustParse("1")
	defaultInitMemory    = resource.MustParse("2Gi")
)

func jobCompletionIndexEnvSource() *corev1.EnvVarSource {
	return &corev1.EnvVarSource{
		FieldRef: &corev1.ObjectFieldSelector{
			APIVersion: "v1",
			FieldPath:  jobCompletionIndexFieldPath,
		},
	}
}

func resolveMainContainerResources(
	rr resolvedRole,
	opts Options,
	compiled *compiledOptions,
) (corev1.ResourceRequirements, corev1.ResourceList, *resource.Quantity, bool) {
	final := make(corev1.ResourceList, len(rr.resources)+3)
	maps.Copy(final, rr.resources)

	// Fill operator default CPU/memory when configured (empty strings disable defaults so
	// external mutating webhooks can inject resources cleanly).
	if _, hasCPU := final[corev1.ResourceCPU]; !hasCPU && compiled.defaultWorkerCPU != nil {
		final[corev1.ResourceCPU] = *compiled.defaultWorkerCPU
	}
	if _, hasMem := final[corev1.ResourceMemory]; !hasMem && compiled.defaultWorkerMemory != nil {
		final[corev1.ResourceMemory] = *compiled.defaultWorkerMemory
	}

	hasExplicitRDMARes := false
	for k := range final {
		if validation.IsRDMAResourceName(k, opts.RDMAResourceName) {
			hasExplicitRDMARes = true
			break
		}
	}
	rdmaOn := hasExplicitRDMARes
	if rr.rdma != nil {
		rdmaOn = *rr.rdma
	}
	if rdmaOn && !hasExplicitRDMARes && strings.TrimSpace(opts.RDMAResourceName) != "" {
		rdmaKey, rdmaQty := rdmaResource(opts)
		final[rdmaKey] = rdmaQty
	}

	var memPtr *resource.Quantity
	if mem, ok := final[corev1.ResourceMemory]; ok && mem.Sign() > 0 {
		m := mem
		memPtr = &m
	}

	if len(final) == 0 {
		return corev1.ResourceRequirements{}, final, nil, rdmaOn
	}
	return corev1.ResourceRequirements{
		Requests: final,
		Limits:   maps.Clone(final),
	}, final, memPtr, rdmaOn
}

func rolePodSpec(
	task *trainingv1alpha1.TrainTask,
	r Round,
	roundName string,
	rr resolvedRole,
	allRoles []resolvedRole,
	totalWorkers int32,
	opts Options,
	compiled *compiledOptions,
) corev1.PodSpec {
	spec := &task.Spec
	resReqs, finalRes, memPtr, rdmaOn := resolveMainContainerResources(rr, opts, compiled)
	preflightCfg := resolveRolePreflight(spec, rr, finalRes, rdmaOn, opts)

	volumes := make([]corev1.Volume, 1, 1+len(spec.Volumes)+2)
	volumes[0] = sharedMemoryVolume(memPtr, opts.SharedMemoryRatio, compiled.defaultSharedMemorySize)
	mounts := make([]corev1.VolumeMount, 1, 1+len(spec.Volumes)+2)
	mounts[0] = corev1.VolumeMount{
		Name:      SharedMemoryVolumeName,
		MountPath: naming.PlatformShmPath,
	}
	volumes, mounts = appendRoleVolumes(volumes, mounts, spec.Volumes, rr.name, spec.SecurityContext)
	var discoveryMounts []corev1.VolumeMount
	volumes, mounts, discoveryMounts = appendDiscoveryVolumes(task, rr.name, preflightCfg != nil, volumes, mounts, opts)

	hasCompute := hasComputeResources(finalRes, opts)
	baseEnv := rolePlatformEnv(task, r, roundName, rr, allRoles, totalWorkers, finalRes, hasCompute, preflightCfg != nil, opts, compiled)
	allowRendezvous := rr.rendezvousScope == trainingv1alpha1.RendezvousScopeNone
	env := mergeEnv(baseEnv, rr.env, allowRendezvous)

	debugHoldActive := spec.Debug != nil && spec.Debug.RetainOnFailureSeconds > 0 &&
		rr.restartPolicy != trainingv1alpha1.RoleRestartPolicyPod
	needsDynamicNproc := rr.rendezvousScope != trainingv1alpha1.RendezvousScopeNone && !hasCompute
	builtinInContainerSSHD := usesBuiltinInContainerSSHD(spec, rr, opts)
	legacyInContainerSSHD := usesLegacyInContainerSSHD(spec, rr, opts)
	inContainerSSHD := builtinInContainerSSHD || legacyInContainerSSHD
	needsBuiltinSSHPath := usesBuiltinSSH(spec, opts) && isSSHClientRole(spec, rr.name) && !builtinInContainerSSHD && preflightCfg == nil
	command, args, readinessProbe := buildMainContainerExec(
		spec, rr, debugHoldActive, needsDynamicNproc, !hasCompute, compiled.defaultEnvs,
		builtinInContainerSSHD, legacyInContainerSSHD, needsBuiltinSSHPath, preflightCfg,
	)

	grace := int64(30)
	if spec.Checkpoint != nil || rr.preStopCommand != "" {
		if opts.DefaultCheckpointGraceSeconds > 0 {
			grace = opts.DefaultCheckpointGraceSeconds
		} else {
			grace = DefaultCheckpointGraceSeconds
		}
	}
	if spec.TerminationGracePeriodSeconds != nil {
		grace = *spec.TerminationGracePeriodSeconds
	}

	ports := renderContainerPorts(rr.ports)
	var startupProbe *corev1.Probe
	if preflightCfg != nil {
		startupProbe = buildPreflightStartupProbe(preflightCfg, rr.readyCheck, inContainerSSHD, spec.SSH)
	} else {
		startupProbe = buildStartupProbe(rr.readyCheck)
	}
	mainSecCtx := workerSecurityContext(opts, rdmaOn)
	if inContainerSSHD {
		ports = appendInContainerSSHDPort(ports, spec, rr)
		if startupProbe == nil {
			startupProbe = sshdStartupProbe(spec.SSH)
		}
		if legacyInContainerSSHD {
			mainSecCtx = sshdSecurityContext(spec, opts, rdmaOn)
		}
	}

	container := corev1.Container{
		Name:                     NodeContainerName,
		Image:                    rr.image,
		ImagePullPolicy:          spec.ImagePullPolicy,
		Command:                  command,
		Args:                     args,
		Env:                      env,
		EnvFrom:                  rr.envFrom,
		Ports:                    ports,
		Resources:                resReqs,
		VolumeMounts:             mounts,
		StartupProbe:             startupProbe,
		ReadinessProbe:           readinessProbe,
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          mainSecCtx,
	}
	if rr.workingDir != "" {
		container.WorkingDir = rr.workingDir
	}
	if strings.TrimSpace(rr.preStopCommand) != "" {
		container.Lifecycle = &corev1.Lifecycle{
			PreStop: &corev1.LifecycleHandler{
				Exec: &corev1.ExecAction{
					Command: []string{posixShell, "-c", rr.preStopCommand},
				},
			},
		}
	}

	initContainers := make([]corev1.Container, 0, len(spec.InitContainers)+len(spec.Sidecars)+2)
	if boot := renderBootstrapInitContainer(task, roundName, rr, allRoles, preflightCfg, discoveryMounts, opts, compiled); boot != nil {
		initContainers = append(initContainers, *boot)
	}
	auxMounts := mountsWithoutSSHKey(mounts)
	initContainers = append(initContainers, renderInitContainers(spec, rr.name, rr.isLeader, rr.workingDir, auxMounts, baseEnv, opts)...)
	if sshd := renderSSHDSidecar(spec, rr, mounts, env, opts); sshd != nil {
		initContainers = append(initContainers, *sshd)
	}
	initContainers = append(initContainers, renderSidecars(spec, rr.name, rr.isLeader, rr.workingDir, auxMounts, baseEnv, opts)...)

	useHostNetwork := rdmaOn && !opts.DisallowHostNetwork

	podSecCtx := &corev1.PodSecurityContext{
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
	if sc := spec.SecurityContext; sc != nil {
		podSecCtx.RunAsUser = sc.RunAsUser
		podSecCtx.RunAsGroup = sc.RunAsGroup
		podSecCtx.FSGroup = sc.FSGroup
		podSecCtx.RunAsNonRoot = sc.RunAsNonRoot
	}

	podSpec := corev1.PodSpec{
		RestartPolicy:                 corev1.RestartPolicyNever,
		TerminationGracePeriodSeconds: &grace,
		ImagePullSecrets:              spec.ImagePullSecrets,
		SecurityContext:               podSecCtx,
		InitContainers:                initContainers,
		Containers:                    []corev1.Container{container},
		Volumes:                       volumes,
		Affinity:                      affinity(task, r, rr, totalWorkers, QueueName(task, opts) != "", useHostNetwork),
		NodeSelector:                  roleNodeSelector(rr.nodeSelector),
		Tolerations:                   roleTolerations(finalRes, rr.tolerations, compiled),
	}
	schedName := spec.SchedulerName
	if schedName == "" {
		schedName = opts.DefaultSchedulerName
	}
	if schedName != "" {
		podSpec.SchedulerName = schedName
	}
	if spec.PriorityClassName != "" {
		podSpec.PriorityClassName = spec.PriorityClassName
	}
	if spec.RuntimeClassName != "" {
		rc := spec.RuntimeClassName
		podSpec.RuntimeClassName = &rc
	}
	saName := opts.ServiceAccountName
	if opts.AllowCustomServiceAccount && spec.ServiceAccountName != "" {
		saName = spec.ServiceAccountName
	}
	if saName != "" {
		podSpec.ServiceAccountName = saName
	} else {
		podSpec.AutomountServiceAccountToken = new(false)
	}
	if useHostNetwork {
		podSpec.HostNetwork = true
		podSpec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
	}
	return podSpec
}

func hasComputeResources(res corev1.ResourceList, opts Options) bool {
	if len(res) == 0 {
		return false
	}
	if ExtractRoleGPUs(res, opts) > 0 {
		return true
	}
	if cpu, ok := res[corev1.ResourceCPU]; ok && cpu.Sign() > 0 {
		return true
	}
	if mem, ok := res[corev1.ResourceMemory]; ok && mem.Sign() > 0 {
		return true
	}
	return false
}

func mountsWithoutSSHKey(mounts []corev1.VolumeMount) []corev1.VolumeMount {
	if !slices.ContainsFunc(mounts, func(m corev1.VolumeMount) bool { return m.Name == naming.SSHKeyVolumeName }) {
		return mounts
	}
	out := make([]corev1.VolumeMount, 0, len(mounts)-1)
	for _, m := range mounts {
		if m.Name == naming.SSHKeyVolumeName {
			continue
		}
		out = append(out, m)
	}
	return out
}

const (
	nvidiaVisibleDevicesEnv  = "NVIDIA_VISIBLE_DEVICES"
	nvidiaVisibleDevicesVoid = "void"
)

func appendVoidNVIDIAVisibleDevices(env []corev1.EnvVar) []corev1.EnvVar {
	if slices.ContainsFunc(env, func(e corev1.EnvVar) bool { return e.Name == nvidiaVisibleDevicesEnv }) {
		return env
	}
	return append(env, corev1.EnvVar{Name: nvidiaVisibleDevicesEnv, Value: nvidiaVisibleDevicesVoid})
}

func pickUniqueRoleSSHPortName(spec *trainingv1alpha1.TrainTaskSpec, rr resolvedRole) string {
	used := make(map[string]struct{}, len(rr.ports)+4)
	for _, p := range rr.ports {
		if p.Name != "" {
			used[p.Name] = struct{}{}
		}
	}
	if spec != nil {
		for _, sc := range spec.Sidecars {
			if !validation.SidecarAppliesToRole(sc, rr.name, rr.isLeader) {
				continue
			}
			for _, p := range sc.Ports {
				if p.Name != "" {
					used[p.Name] = struct{}{}
				}
			}
		}
	}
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

func appendInContainerSSHDPort(
	ports []corev1.ContainerPort,
	spec *trainingv1alpha1.TrainTaskSpec,
	rr resolvedRole,
) []corev1.ContainerPort {
	sshPort := effectiveSSHPort(spec.SSH)
	for _, p := range ports {
		if p.ContainerPort == sshPort {
			return ports
		}
	}
	return append(ports, corev1.ContainerPort{
		Name:          pickUniqueRoleSSHPortName(spec, rr),
		ContainerPort: sshPort,
		Protocol:      corev1.ProtocolTCP,
	})
}

func buildMainContainerExec(
	spec *trainingv1alpha1.TrainTaskSpec,
	rr resolvedRole,
	debugHoldActive, needsDynamicNproc, emptyResources bool,
	defaultEnvs []compiledResourceEnv,
	builtinInContainerSSHD, legacyInContainerSSHD, needsBuiltinSSHPath bool,
	preflightCfg *runtimehelper.PreflightBootstrap,
) ([]string, []string, *corev1.Probe) {
	var command, args []string
	var readinessProbe *corev1.Probe
	switch {
	case rr.script != "":
		script := rr.script
		if emptyResources && len(defaultEnvs) > 0 {
			script = dynamicDefaultEnvScriptPreamble(defaultEnvs, rr.env) + script
		}
		if needsDynamicNproc {
			script = dynamicPETNprocScriptPreamble() + script
		}
		if needsBuiltinSSHPath {
			script = builtinRuntimePathPreamble() + script
		}
		if legacyInContainerSSHD {
			script = inContainerSSHDPreamble() + script
		}
		if debugHoldActive {
			command, readinessProbe = debugRetainScriptCommand(script, spec.Debug.RetainOnFailureSeconds), debugHoldReadinessProbe()
		} else {
			command = nonLoginShellCommand(script)
		}
	case debugHoldActive && len(rr.command) > 0:
		command, args = debugRetainArgvCommand(rr.command, rr.args, spec.Debug.RetainOnFailureSeconds)
		readinessProbe = debugHoldReadinessProbe()
	default:
		command, args = rr.command, rr.args
	}
	switch {
	case preflightCfg != nil && len(command) > 0:
		command, args = wrapWithPreflight(spec.SSH, builtinInContainerSSHD, command, args)
	case builtinInContainerSSHD && len(command) > 0:
		command, args = wrapWithBuiltinSSHD(spec.SSH, command, args)
	}
	return command, args, readinessProbe
}

func debugHoldReadinessProbe() *corev1.Probe {
	return inject.DebugHoldReadinessProbe()
}

func nonLoginShellCommand(script string) []string {
	return []string{
		posixShell,
		"-c",
		`if command -v bash >/dev/null 2>&1; then exec bash -c "$0"; fi; exec sh -c "$0"`,
		script,
	}
}

func buildStartupProbe(rc *trainingv1alpha1.ReadyCheckSpec) *corev1.Probe {
	if rc == nil {
		return nil
	}
	p := &corev1.Probe{
		InitialDelaySeconds: rc.InitialDelaySeconds,
		PeriodSeconds:       rc.PeriodSeconds,
		TimeoutSeconds:      rc.TimeoutSeconds,
		FailureThreshold:    rc.FailureThreshold,
	}
	if p.PeriodSeconds <= 0 {
		p.PeriodSeconds = 5
	}
	if p.TimeoutSeconds <= 0 {
		p.TimeoutSeconds = 5
	}
	if p.FailureThreshold <= 0 {
		p.FailureThreshold = 30
	}
	switch {
	case rc.TCPSocket != nil:
		p.TCPSocket = &corev1.TCPSocketAction{Port: intstr.FromInt32(rc.TCPSocket.Port)}
	case rc.HTTPGet != nil:
		path := rc.HTTPGet.Path
		if path == "" {
			path = "/"
		}
		scheme := rc.HTTPGet.Scheme
		if scheme == "" {
			scheme = corev1.URISchemeHTTP
		}
		p.HTTPGet = &corev1.HTTPGetAction{
			Path:   path,
			Port:   intstr.FromInt32(rc.HTTPGet.Port),
			Scheme: scheme,
		}
	case rc.Exec != nil:
		p.Exec = &corev1.ExecAction{Command: rc.Exec.Command}
	}
	return p
}

func buildAuxResources(user corev1.ResourceList, defCPU, defMem resource.Quantity) corev1.ResourceRequirements {
	res := make(corev1.ResourceList, max(len(user), 2))
	maps.Copy(res, user)
	if _, ok := res[corev1.ResourceCPU]; !ok {
		res[corev1.ResourceCPU] = defCPU
	}
	if _, ok := res[corev1.ResourceMemory]; !ok {
		res[corev1.ResourceMemory] = defMem
	}
	return corev1.ResourceRequirements{
		Requests: res,
		Limits:   maps.Clone(res),
	}
}

func renderSidecars(
	spec *trainingv1alpha1.TrainTaskSpec,
	roleName string,
	isLeader bool,
	workingDir string,
	mounts []corev1.VolumeMount,
	baseEnv []corev1.EnvVar,
	opts Options,
) []corev1.Container {
	if len(spec.Sidecars) == 0 {
		return nil
	}
	always := corev1.ContainerRestartPolicyAlways
	out := make([]corev1.Container, 0, len(spec.Sidecars))
	for _, sc := range spec.Sidecars {
		if !validation.SidecarAppliesToRole(sc, roleName, isLeader) {
			continue
		}
		cmd, args := sc.Command, sc.Args
		if sc.Script != "" {
			cmd, args = nonLoginShellCommand(sc.Script), nil
		}
		c := corev1.Container{
			Name:                     sc.Name,
			Image:                    sc.Image,
			ImagePullPolicy:          spec.ImagePullPolicy,
			Command:                  cmd,
			Args:                     args,
			RestartPolicy:            &always,
			Env:                      appendVoidNVIDIAVisibleDevices(mergeEnv(baseEnv, sc.Env, false)),
			EnvFrom:                  sc.EnvFrom,
			Ports:                    renderContainerPorts(sc.Ports),
			VolumeMounts:             mounts,
			Resources:                buildAuxResources(sc.Resources, defaultSidecarCPU, defaultSidecarMemory),
			StartupProbe:             buildStartupProbe(sc.ReadyCheck),
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			SecurityContext:          workerSecurityContext(opts, false),
		}
		if workingDir != "" {
			c.WorkingDir = workingDir
		}
		out = append(out, c)
	}
	return out
}

func renderInitContainers(
	spec *trainingv1alpha1.TrainTaskSpec,
	roleName string,
	isLeader bool,
	workingDir string,
	mounts []corev1.VolumeMount,
	baseEnv []corev1.EnvVar,
	opts Options,
) []corev1.Container {
	if len(spec.InitContainers) == 0 {
		return nil
	}
	out := make([]corev1.Container, 0, len(spec.InitContainers))
	for _, ic := range spec.InitContainers {
		if !validation.InitContainerAppliesToRole(ic, roleName, isLeader) {
			continue
		}
		cmd, args := ic.Command, ic.Args
		if ic.Script != "" {
			cmd, args = nonLoginShellCommand(ic.Script), nil
		}
		c := corev1.Container{
			Name:                     ic.Name,
			Image:                    ic.Image,
			ImagePullPolicy:          spec.ImagePullPolicy,
			Command:                  cmd,
			Args:                     args,
			Env:                      appendVoidNVIDIAVisibleDevices(mergeEnv(baseEnv, ic.Env, false)),
			EnvFrom:                  ic.EnvFrom,
			VolumeMounts:             mounts,
			Resources:                buildAuxResources(ic.Resources, defaultInitCPU, defaultInitMemory),
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			SecurityContext:          workerSecurityContext(opts, false),
		}
		if workingDir != "" {
			c.WorkingDir = workingDir
		}
		out = append(out, c)
	}
	return out
}

func renderContainerPorts(ports []trainingv1alpha1.ContainerPortSpec) []corev1.ContainerPort {
	if len(ports) == 0 {
		return nil
	}
	out := make([]corev1.ContainerPort, 0, len(ports))
	for _, p := range ports {
		proto := p.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		out = append(out, corev1.ContainerPort{
			Name:          p.Name,
			ContainerPort: p.ContainerPort,
			Protocol:      proto,
		})
	}
	return out
}

func rolePlatformEnv(
	task *trainingv1alpha1.TrainTask,
	r Round,
	roundName string,
	rr resolvedRole,
	allRoles []resolvedRole,
	totalWorkers int32,
	finalRes corev1.ResourceList,
	hasCompute bool,
	hasPreflight bool,
	opts Options,
	compiled *compiledOptions,
) []corev1.EnvVar {
	leaderRole := EffectiveLeaderRole(task)
	leaderAddr := RoleHostAddr(roundName, leaderRole, 0)
	roleLeaderAddr := RoleHostAddr(roundName, rr.name, 0)
	replicasStr := strconv.Itoa(int(rr.replicas))

	env := make([]corev1.EnvVar, 0, 24+len(allRoles)*2)
	env = append(env,
		corev1.EnvVar{Name: "TASK_ID", Value: task.Name},
		corev1.EnvVar{Name: "RUN_ID", Value: strconv.Itoa(int(r.RunID))},
		corev1.EnvVar{Name: "RESTART_COUNT", Value: strconv.Itoa(int(r.RestartCount))},
		corev1.EnvVar{Name: "ROLE_NAME", Value: rr.name},
		corev1.EnvVar{Name: "ROLE_INDEX", ValueFrom: jobCompletionIndexEnvSource()},
		corev1.EnvVar{Name: "ROLE_REPLICAS", Value: replicasStr},
		corev1.EnvVar{Name: "ROLE_LEADER_ADDR", Value: roleLeaderAddr},
		corev1.EnvVar{Name: "TOTAL_WORKERS", Value: strconv.Itoa(int(totalWorkers))},
		corev1.EnvVar{Name: "LEADER_ADDR", Value: leaderAddr},
		corev1.EnvVar{Name: "JOBSET_DNS_SUBDOMAIN", Value: roundName},
	)

	if rr.rendezvousScope != trainingv1alpha1.RendezvousScopeNone {
		masterAddr := leaderAddr
		if rr.rendezvousScope == trainingv1alpha1.RendezvousScopeRole {
			masterAddr = roleLeaderAddr
		}
		masterPort := MasterPort(&task.Spec, opts)
		env = append(env,
			corev1.EnvVar{Name: "NNODES", Value: replicasStr},
			corev1.EnvVar{Name: "NODE_RANK", ValueFrom: jobCompletionIndexEnvSource()},
			corev1.EnvVar{Name: "MASTER_ADDR", Value: masterAddr},
			corev1.EnvVar{Name: "MASTER_PORT", Value: masterPort},
			corev1.EnvVar{Name: "PET_NNODES", Value: replicasStr},
			corev1.EnvVar{Name: "PET_NODE_RANK", ValueFrom: jobCompletionIndexEnvSource()},
			corev1.EnvVar{Name: "PET_MASTER_ADDR", Value: masterAddr},
			corev1.EnvVar{Name: "PET_MASTER_PORT", Value: masterPort},
		)
		gpus := ExtractRoleGPUs(finalRes, opts)
		if gpus > 0 {
			env = append(env, corev1.EnvVar{Name: "PET_NPROC_PER_NODE", Value: strconv.Itoa(int(gpus))})
		} else if hasCompute {
			env = append(env, corev1.EnvVar{Name: "PET_NPROC_PER_NODE", Value: "1"})
		}
	}

	if len(finalRes) > 0 && len(compiled.defaultEnvs) > 0 {
		for i := range compiled.defaultEnvs {
			entry := &compiled.defaultEnvs[i]
			if qty, ok := finalRes[entry.resName]; ok && qty.Sign() > 0 {
				env = append(env, entry.envs...)
			}
		}
	}

	env = append(env, discoveryEnv(&task.Spec, rr.name, hasPreflight, opts)...)

	if len(allRoles) > 1 {
		for _, peer := range allRoles {
			prefix := strings.ToUpper(strings.ReplaceAll(peer.name, "-", "_"))
			env = append(env,
				corev1.EnvVar{Name: prefix + "_HOST", Value: RoleHostAddr(roundName, peer.name, 0)},
				corev1.EnvVar{Name: prefix + "_REPLICAS", Value: strconv.Itoa(int(peer.replicas))},
			)
		}
	}

	if task.Spec.Checkpoint != nil && task.Spec.Checkpoint.Dir != "" {
		env = append(env, corev1.EnvVar{Name: "CHECKPOINT_DIR", Value: task.Spec.Checkpoint.Dir})
	}
	return dedupEnvLastWins(env)
}

func dedupEnvLastWins(in []corev1.EnvVar) []corev1.EnvVar {
	if len(in) <= 1 {
		return in
	}
	idxByName := make(map[string]int, len(in))
	out := make([]corev1.EnvVar, 0, len(in))
	for _, ev := range in {
		if idx, exists := idxByName[ev.Name]; exists {
			out[idx] = ev
			continue
		}
		idxByName[ev.Name] = len(out)
		out = append(out, ev)
	}
	return out
}

func workerSecurityContext(opts Options, rdmaOn bool) *corev1.SecurityContext {
	secCtx := &corev1.SecurityContext{
		Privileged: new(false),
	}
	if !opts.RelaxedWorkerSecurity {
		secCtx.AllowPrivilegeEscalation = new(false)
		caps := &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}
		if rdmaOn && !opts.DisallowRDMAIPCLock {
			caps.Add = []corev1.Capability{capIPCLock}
		}
		secCtx.Capabilities = caps
	}
	return secCtx
}

func mergeEnv(base, user []corev1.EnvVar, allowRendezvous bool) []corev1.EnvVar {
	out := make([]corev1.EnvVar, len(base), len(base)+len(user))
	copy(out, base)
	if len(user) == 0 {
		return out
	}
	// Fast path for small user slices avoids allocating an index map.
	if len(user) <= 8 && len(base) <= 32 {
		for _, e := range user {
			if naming.IsCoreReservedEnv(e.Name) || (!allowRendezvous && naming.IsRendezvousReservedEnv(e.Name)) {
				continue
			}
			replaced := false
			for i := range out {
				if out[i].Name == e.Name {
					out[i] = e
					replaced = true
					break
				}
			}
			if !replaced {
				out = append(out, e)
			}
		}
		return out
	}
	indexByName := make(map[string]int, len(out))
	for i := range out {
		indexByName[out[i].Name] = i
	}
	for _, e := range user {
		if naming.IsCoreReservedEnv(e.Name) || (!allowRendezvous && naming.IsRendezvousReservedEnv(e.Name)) {
			continue
		}
		if idx, exists := indexByName[e.Name]; exists {
			out[idx] = e
			continue
		}
		indexByName[e.Name] = len(out)
		out = append(out, e)
	}
	return out
}
