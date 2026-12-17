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
	"maps"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

const jobCompletionIndexFieldPath = "metadata.annotations['batch.kubernetes.io/job-completion-index']"

var (
	defaultWorkerCPU     = resource.MustParse("8")
	defaultWorkerMemory  = resource.MustParse("32Gi")
	defaultSidecarCPU    = resource.MustParse("1")
	defaultSidecarMemory = resource.MustParse("2Gi")
	sidecarReqCPU        = resource.MustParse("100m")
	sidecarReqMemory     = resource.MustParse("256Mi")
	initReqCPU           = resource.MustParse("250m")
	initReqMemory        = resource.MustParse("512Mi")
	initLimCPU           = resource.MustParse("2")
	initLimMemory        = resource.MustParse("4Gi")
)

func jobCompletionIndexEnvSource() *corev1.EnvVarSource {
	return &corev1.EnvVarSource{
		FieldRef: &corev1.ObjectFieldSelector{
			APIVersion: "v1",
			FieldPath:  jobCompletionIndexFieldPath,
		},
	}
}

func rolePodSpec(
	task *trainingv1alpha1.TrainTask,
	r Round,
	rr resolvedRole,
	allRoles []resolvedRole,
	totalWorkers int32,
	opts Options,
) corev1.PodSpec {
	spec := &task.Spec
	cpu := quantityOrDefault(rr.resources.CPU, defaultWorkerCPU)
	memory := quantityOrDefault(rr.resources.Memory, defaultWorkerMemory)

	limits := corev1.ResourceList{
		corev1.ResourceCPU:    cpu.DeepCopy(),
		corev1.ResourceMemory: memory.DeepCopy(),
	}
	requests := corev1.ResourceList{
		corev1.ResourceCPU:    cpu.DeepCopy(),
		corev1.ResourceMemory: memory.DeepCopy(),
	}
	gpuKey := effectiveGPUResourceName(rr.flavor, opts)
	gpus := rr.resources.EffectiveGPUsPerWorker()
	if rr.flavor != nil {
		gpus = rr.flavor.GPUs
	}
	if gpus > 0 {
		gpu := *resource.NewQuantity(int64(gpus), resource.DecimalSI)
		limits[gpuKey] = gpu
		requests[gpuKey] = gpu.DeepCopy()
	}
	if rr.resources.EphemeralStorage != nil && rr.resources.EphemeralStorage.Sign() > 0 {
		qty := rr.resources.EphemeralStorage.DeepCopy()
		limits[corev1.ResourceEphemeralStorage] = qty
		requests[corev1.ResourceEphemeralStorage] = qty.DeepCopy()
	} else if rr.flavor != nil && rr.flavor.EphemeralStorage != "" {
		if qty, err := resource.ParseQuantity(rr.flavor.EphemeralStorage); err == nil && qty.Sign() > 0 {
			limits[corev1.ResourceEphemeralStorage] = qty
			requests[corev1.ResourceEphemeralStorage] = qty.DeepCopy()
		}
	}
	rdmaOn := rdmaEnabledFor(rr.rdma, rr.flavor, totalWorkers, gpus)
	if rdmaOn {
		if rr.flavor != nil && rr.flavor.RDMA != nil {
			for k, qty := range rr.flavor.RDMA.Resources {
				limits[k] = qty.DeepCopy()
				requests[k] = qty.DeepCopy()
			}
		} else {
			rdmaKey, rdmaQty := rdmaResource(opts)
			limits[rdmaKey] = rdmaQty
			requests[rdmaKey] = rdmaQty.DeepCopy()
		}
	}

	volumes := make([]corev1.Volume, 1, 1+len(spec.Volumes))
	volumes[0] = sharedMemoryVolume(memory, opts.SharedMemoryRatio)
	mounts := make([]corev1.VolumeMount, 1, 1+len(spec.Volumes))
	mounts[0] = corev1.VolumeMount{
		Name:      SharedMemoryVolumeName,
		MountPath: naming.PlatformShmPath,
	}
	volumes, mounts = appendVolumes(volumes, mounts, spec.Volumes)

	baseEnv := rolePlatformEnv(task, r, rr, allRoles, totalWorkers, opts)
	env := mergeEnv(baseEnv, rr.env)

	command, readinessProbe := buildMainContainerCommand(spec, rr.command, rr.script)

	grace := int64(30)
	if spec.Checkpoint != nil {
		if opts.DefaultCheckpointGraceSeconds > 0 {
			grace = opts.DefaultCheckpointGraceSeconds
		} else {
			grace = DefaultCheckpointGraceSeconds
		}
	}
	if spec.TerminationGracePeriodSeconds != nil {
		grace = *spec.TerminationGracePeriodSeconds
	}

	container := corev1.Container{
		Name:                     NodeContainerName,
		Image:                    rr.image,
		ImagePullPolicy:          spec.ImagePullPolicy,
		Command:                  command,
		Env:                      env,
		EnvFrom:                  rr.envFrom,
		Ports:                    renderContainerPorts(rr.ports),
		Resources:                corev1.ResourceRequirements{Limits: limits, Requests: requests},
		VolumeMounts:             mounts,
		ReadinessProbe:           readinessProbe,
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          workerSecurityContext(opts, rdmaOn),
	}
	if rr.workingDir != "" {
		container.WorkingDir = rr.workingDir
	}
	if spec.Checkpoint != nil && strings.TrimSpace(spec.Checkpoint.PreStopCommand) != "" {
		container.Lifecycle = &corev1.Lifecycle{
			PreStop: &corev1.LifecycleHandler{
				Exec: &corev1.ExecAction{
					Command: []string{posixShell, "-c", spec.Checkpoint.PreStopCommand},
				},
			},
		}
	}

	initContainers := make([]corev1.Container, 0, len(spec.InitContainers)+len(spec.Sidecars))
	initContainers = append(initContainers, renderInitContainers(spec, rr.workingDir, mounts, baseEnv, opts)...)
	initContainers = append(initContainers, renderSidecars(spec, rr.name, rr.isLeader, rr.workingDir, mounts, baseEnv, opts)...)

	useHostNetwork := shouldUseHostNetwork(rdmaOn, rr.flavor, opts)

	podSpec := corev1.PodSpec{
		RestartPolicy:                 corev1.RestartPolicyNever,
		TerminationGracePeriodSeconds: &grace,
		ImagePullSecrets:              spec.ImagePullSecrets,
		SecurityContext: &corev1.PodSecurityContext{
			SeccompProfile: &corev1.SeccompProfile{
				Type: corev1.SeccompProfileTypeRuntimeDefault,
			},
		},
		InitContainers: initContainers,
		Containers:     []corev1.Container{container},
		Volumes:        volumes,
		Affinity:       affinity(task, r, rr, totalWorkers, QueueName(task, opts) != "", useHostNetwork),
		NodeSelector:   roleNodeSelector(rr.gpuType, rr.nodeSelector, opts),
		Tolerations:    roleTolerations(spec.EffectiveCapacityType(), rr.tolerations, opts),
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

func buildMainContainerCommand(
	spec *trainingv1alpha1.TrainTaskSpec,
	cmdLines []string,
	roleScript string,
) ([]string, *corev1.Probe) {
	script := roleScript
	if script == "" {
		script = strings.Join(cmdLines, "\n")
	}
	if spec.Debug != nil && spec.Debug.RetainOnFailureSeconds > 0 && !spec.Debug.Release {
		retainSec := spec.Debug.RetainOnFailureSeconds
		readinessProbe := &corev1.Probe{
			Exec: &corev1.ExecAction{
				Command: []string{posixShell, "-c", "test ! -f " + DebugHoldFlagPath},
			},
			InitialDelaySeconds: 1,
			PeriodSeconds:       2,
			FailureThreshold:    1,
		}
		return debugRetainCommand(script, retainSec), readinessProbe
	}
	return containerCommand(script), nil
}

func shouldUseHostNetwork(rdmaOn bool, flavor *FlavorShape, opts Options) bool {
	if !rdmaOn || opts.DisallowHostNetwork {
		return false
	}
	mode := RDMAModeHostNetwork
	if flavor != nil && flavor.RDMA != nil && flavor.RDMA.Mode != "" {
		mode = flavor.RDMA.Mode
	}
	return mode == RDMAModeHostNetwork
}

func containerCommand(script string) []string {
	return []string{
		posixShell,
		"-c",
		`if command -v bash >/dev/null 2>&1; then exec bash -lc "$0"; fi; exec sh -c "$0"`,
		script,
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
		cpuLim := quantityOrDefault(sc.CPU, defaultSidecarCPU)
		memLim := quantityOrDefault(sc.Memory, defaultSidecarMemory)
		cpuReq := minQuantity(sidecarReqCPU, cpuLim)
		memReq := minQuantity(sidecarReqMemory, memLim)
		c := corev1.Container{
			Name:          sc.Name,
			Image:         sc.Image,
			Command:       containerCommand(strings.Join(sc.Command, "\n")),
			RestartPolicy: &always,
			Env:           mergeEnv(baseEnv, sc.Env),
			EnvFrom:       sc.EnvFrom,
			Ports:         renderContainerPorts(sc.Ports),
			VolumeMounts:  mounts,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    cpuReq,
					corev1.ResourceMemory: memReq,
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    cpuLim,
					corev1.ResourceMemory: memLim,
				},
			},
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
		c := corev1.Container{
			Name:         ic.Name,
			Image:        ic.Image,
			Command:      containerCommand(strings.Join(ic.Command, "\n")),
			Env:          mergeEnv(baseEnv, ic.Env),
			EnvFrom:      ic.EnvFrom,
			VolumeMounts: mounts,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    initReqCPU.DeepCopy(),
					corev1.ResourceMemory: initReqMemory.DeepCopy(),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    initLimCPU.DeepCopy(),
					corev1.ResourceMemory: initLimMemory.DeepCopy(),
				},
			},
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
	rr resolvedRole,
	allRoles []resolvedRole,
	totalWorkers int32,
	opts Options,
) []corev1.EnvVar {
	roundName := Names(task.Name, r)
	leaderRole := allRoles[0].name
	leaderAddr := RoleHostAddr(roundName, leaderRole, 0)
	masterPort := MasterPort(&task.Spec, opts)

	nproc := rr.resources.EffectiveGPUsPerWorker()
	if rr.flavor != nil {
		nproc = rr.flavor.GPUs
	}
	if nproc <= 0 {
		nproc = 1
	}

	replicasStr := strconv.Itoa(int(rr.replicas))
	roleLeaderAddr := RoleHostAddr(roundName, rr.name, 0)
	env := make([]corev1.EnvVar, 0, 23+len(allRoles)*2)
	env = append(env,
		corev1.EnvVar{Name: "TASK_ID", Value: task.Name},
		corev1.EnvVar{Name: "RUN_ID", Value: strconv.Itoa(int(r.RunID))},
		corev1.EnvVar{Name: "RESTART_COUNT", Value: strconv.Itoa(int(r.RestartCount))},
		corev1.EnvVar{Name: "NNODES", Value: replicasStr},
		corev1.EnvVar{Name: "MASTER_ADDR", Value: leaderAddr},
		corev1.EnvVar{Name: "MASTER_PORT", Value: masterPort},
		corev1.EnvVar{Name: "NODE_RANK", ValueFrom: jobCompletionIndexEnvSource()},
		corev1.EnvVar{Name: "PET_NNODES", Value: replicasStr},
		corev1.EnvVar{Name: "PET_NODE_RANK", ValueFrom: jobCompletionIndexEnvSource()},
		corev1.EnvVar{Name: "PET_MASTER_ADDR", Value: leaderAddr},
		corev1.EnvVar{Name: "PET_MASTER_PORT", Value: masterPort},
		corev1.EnvVar{Name: "PET_NPROC_PER_NODE", Value: strconv.Itoa(int(nproc))},
		corev1.EnvVar{Name: "ROLE_NAME", Value: rr.name},
		corev1.EnvVar{Name: "ROLE_INDEX", ValueFrom: jobCompletionIndexEnvSource()},
		corev1.EnvVar{Name: "ROLE_REPLICAS", Value: replicasStr},
		corev1.EnvVar{Name: "ROLE_LEADER_ADDR", Value: roleLeaderAddr},
		corev1.EnvVar{Name: "TOTAL_WORKERS", Value: strconv.Itoa(int(totalWorkers))},
		corev1.EnvVar{Name: "LEADER_ADDR", Value: leaderAddr},
		corev1.EnvVar{Name: "JOBSET_DNS_SUBDOMAIN", Value: roundName},
	)

	switch inferAcceleratorVendor(rr.flavor, opts) {
	case "ascend":
		env = append(env,
			corev1.EnvVar{Name: "HCCL_CONNECT_TIMEOUT", Value: "1800"},
			corev1.EnvVar{Name: "HCCL_EXEC_TIMEOUT", Value: "1800"},
		)
	case "amd":
		env = append(env,
			corev1.EnvVar{Name: "TORCH_NCCL_ASYNC_ERROR_HANDLING", Value: "1"},
			corev1.EnvVar{Name: "NCCL_ASYNC_ERROR_HANDLING", Value: "1"},
		)
	default:
		env = append(env, corev1.EnvVar{Name: "TORCH_NCCL_ASYNC_ERROR_HANDLING", Value: "1"})
	}

	if rr.flavor != nil && rr.flavor.RDMA != nil && len(rr.flavor.RDMA.Env) > 0 {
		for _, k := range slices.Sorted(maps.Keys(rr.flavor.RDMA.Env)) {
			if naming.IsReservedEnv(k) {
				continue
			}
			env = append(env, corev1.EnvVar{Name: k, Value: rr.flavor.RDMA.Env[k]})
		}
	}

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
	return env
}

func inferAcceleratorVendor(flavor *FlavorShape, opts Options) string {
	if flavor != nil && flavor.AcceleratorVendor != "" {
		return flavor.AcceleratorVendor
	}
	res := strings.ToLower(string(effectiveGPUResourceName(flavor, opts)))
	switch {
	case strings.Contains(res, "ascend") || strings.Contains(res, "huawei"):
		return "ascend"
	case strings.Contains(res, "amd"):
		return "amd"
	case strings.Contains(res, "kunlun") || strings.Contains(res, "baidu"):
		return "kunlun"
	default:
		return "nvidia"
	}
}

func workerSecurityContext(opts Options, rdmaOn bool) *corev1.SecurityContext {
	secCtx := &corev1.SecurityContext{
		Privileged: new(false),
	}
	if !opts.RelaxedWorkerSecurity {
		secCtx.AllowPrivilegeEscalation = new(false)
		caps := &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}
		if rdmaOn && !opts.DisallowRDMAIPCLock {
			caps.Add = []corev1.Capability{"IPC_LOCK"}
		}
		secCtx.Capabilities = caps
	}
	return secCtx
}

func mergeEnv(base, user []corev1.EnvVar) []corev1.EnvVar {
	out := make([]corev1.EnvVar, len(base), len(base)+len(user))
	copy(out, base)
	if len(user) == 0 {
		return out
	}
	indexByName := make(map[string]int, len(out))
	for i := range out {
		indexByName[out[i].Name] = i
	}
	for _, e := range user {
		if naming.IsReservedEnv(e.Name) {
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

func minQuantity(a, b resource.Quantity) resource.Quantity {
	if a.Cmp(b) <= 0 {
		return a.DeepCopy()
	}
	return b.DeepCopy()
}
