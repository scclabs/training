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
)

func rolePodSpec(
	task *trainingv1alpha1.TrainTask,
	r Round,
	rr resolvedRole,
	allRoles []resolvedRole,
	totalWorkers int32,
	opts Options,
) corev1.PodSpec {
	spec := &task.Spec
	cpu := parseQuantity(rr.resources.CPU, "8")
	memory := parseQuantity(rr.resources.Memory, "32Gi")

	limits := corev1.ResourceList{
		corev1.ResourceCPU:    cpu.DeepCopy(),
		corev1.ResourceMemory: memory.DeepCopy(),
	}
	requests := corev1.ResourceList{
		corev1.ResourceCPU:    cpu.DeepCopy(),
		corev1.ResourceMemory: memory.DeepCopy(),
	}
	gpuKey := effectiveGPUResourceName(rr.flavor, opts)
	if g := rr.resources.GPUsPerWorker; g > 0 {
		gpu := *resource.NewQuantity(int64(g), resource.DecimalSI)
		limits[gpuKey] = gpu
		requests[gpuKey] = gpu.DeepCopy()
	}
	ephRaw := rr.resources.EphemeralStorage
	if ephRaw == "" && rr.flavor != nil {
		ephRaw = rr.flavor.EphemeralStorage
	}
	if ephRaw != "" {
		if qty, err := resource.ParseQuantity(ephRaw); err == nil && qty.Sign() > 0 {
			limits[corev1.ResourceEphemeralStorage] = qty
			requests[corev1.ResourceEphemeralStorage] = qty.DeepCopy()
		}
	}
	rdmaOn := rdmaEnabledFor(rr.rdma, rr.flavor, totalWorkers, rr.resources.GPUsPerWorker)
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

	volumes := []corev1.Volume{sharedMemoryVolume(memory, opts.SharedMemoryRatio)}
	mounts := []corev1.VolumeMount{{
		Name:      SharedMemoryVolumeName,
		MountPath: naming.PlatformShmPath,
	}}
	volumes, mounts = appendStorage(volumes, mounts, spec.SharedStorage, "shared")
	volumes, mounts = appendDatasetMounts(volumes, mounts, spec.DatasetMounts, "dataset", opts)
	volumes, mounts = appendConfigMounts(volumes, mounts, spec.ConfigMounts, "cfg")
	volumes, mounts = appendScratchMounts(volumes, mounts, spec.ScratchMounts, "scratch")

	baseEnv := rolePlatformEnv(task, r, rr, allRoles, totalWorkers, opts)
	env := mergeEnv(baseEnv, rr.env)

	pfPlan := buildPreflightPlan(spec, rr, rdmaOn, opts)
	command, readinessProbe := buildMainContainerCommand(spec, rr.command, pfPlan)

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
		EnvFrom:                  spec.EnvFrom,
		Ports:                    renderContainerPorts(rr.ports),
		Resources:                corev1.ResourceRequirements{Limits: limits, Requests: requests},
		VolumeMounts:             mounts,
		ReadinessProbe:           readinessProbe,
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          workerSecurityContext(opts, rdmaOn),
	}
	if spec.WorkingDir != "" {
		container.WorkingDir = spec.WorkingDir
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

	var initContainers []corev1.Container
	if pf := renderPreflightContainer(spec, rr, pfPlan, limits, mounts, env, opts); pf != nil {
		initContainers = append(initContainers, *pf)
	}
	initContainers = append(initContainers, renderInitContainers(spec, mounts, baseEnv, opts)...)
	initContainers = append(initContainers, renderSidecars(spec, rr.isLeader, mounts, baseEnv, opts)...)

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
	pfPlan *preflightPlan,
) ([]string, *corev1.Probe) {
	script := strings.Join(cmdLines, "\n")
	var retainSec int64
	var readinessProbe *corev1.Probe
	if spec.Debug != nil && spec.Debug.RetainOnFailureSeconds > 0 {
		retainSec = spec.Debug.RetainOnFailureSeconds
		readinessProbe = &corev1.Probe{
			Exec: &corev1.ExecAction{
				Command: []string{posixShell, "-c", "test ! -f " + DebugHoldFlagPath},
			},
			InitialDelaySeconds: 1,
			PeriodSeconds:       2,
			FailureThreshold:    1,
		}
	}
	switch {
	case pfPlan != nil && pfPlan.inMainWorkload:
		return mainPreflightCommand(pfPlan, script, retainSec), readinessProbe
	case retainSec > 0:
		return debugRetainCommand(script, retainSec), readinessProbe
	default:
		return containerCommand(script), readinessProbe
	}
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
	isLeader bool,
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
		if sc.LeaderOnly && !isLeader {
			continue
		}
		cpuLim := parseQuantity(sc.CPU, "1")
		memLim := parseQuantity(sc.Memory, "2Gi")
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
					corev1.ResourceCPU:    resource.MustParse("100m"),
					corev1.ResourceMemory: resource.MustParse("256Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    cpuLim,
					corev1.ResourceMemory: memLim,
				},
			},
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			SecurityContext:          workerSecurityContext(opts, false),
		}
		if spec.WorkingDir != "" {
			c.WorkingDir = spec.WorkingDir
		}
		out = append(out, c)
	}
	return out
}

func renderInitContainers(
	spec *trainingv1alpha1.TrainTaskSpec,
	mounts []corev1.VolumeMount,
	baseEnv []corev1.EnvVar,
	opts Options,
) []corev1.Container {
	if len(spec.InitContainers) == 0 {
		return nil
	}
	initCPU := resource.MustParse("2")
	initMem := resource.MustParse("4Gi")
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
					corev1.ResourceCPU:    resource.MustParse("250m"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    initCPU.DeepCopy(),
					corev1.ResourceMemory: initMem.DeepCopy(),
				},
			},
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			SecurityContext:          workerSecurityContext(opts, false),
		}
		if spec.WorkingDir != "" {
			c.WorkingDir = spec.WorkingDir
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

	indexField := &corev1.EnvVarSource{
		FieldRef: &corev1.ObjectFieldSelector{
			APIVersion: "v1",
			FieldPath:  "metadata.annotations['batch.kubernetes.io/job-completion-index']",
		},
	}

	env := []corev1.EnvVar{
		{Name: "TASK_ID", Value: task.Name},
		{Name: "RUN_ID", Value: strconv.Itoa(int(r.RunID))},
		{Name: "RESTART_COUNT", Value: strconv.Itoa(int(r.RestartCount))},
		{Name: "NNODES", Value: strconv.Itoa(int(rr.replicas))},
		{Name: "MASTER_ADDR", Value: leaderAddr},
		{Name: "MASTER_PORT", Value: masterPort},
		{Name: "NODE_RANK", ValueFrom: indexField.DeepCopy()},
		{Name: "ROLE_NAME", Value: rr.name},
		{Name: "ROLE_INDEX", ValueFrom: indexField.DeepCopy()},
		{Name: "ROLE_REPLICAS", Value: strconv.Itoa(int(rr.replicas))},
		{Name: "TOTAL_WORKERS", Value: strconv.Itoa(int(totalWorkers))},
		{Name: "LEADER_ADDR", Value: leaderAddr},
	}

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

	switch task.Spec.EffectiveFramework() {
	case trainingv1alpha1.FrameworkRay:
		rayRole := "worker"
		if rr.isLeader {
			rayRole = "head"
		}
		env = append(env,
			corev1.EnvVar{Name: "RAY_HEAD_ADDR", Value: leaderAddr + ":6379"},
			corev1.EnvVar{Name: "RAY_ROLE", Value: rayRole},
		)
	case trainingv1alpha1.FrameworkMPI:
		hosts := make([]string, 0, totalWorkers)
		for _, peer := range allRoles {
			for idx := range peer.replicas {
				hosts = append(hosts, RoleHostAddr(roundName, peer.name, idx))
			}
		}
		env = append(env,
			corev1.EnvVar{Name: "MPI_MASTER_ADDR", Value: leaderAddr},
			corev1.EnvVar{Name: "MPI_WORLD_SIZE", Value: strconv.Itoa(int(totalWorkers))},
			corev1.EnvVar{Name: "MPI_HOSTLIST", Value: strings.Join(hosts, ",")},
		)
	}

	if el := task.Spec.Elastic; el != nil {
		env = append(env,
			corev1.EnvVar{Name: "RDZV_BACKEND", Value: "c10d"},
			corev1.EnvVar{Name: "RDZV_ENDPOINT", Value: leaderAddr + ":" + masterPort},
			corev1.EnvVar{Name: "MIN_WORKERS", Value: strconv.Itoa(int(el.MinWorkers))},
			corev1.EnvVar{Name: "MAX_WORKERS", Value: strconv.Itoa(int(el.MaxWorkers))},
		)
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
