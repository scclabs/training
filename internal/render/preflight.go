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
	"path"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/inject"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/validation"
)

const (
	defaultPreflightTimeoutSeconds int32 = inject.DefaultPreflightTimeoutSeconds
	preflightRunSubcmd                   = "preflight-run"
)

// UsesBuiltinRuntime reports whether operator --runtime-image is enabled.
func UsesBuiltinRuntime(opts Options) bool {
	return usesBuiltinRuntime(opts)
}

func effectiveDefaultPreflightTimeout(opts Options) int32 {
	if opts.DefaultPreflightTimeoutSeconds > 0 {
		return opts.DefaultPreflightTimeoutSeconds
	}
	return defaultPreflightTimeoutSeconds
}

func roleHasExplicitExec(spec *trainingv1alpha1.TrainTaskSpec, role *trainingv1alpha1.RoleSpec) bool {
	if role.HasExecutionSpec() {
		return role.Script != "" || len(role.Command) > 0
	}
	return spec.Script != "" || len(spec.Command) > 0
}

func roleUsesGPUOrRDMA(spec *trainingv1alpha1.TrainTaskSpec, role *trainingv1alpha1.RoleSpec, opts Options) bool {
	merged := validation.MergeResourceLists(spec.Resources, role.Resources)
	if ExtractRoleGPUs(merged, opts) > 0 {
		return true
	}
	for k, qty := range merged {
		if qty.Sign() > 0 && validation.IsRDMAResourceName(k, opts.RDMAResourceName) {
			return true
		}
	}
	if role.RDMA != nil {
		return *role.RDMA
	}
	return spec.RDMA != nil && *spec.RDMA
}

// RoleHasPreflight reports whether in-place preflight is active on role.
func RoleHasPreflight(spec *trainingv1alpha1.TrainTaskSpec, role *trainingv1alpha1.RoleSpec, opts Options) bool {
	if spec == nil || role == nil || !usesBuiltinRuntime(opts) || !roleHasExplicitExec(spec, role) {
		return false
	}
	if pf := spec.Preflight; pf != nil {
		if pf.Disabled {
			return false
		}
		return validation.PreflightChecksApplyToRole(pf, role.Name) ||
			validation.PreflightCommandAppliesToRole(pf, role.Name)
	}
	return opts.DefaultPreflightMinReplicas > 0 &&
		max(role.Replicas, 1) >= opts.DefaultPreflightMinReplicas &&
		roleUsesGPUOrRDMA(spec, role, opts)
}

// TaskHasPreflight reports whether any role in spec runs in-place preflight.
func TaskHasPreflight(spec *trainingv1alpha1.TrainTaskSpec, opts Options) bool {
	if spec == nil {
		return false
	}
	for i := range spec.Roles {
		if RoleHasPreflight(spec, &spec.Roles[i], opts) {
			return true
		}
	}
	return false
}

// RolePreflightTimeoutSeconds returns the effective preflight timeout for role, or 0 if inactive.
func RolePreflightTimeoutSeconds(spec *trainingv1alpha1.TrainTaskSpec, role *trainingv1alpha1.RoleSpec, opts Options) int32 {
	if !RoleHasPreflight(spec, role, opts) {
		return 0
	}
	if spec.Preflight != nil {
		return spec.Preflight.EffectiveTimeoutSeconds(effectiveDefaultPreflightTimeout(opts))
	}
	return effectiveDefaultPreflightTimeout(opts)
}

func resolveRolePreflight(
	spec *trainingv1alpha1.TrainTaskSpec,
	rr resolvedRole,
	finalRes corev1.ResourceList,
	rdmaOn bool,
	opts Options,
) *runtimehelper.PreflightBootstrap {
	if !usesBuiltinRuntime(opts) || (rr.script == "" && len(rr.command) == 0) {
		return nil
	}

	pf := spec.Preflight
	if pf != nil && pf.Disabled {
		return nil
	}

	gpus := ExtractRoleGPUs(finalRes, opts)
	storageTargets := collectPreflightStorageTargets(spec, rr.name)

	if pf == nil {
		if opts.DefaultPreflightMinReplicas <= 0 || rr.replicas < opts.DefaultPreflightMinReplicas {
			return nil
		}
		if gpus <= 0 && !rdmaOn {
			return nil
		}
		return &runtimehelper.PreflightBootstrap{
			RoleName:       rr.name,
			TimeoutSeconds: effectiveDefaultPreflightTimeout(opts),
			CheckGPU:       gpus > 0,
			ExpectedGPUs:   gpus,
			CheckRDMA:      rdmaOn,
			CheckStorage:   len(storageTargets) > 0,
			CheckShm:       true,
			StorageTargets: storageTargets,
			ResultFilePath: runtimehelper.PreflightResultPath,
			PassedFilePath: runtimehelper.PreflightPassedPath,
		}
	}

	runBuiltin := validation.PreflightChecksApplyToRole(pf, rr.name)
	runCustom := validation.PreflightCommandAppliesToRole(pf, rr.name)
	if !runBuiltin && !runCustom {
		return nil
	}

	boot := &runtimehelper.PreflightBootstrap{
		RoleName:       rr.name,
		TimeoutSeconds: pf.EffectiveTimeoutSeconds(effectiveDefaultPreflightTimeout(opts)),
		ResultFilePath: runtimehelper.PreflightResultPath,
		PassedFilePath: runtimehelper.PreflightPassedPath,
	}

	if runBuiltin {
		checks := pf.Checks
		checkGPU := gpus > 0
		if checks != nil && checks.GPU != nil {
			checkGPU = *checks.GPU
		}
		checkRDMA := rdmaOn
		if checks != nil {
			if checks.RDMA != nil {
				checkRDMA = *checks.RDMA
			} else if checks.MinRDMAPorts > 0 || checks.MinRDMARateGbps > 0 {
				checkRDMA = true
			}
			boot.MinRDMAPorts = checks.MinRDMAPorts
			boot.MinRDMARateGbps = checks.MinRDMARateGbps
		}
		checkStorage := len(storageTargets) > 0
		if checks != nil && checks.Storage != nil {
			checkStorage = *checks.Storage
		}
		boot.CheckGPU = checkGPU
		if checkGPU {
			boot.ExpectedGPUs = gpus
		}
		boot.CheckRDMA = checkRDMA
		boot.CheckStorage = checkStorage
		if checkStorage {
			boot.StorageTargets = storageTargets
		}
		boot.CheckShm = checkStorage || checks == nil || checks.Storage == nil || *checks.Storage
	}

	if runCustom {
		boot.CustomCommand = slices.Clone(pf.Command)
		boot.CustomArgs = slices.Clone(pf.Args)
		boot.CustomScript = pf.Script
	}

	return boot
}

func collectPreflightStorageTargets(
	spec *trainingv1alpha1.TrainTaskSpec,
	roleName string,
) []runtimehelper.PreflightStorageTarget {
	var targets []runtimehelper.PreflightStorageTarget
	seen := make(map[string]struct{}, len(spec.Volumes)+1)
	for _, v := range spec.Volumes {
		if v.PersistentVolumeClaim == nil {
			continue
		}
		if len(v.Roles) > 0 && !slices.Contains(v.Roles, roleName) {
			continue
		}
		clean := path.Clean(v.MountPath)
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		targets = append(targets, runtimehelper.PreflightStorageTarget{
			Path:     clean,
			ReadOnly: v.ReadOnly || v.PersistentVolumeClaim.ReadOnly,
		})
	}
	if spec.Checkpoint != nil && strings.HasPrefix(spec.Checkpoint.Dir, "/") {
		clean := path.Clean(spec.Checkpoint.Dir)
		coveredByRolePVC := false
		coveredByOtherRolePVC := false
		for _, v := range spec.Volumes {
			if v.PersistentVolumeClaim == nil {
				continue
			}
			mountClean := path.Clean(v.MountPath)
			if clean == mountClean || strings.HasPrefix(clean, mountClean+"/") {
				if len(v.Roles) == 0 || slices.Contains(v.Roles, roleName) {
					coveredByRolePVC = true
				} else {
					coveredByOtherRolePVC = true
				}
			}
		}
		// If a PVC mounted on this role covers checkpoint.dir (e.g. PVC /data and checkpoint.dir
		// /data/exp-1), the PVC root is already verified in targets so non-existent subdirs do not
		// cause false preflight failures; if the PVC is scoped only to other roles, skip this role.
		if !coveredByRolePVC && !coveredByOtherRolePVC {
			if _, dup := seen[clean]; !dup {
				targets = append(targets, runtimehelper.PreflightStorageTarget{
					Path:     clean,
					ReadOnly: false,
				})
			}
		}
	}
	return targets
}

func wrapWithPreflight(
	ssh *trainingv1alpha1.SSHSpec,
	withBuiltinSSHD bool,
	command, args []string,
) ([]string, []string) {
	var sshd *inject.BuiltinSSHDArgs
	if withBuiltinSSHD {
		sshd = &inject.BuiltinSSHDArgs{
			Port:               effectiveSSHPort(ssh),
			AuthorizedKeysPath: runtimeSSHKeysDir + "/" + effectiveSSHAuthorizedKeysFile(ssh),
			HostKeyPath:        runtimeSSHKeysDir + "/" + effectiveSSHHostKeyFile(ssh),
			BinDir:             runtimehelper.RuntimeBinDir,
		}
	}
	return inject.WrapCommandWithPreflight(command, args, sshd)
}

func buildPreflightStartupProbe(
	pf *runtimehelper.PreflightBootstrap,
	rc *trainingv1alpha1.ReadyCheckSpec,
	inContainerSSHD bool,
	ssh *trainingv1alpha1.SSHSpec,
) *corev1.Probe {
	cmd := []string{
		runtimehelper.RuntimeBinaryPath,
		"probe",
		"--require-file", runtimehelper.PreflightPassedPath,
	}

	var tcpPorts []string
	if inContainerSSHD {
		tcpPorts = append(tcpPorts, strconv.Itoa(int(effectiveSSHPort(ssh))))
	}
	if rc != nil && rc.TCPSocket != nil {
		p := strconv.Itoa(int(rc.TCPSocket.Port))
		if !slices.Contains(tcpPorts, p) {
			tcpPorts = append(tcpPorts, p)
		}
	}
	if len(tcpPorts) > 0 {
		cmd = append(cmd, "--tcp-ports", strings.Join(tcpPorts, ","))
	}

	if rc != nil && rc.HTTPGet != nil {
		scheme := "http"
		if rc.HTTPGet.Scheme == corev1.URISchemeHTTPS {
			scheme = "https"
		}
		p := rc.HTTPGet.Path
		if p == "" {
			p = "/"
		} else if !strings.HasPrefix(p, "/") {
			p = "/" + p
		}
		cmd = append(cmd, "--http-url", fmt.Sprintf("%s://127.0.0.1:%d%s", scheme, rc.HTTPGet.Port, p))
	}

	period := int32(2)
	timeout := int32(5)
	initialDelay := int32(0)
	baseThreshold := int32(30)
	if rc != nil {
		initialDelay = max(rc.InitialDelaySeconds, 0)
		if rc.PeriodSeconds > 0 {
			period = rc.PeriodSeconds
		}
		if rc.TimeoutSeconds > 0 {
			timeout = rc.TimeoutSeconds
		}
		if rc.FailureThreshold > 0 {
			baseThreshold = rc.FailureThreshold
		}
	}
	cmd = append(cmd, "--timeout-seconds", strconv.Itoa(int(max(timeout-1, 1))))

	if rc != nil && rc.Exec != nil && len(rc.Exec.Command) > 0 {
		cmd = append(cmd, "--")
		cmd = append(cmd, rc.Exec.Command...)
	}

	// Ensure kubelet's StartupProbe budget covers both the preflight timeout and any readyCheck window
	// so kubelet never SIGKILLs a healthy container before preflight's own timeout fires.
	pfBudget := pf.TimeoutSeconds
	if pfBudget <= 0 {
		pfBudget = defaultPreflightTimeoutSeconds
	}
	readyWindow := int32(0)
	if rc != nil {
		readyWindow = initialDelay + period*baseThreshold
	}
	totalWindow := pfBudget + readyWindow + 30
	requiredThreshold := (totalWindow + period - 1) / period
	failureThreshold := max(baseThreshold, requiredThreshold)

	return &corev1.Probe{
		Exec:                &corev1.ExecAction{Command: cmd},
		InitialDelaySeconds: 0,
		PeriodSeconds:       period,
		TimeoutSeconds:      timeout,
		FailureThreshold:    failureThreshold,
	}
}
