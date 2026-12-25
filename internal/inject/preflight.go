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
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/scclabs/training/internal/runtimehelper"
)

const (
	// DefaultPreflightTimeoutSeconds is the default per-pod in-place preflight deadline.
	DefaultPreflightTimeoutSeconds int32 = 180
	preflightRunSubcmd                   = "preflight-run"
)

// WrapCommandWithPreflight wraps an explicit exec argv command with training-runtime preflight-run
// (and optional in-container pure-Go sshd).
func WrapCommandWithPreflight(
	command, args []string,
	sshd *BuiltinSSHDArgs,
) ([]string, []string) {
	prefix := make([]string, 0, 14+len(command))
	prefix = append(prefix,
		runtimehelper.RuntimeBinaryPath,
		preflightRunSubcmd,
		"--config", runtimehelper.PreflightConfigPath,
	)
	if sshd != nil {
		prefix = append(prefix,
			"--with-sshd",
			"--port", strconv.Itoa(int(sshd.effectivePort())),
			"--authorized-keys", sshd.AuthorizedKeysPath,
			"--bin-dir", sshd.effectiveBinDir(),
			"--host-key", sshd.HostKeyPath,
		)
	}
	prefix = append(prefix, "--")
	prefix = append(prefix, command...)
	return prefix, args
}

// BuildPreflightStartupProbeFromExisting constructs a StartupProbe that gates on
// runtimehelper.PreflightPassedPath while preserving any existing TCP/HTTP/Exec StartupProbe
// and optional in-container SSH port check.
func BuildPreflightStartupProbeFromExisting(
	pf *runtimehelper.PreflightBootstrap,
	existing *corev1.Probe,
	sshdPort int32,
) *corev1.Probe {
	return BuildPreflightStartupProbeForContainer(pf, existing, sshdPort, nil)
}

// BuildPreflightStartupProbeForContainer constructs a preflight-gated StartupProbe while
// resolving named TCP/HTTP ports against containerPorts and normalizing relative HTTPGet paths.
func BuildPreflightStartupProbeForContainer(
	pf *runtimehelper.PreflightBootstrap,
	existing *corev1.Probe,
	sshdPort int32,
	containerPorts []corev1.ContainerPort,
) *corev1.Probe {
	return BuildStartupProbeForContainerWithOptions(pf, existing, sshdPort, containerPorts, false)
}

// BuildStartupProbeForContainerWithOptions constructs a composite zero-shell StartupProbe
// (optional preflight pass marker + optional debug-hold short-circuit + TCP/HTTP/Exec readiness).
func BuildStartupProbeForContainerWithOptions(
	pf *runtimehelper.PreflightBootstrap,
	existing *corev1.Probe,
	sshdPort int32,
	containerPorts []corev1.ContainerPort,
	debugHold bool,
) *corev1.Probe {
	cmd := []string{
		runtimehelper.RuntimeBinaryPath,
		"probe",
	}
	if pf != nil {
		cmd = append(cmd, "--require-file", runtimehelper.PreflightPassedPath)
	}
	if debugHold {
		cmd = append(cmd, "--pass-if-file", DebugHoldFlagPath)
	}

	var tcpPorts []string
	if sshdPort > 0 {
		tcpPorts = append(tcpPorts, strconv.Itoa(int(sshdPort)))
	}
	if existing != nil && existing.TCPSocket != nil {
		if resolved := resolveProbePort(existing.TCPSocket.Port, containerPorts); resolved > 0 {
			p := strconv.Itoa(int(resolved))
			if !slices.Contains(tcpPorts, p) {
				tcpPorts = append(tcpPorts, p)
			}
		}
	}
	if len(tcpPorts) > 0 {
		cmd = append(cmd, "--tcp-ports", strings.Join(tcpPorts, ","))
	}

	if existing != nil && existing.HTTPGet != nil {
		if resolved := resolveProbePort(existing.HTTPGet.Port, containerPorts); resolved > 0 {
			scheme := "http"
			if existing.HTTPGet.Scheme == corev1.URISchemeHTTPS {
				scheme = "https"
			}
			p := existing.HTTPGet.Path
			if p == "" {
				p = "/"
			} else if !strings.HasPrefix(p, "/") {
				p = "/" + p
			}
			cmd = append(cmd, "--http-url", fmt.Sprintf("%s://127.0.0.1:%d%s", scheme, resolved, p))
		}
	}

	period := int32(2)
	timeout := int32(5)
	initialDelay := int32(0)
	baseThreshold := int32(30)
	if existing != nil {
		initialDelay = max(existing.InitialDelaySeconds, 0)
		if existing.PeriodSeconds > 0 {
			period = existing.PeriodSeconds
		}
		if existing.TimeoutSeconds > 0 {
			timeout = existing.TimeoutSeconds
		}
		if existing.FailureThreshold > 0 {
			baseThreshold = existing.FailureThreshold
		}
	}
	cmd = append(cmd, "--timeout-seconds", strconv.Itoa(int(max(timeout-1, 1))))

	if existing != nil && existing.Exec != nil && len(existing.Exec.Command) > 0 {
		cmd = append(cmd, "--")
		cmd = append(cmd, existing.Exec.Command...)
	}

	pfBudget := int32(0)
	if pf != nil {
		pfBudget = DefaultPreflightTimeoutSeconds
		if pf.TimeoutSeconds > 0 {
			pfBudget = pf.TimeoutSeconds
		}
	}
	readyWindow := int32(0)
	if existing != nil {
		readyWindow = initialDelay + period*baseThreshold
	}
	totalWindow := pfBudget + readyWindow
	if pf != nil {
		totalWindow += 30
	}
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

func resolveProbePort(port intstr.IntOrString, containerPorts []corev1.ContainerPort) int32 {
	if port.Type == intstr.Int {
		return port.IntVal
	}
	if port.StrVal == "" {
		return 0
	}
	for _, cp := range containerPorts {
		if cp.Name == port.StrVal && cp.ContainerPort > 0 {
			return cp.ContainerPort
		}
	}
	return 0
}

// CollectPVCStorageTargets discovers PVC-backed mount paths on container from podSpec.Volumes
// for built-in storage preflight verification on arbitrary Kubernetes pods.
func CollectPVCStorageTargets(
	podSpec *corev1.PodSpec,
	container *corev1.Container,
) []runtimehelper.PreflightStorageTarget {
	if podSpec == nil || container == nil {
		return nil
	}
	pvcReadOnly := make(map[string]bool, len(podSpec.Volumes))
	for i := range podSpec.Volumes {
		v := &podSpec.Volumes[i]
		if v.PersistentVolumeClaim != nil {
			pvcReadOnly[v.Name] = v.PersistentVolumeClaim.ReadOnly
		}
	}
	if len(pvcReadOnly) == 0 {
		return nil
	}
	var targets []runtimehelper.PreflightStorageTarget
	seen := make(map[string]struct{}, len(container.VolumeMounts))
	for _, vm := range container.VolumeMounts {
		volRO, isPVC := pvcReadOnly[vm.Name]
		if !isPVC || vm.MountPath == "" {
			continue
		}
		clean := path.Clean(vm.MountPath)
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		targets = append(targets, runtimehelper.PreflightStorageTarget{
			Path:     clean,
			ReadOnly: vm.ReadOnly || volRO,
		})
	}
	return targets
}
