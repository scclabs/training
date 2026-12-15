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
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/naming"
)

func debugRetainCommand(script string, retainSec int64) []string {
	wrapper := fmt.Sprintf(
		`rm -f %s %s; `+
			`if command -v bash >/dev/null 2>&1; then bash -lc "$0" & else sh -c "$0" & fi; `+
			`pid=$!; sig=""; `+
			`trap 'sig=TERM; kill -TERM "$pid" 2>/dev/null || true' TERM; `+
			`trap 'sig=INT; kill -INT "$pid" 2>/dev/null || true' INT; `+
			`while true; do wait "$pid"; rc=$?; `+
			`if [ -n "$sig" ] && kill -0 "$pid" 2>/dev/null; then continue; fi; `+
			`break; done; `+
			`if [ "$rc" -ne 0 ] && [ -z "$sig" ]; then `+
			`printf '%%d\n' "$rc" > %s; `+
			`echo "[trainjob-debug] command exited with code $rc; retaining container for %ds (touch %s to release early)" >&2; `+
			`trap 'exit "$rc"' TERM INT; `+
			`rem=%d; `+
			`while [ "$rem" -gt 0 ] && [ ! -f %s ]; do sleep 2; rem=$((rem - 2)); done; `+
			`fi; `+
			`exit "$rc"`,
		DebugHoldFlagPath, DebugReleaseFlagPath,
		DebugHoldFlagPath,
		retainSec, DebugReleaseFlagPath,
		retainSec, DebugReleaseFlagPath,
	)
	return []string{posixShell, "-c", wrapper, script}
}

func renderPreflightContainer(
	spec *trainjobv1alpha1.TrainTaskSpec,
	rr resolvedRole,
	workerLimits corev1.ResourceList,
	rdmaOn bool,
	mounts []corev1.VolumeMount,
	env []corev1.EnvVar,
	opts Options,
) *corev1.Container {
	pf := spec.PreflightCheck
	if pf == nil || !pf.Enabled {
		return nil
	}
	checkGPU := rr.resources.GPUsPerWorker > 0
	if pf.CheckGPU != nil {
		checkGPU = *pf.CheckGPU
	}
	checkRDMA := rdmaOn
	if pf.CheckRDMA != nil {
		checkRDMA = *pf.CheckRDMA
	}
	checkStorage := len(spec.SharedStorage) > 0 || spec.Checkpoint != nil
	if pf.CheckStorage != nil {
		checkStorage = *pf.CheckStorage
	}

	var lines []string
	lines = append(lines, "set -eu")
	if checkStorage {
		for _, s := range spec.SharedStorage {
			p := path.Clean(s.MountPath)
			qp := naming.ShellSingleQuote(p)
			lines = append(lines, fmt.Sprintf(
				`test -d %s || { printf 'preflight: missing storage path %%s\n' %s >&2; exit 1; }`,
				qp, qp,
			))
			if !s.ReadOnly {
				probe := naming.ShellSingleQuote(p + "/.trainjob-preflight")
				lines = append(lines, fmt.Sprintf(
					`touch %s.$$ && rm -f %s.$$ || { printf 'preflight: storage path %%s not writable\n' %s >&2; exit 1; }`,
					probe, probe, qp,
				))
			}
		}
		if spec.Checkpoint != nil && spec.Checkpoint.Dir != "" {
			qdir := naming.ShellSingleQuote(path.Clean(spec.Checkpoint.Dir))
			lines = append(lines, fmt.Sprintf(
				`mkdir -p %s || { printf 'preflight: checkpoint dir %%s not writable\n' %s >&2; exit 1; }`,
				qdir, qdir,
			))
		}
	}
	if checkGPU && rr.resources.GPUsPerWorker > 0 {
		want := rr.resources.GPUsPerWorker
		lines = append(lines, fmt.Sprintf(
			`if command -v nvidia-smi >/dev/null 2>&1; then `+
				`cnt=$(nvidia-smi -L 2>/dev/null | wc -l | tr -d ' '); `+
				`[ "$cnt" -ge %d ] || { echo "preflight: expected >=%d GPUs, nvidia-smi found $cnt" >&2; exit 1; }; `+
				`elif command -v rocm-smi >/dev/null 2>&1; then `+
				`rocm-smi --showid >/dev/null 2>&1 || { echo "preflight: rocm-smi check failed" >&2; exit 1; }; `+
				`elif command -v npu-smi >/dev/null 2>&1; then `+
				`npu-smi info >/dev/null 2>&1 || { echo "preflight: npu-smi check failed" >&2; exit 1; }; `+
				`elif [ ! -e /dev/nvidia0 ] && [ ! -e /dev/kfd ] && [ ! -e /dev/davinci0 ]; then `+
				`echo "preflight: no accelerator device found" >&2; exit 1; fi`,
			want, want,
		))
	}
	if checkRDMA {
		lines = append(lines, `if [ ! -d /sys/class/infiniband ] || [ -z "$(ls -A /sys/class/infiniband 2>/dev/null)" ]; then echo "preflight: no RDMA devices in /sys/class/infiniband" >&2; exit 1; fi`)
	}
	hasCustom := strings.TrimSpace(pf.CustomCommand) != ""
	if hasCustom {
		lines = append(lines, pf.CustomCommand)
	}
	lines = append(lines, `echo "preflight: ok"`)

	timeoutSec := pf.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = DefaultPreflightTimeoutSeconds
	}
	rawScript := strings.Join(lines, "\n")
	wrapped := fmt.Sprintf(`if command -v timeout >/dev/null 2>&1; then exec timeout %d /bin/sh -c "$0"; else exec /bin/sh -c "$0"; fi`, timeoutSec)

	pfLimits := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("2"),
		corev1.ResourceMemory: resource.MustParse("2Gi"),
	}
	pfRequests := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("250m"),
		corev1.ResourceMemory: resource.MustParse("512Mi"),
	}
	gpuKey := effectiveGPUResourceName(rr.flavor, opts)
	if checkGPU {
		if qty, ok := workerLimits[gpuKey]; ok {
			pfLimits[gpuKey] = qty.DeepCopy()
			pfRequests[gpuKey] = qty.DeepCopy()
		}
	}
	if checkRDMA {
		for k, qty := range workerLimits {
			if k == corev1.ResourceCPU || k == corev1.ResourceMemory ||
				k == corev1.ResourceEphemeralStorage || k == gpuKey {
				continue
			}
			pfLimits[k] = qty.DeepCopy()
			pfRequests[k] = qty.DeepCopy()
		}
	}

	// Only expose business Secrets via EnvFrom to preflight when a custom user probe requires them.
	var envFrom []corev1.EnvFromSource
	if hasCustom {
		envFrom = spec.EnvFrom
	}

	return &corev1.Container{
		Name:                     PreflightContainerName,
		Image:                    rr.image,
		Command:                  []string{posixShell, "-c", wrapped, rawScript},
		Env:                      env,
		EnvFrom:                  envFrom,
		VolumeMounts:             mounts,
		Resources:                corev1.ResourceRequirements{Requests: pfRequests, Limits: pfLimits},
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          workerSecurityContext(opts, checkRDMA),
	}
}
