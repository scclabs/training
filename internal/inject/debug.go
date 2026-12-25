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

// Package inject provides framework-agnostic PodSpec and JobSet runtime
// injection primitives (in-place preflight, pure-Go SSH/hostfile, hold-on-failure
// debug wrappers, JobSet FailurePolicy, and write-only auto SSH Secrets) shared
// between TrainTask rendering and the open-source workload Enhancer.
package inject

import (
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

const (
	posixShell = "/bin/sh"

	// DebugHoldFlagPath is touched inside a worker container while holding on failure.
	DebugHoldFlagPath = "/tmp/.training-debug-holding"

	// DebugReleaseFlagPath ends an active hold-on-failure loop early when touched.
	DebugReleaseFlagPath = "/tmp/.training-debug-release"

	// DebugHoldAnnotation marks pods rendered with the debug hold-on-failure wrapper.
	DebugHoldAnnotation = "training.scclabs.dev/debug-hold"
)

func debugRetainScriptBody(retainSec int64, scriptVar string) string {
	return fmt.Sprintf(
		`rm -f %s %s; `+
			`if command -v bash >/dev/null 2>&1; then bash -c %s & else sh -c %s & fi; `+
			`pid=$!; sig=""; `+
			`trap 'sig=TERM; kill -TERM "$pid" 2>/dev/null || true' TERM; `+
			`trap 'sig=INT; kill -INT "$pid" 2>/dev/null || true' INT; `+
			`while true; do wait "$pid"; rc=$?; `+
			`if [ -n "$sig" ] && kill -0 "$pid" 2>/dev/null; then continue; fi; `+
			`break; done; `+
			`if [ "$rc" -ne 0 ] && [ -z "$sig" ]; then `+
			`if printf '%%d\n' "$rc" > %s 2>/dev/null; then `+
			`echo "[training-debug] command exited with code $rc; retaining container for %ds (touch %s to release early)" >&2; `+
			`trap 'exit "$rc"' TERM INT; `+
			`rem=%d; `+
			`while [ "$rem" -gt 0 ] && [ ! -f %s ]; do sleep 2; rem=$((rem - 2)); done; `+
			`else echo "[training-debug] cannot write %s (read-only /tmp); skipping debug hold" >&2; fi; `+
			`fi; `+
			`exit "$rc"`,
		DebugHoldFlagPath, DebugReleaseFlagPath,
		scriptVar, scriptVar,
		DebugHoldFlagPath,
		retainSec, DebugReleaseFlagPath,
		retainSec, DebugReleaseFlagPath,
		DebugHoldFlagPath,
	)
}

// DebugRetainScriptCommand wraps a POSIX shell script to hold the container alive on non-zero exit.
func DebugRetainScriptCommand(script string, retainSec int64) []string {
	return []string{posixShell, "-c", debugRetainScriptBody(retainSec, `"$0"`), script}
}

// DebugRetainArgvCommand wraps an explicit exec argv command to hold the container alive on non-zero exit.
func DebugRetainArgvCommand(cmd, args []string, retainSec int64) ([]string, []string) {
	body := fmt.Sprintf(
		`rm -f %s %s; `+
			`"$@" & `+
			`pid=$!; sig=""; `+
			`trap 'sig=TERM; kill -TERM "$pid" 2>/dev/null || true' TERM; `+
			`trap 'sig=INT; kill -INT "$pid" 2>/dev/null || true' INT; `+
			`while true; do wait "$pid"; rc=$?; `+
			`if [ -n "$sig" ] && kill -0 "$pid" 2>/dev/null; then continue; fi; `+
			`break; done; `+
			`if [ "$rc" -ne 0 ] && [ -z "$sig" ]; then `+
			`if printf '%%d\n' "$rc" > %s 2>/dev/null; then `+
			`echo "[training-debug] command exited with code $rc; retaining container for %ds (touch %s to release early)" >&2; `+
			`trap 'exit "$rc"' TERM INT; `+
			`rem=%d; `+
			`while [ "$rem" -gt 0 ] && [ ! -f %s ]; do sleep 2; rem=$((rem - 2)); done; `+
			`else echo "[training-debug] cannot write %s (read-only /tmp); skipping debug hold" >&2; fi; `+
			`fi; `+
			`exit "$rc"`,
		DebugHoldFlagPath, DebugReleaseFlagPath,
		DebugHoldFlagPath,
		retainSec, DebugReleaseFlagPath,
		retainSec, DebugReleaseFlagPath,
		DebugHoldFlagPath,
	)
	wrappedArgs := make([]string, 0, 1+len(cmd)+len(args))
	wrappedArgs = append(wrappedArgs, "_")
	wrappedArgs = append(wrappedArgs, cmd...)
	wrappedArgs = append(wrappedArgs, args...)
	return []string{posixShell, "-c", body}, wrappedArgs
}

// DebugHoldReadinessProbe returns the readinessProbe orthogonal to StartupProbe that flips
// Ready=False when the debug hold wrapper enters hold-on-failure mode.
func DebugHoldReadinessProbe() *corev1.Probe {
	return &corev1.Probe{
		Exec: &corev1.ExecAction{
			Command: []string{posixShell, "-c", "test ! -f " + DebugHoldFlagPath},
		},
		InitialDelaySeconds: 1,
		PeriodSeconds:       2,
		FailureThreshold:    1,
	}
}

// WrapContainerWithDebugHold wraps c.Command/c.Args in place for hold-on-failure inspection
// and configures an orthogonal readinessProbe (if none is set). Returns false when c.Command is
// empty (implicit image ENTRYPOINT) so args-only containers are never broken.
func WrapContainerWithDebugHold(c *corev1.Container, retainSec int64) bool {
	if c == nil || retainSec <= 0 || len(c.Command) == 0 {
		return false
	}
	if len(c.Command) >= 3 && c.Command[0] == posixShell && c.Command[1] == "-c" &&
		strings.Contains(c.Command[2], DebugHoldFlagPath) {
		return false
	}
	c.Command, c.Args = DebugRetainArgvCommand(c.Command, c.Args, retainSec)
	if c.ReadinessProbe == nil {
		c.ReadinessProbe = DebugHoldReadinessProbe()
	}
	return true
}
