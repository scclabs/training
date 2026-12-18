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

import "fmt"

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
			`printf '%%d\n' "$rc" > %s; `+
			`echo "[training-debug] command exited with code $rc; retaining container for %ds (touch %s to release early)" >&2; `+
			`trap 'exit "$rc"' TERM INT; `+
			`rem=%d; `+
			`while [ "$rem" -gt 0 ] && [ ! -f %s ]; do sleep 2; rem=$((rem - 2)); done; `+
			`fi; `+
			`exit "$rc"`,
		DebugHoldFlagPath, DebugReleaseFlagPath,
		scriptVar, scriptVar,
		DebugHoldFlagPath,
		retainSec, DebugReleaseFlagPath,
		retainSec, DebugReleaseFlagPath,
	)
}

func debugRetainScriptCommand(script string, retainSec int64) []string {
	return []string{posixShell, "-c", debugRetainScriptBody(retainSec, `"$0"`), script}
}

func debugRetainArgvCommand(cmd, args []string, retainSec int64) ([]string, []string) {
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
			`printf '%%d\n' "$rc" > %s; `+
			`echo "[training-debug] command exited with code $rc; retaining container for %ds (touch %s to release early)" >&2; `+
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
	wrappedArgs := make([]string, 0, 1+len(cmd)+len(args))
	wrappedArgs = append(wrappedArgs, "_")
	wrappedArgs = append(wrappedArgs, cmd...)
	wrappedArgs = append(wrappedArgs, args...)
	return []string{posixShell, "-c", body}, wrappedArgs
}
