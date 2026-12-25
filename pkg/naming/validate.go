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

package naming

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
)

var (
	coreReservedEnvNames = map[string]bool{
		"TASK_ID":                        true,
		"RUN_ID":                         true,
		"RESTART_COUNT":                  true,
		"CHECKPOINT_DIR":                 true,
		"ROLE_NAME":                      true,
		"ROLE_INDEX":                     true,
		"ROLE_REPLICAS":                  true,
		"ROLE_LEADER_ADDR":               true,
		"TOTAL_WORKERS":                  true,
		"LEADER_ADDR":                    true,
		"JOBSET_DNS_SUBDOMAIN":           true,
		"TRAINING_HOSTFILE":              true,
		"TRAINING_TOPOLOGY_FILE":         true,
		"TRAINING_SSH_CONFIG":            true,
		"TRAINING_PREFLIGHT_RESULT_FILE": true,
	}

	rendezvousReservedEnvNames = map[string]bool{
		"NNODES":      true,
		"NODE_RANK":   true,
		"MASTER_ADDR": true,
		"MASTER_PORT": true,
	}
)

// CoreReservedEnvNames returns the sorted list of framework-agnostic platform env vars
// that are always reserved across every role regardless of rendezvousScope.
func CoreReservedEnvNames() []string {
	return slices.Sorted(maps.Keys(coreReservedEnvNames))
}

// RendezvousReservedEnvNames returns the sorted list of rendezvous env vars reserved
// whenever a role's rendezvousScope is not None.
func RendezvousReservedEnvNames() []string {
	return slices.Sorted(maps.Keys(rendezvousReservedEnvNames))
}

// ReservedEnvNames returns the sorted union of all exact reserved environment variable names.
func ReservedEnvNames() []string {
	all := make(map[string]bool, len(coreReservedEnvNames)+len(rendezvousReservedEnvNames))
	maps.Copy(all, coreReservedEnvNames)
	maps.Copy(all, rendezvousReservedEnvNames)
	return slices.Sorted(maps.Keys(all))
}

// IsCoreReservedEnv reports whether name is always reserved by the platform.
func IsCoreReservedEnv(name string) bool {
	return coreReservedEnvNames[name]
}

// IsRendezvousReservedEnv reports whether name belongs to the rendezvous env var set.
func IsRendezvousReservedEnv(name string) bool {
	return rendezvousReservedEnvNames[name] || strings.HasPrefix(name, "PET_")
}

// IsReservedEnv reports whether name is injected by the platform
// and must not be overridden by default user env specs.
func IsReservedEnv(name string) bool {
	return IsCoreReservedEnv(name) || IsRendezvousReservedEnv(name)
}

// IsReservedContainerName reports whether name collides with an operator-managed container.
func IsReservedContainerName(name string) bool {
	switch name {
	case ReservedContainerNode, ReservedContainerBootstrap, ReservedContainerSSHD:
		return true
	}
	return false
}

// IsReservedRoleName reports whether a multi-role name would synthesize
// <ROLE>_HOST or <ROLE>_REPLICAS env vars colliding with reserved platform env vars.
func IsReservedRoleName(name string) bool {
	prefix := strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
	return IsReservedEnv(prefix+"_HOST") || IsReservedEnv(prefix+"_REPLICAS")
}

// ValidateEnvNameWithScope checks env var identifier syntax and reserved collisions.
// When allowRendezvous is true (role.rendezvousScope == None), rendezvous variables
// (MASTER_ADDR, MASTER_PORT, NNODES, NODE_RANK, PET_*) may be set by the user.
func ValidateEnvNameWithScope(name string, allowRendezvous bool) error {
	if len(name) == 0 {
		return fmt.Errorf("env name is required")
	}
	if len(name) > 128 {
		return fmt.Errorf("env name %q exceeds 128 characters", name)
	}
	for i := range len(name) {
		c := name[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			return fmt.Errorf("env name %q must match [A-Za-z_][A-Za-z0-9_]*", name)
		}
		if !isAlpha && !isDigit {
			return fmt.Errorf("env name %q must match [A-Za-z_][A-Za-z0-9_]*", name)
		}
	}
	if IsCoreReservedEnv(name) || (!allowRendezvous && IsRendezvousReservedEnv(name)) {
		return fmt.Errorf("env name %q is reserved by the platform and injected automatically", name)
	}
	return nil
}

// HasParentSegment reports whether path p contains a ".." path traversal segment.
func HasParentSegment(p string) bool {
	for seg := range strings.SplitSeq(p, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

// HasControlOrNUL reports whether s contains ASCII control characters (0x00-0x1f or 0x7f).
func HasControlOrNUL(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

// ValidateMountPath verifies that p is a clean, non-root, non-traversal,
// shell-safe absolute mount path.
func ValidateMountPath(p string) error {
	switch {
	case p == "":
		return fmt.Errorf("mount path is required")
	case !strings.HasPrefix(p, "/"):
		return fmt.Errorf("must be absolute (start with /)")
	case HasControlOrNUL(p):
		return fmt.Errorf("must not contain control characters")
	case strings.ContainsAny(p, " \t\n\r"):
		return fmt.Errorf("must not contain whitespace")
	case strings.ContainsAny(p, "`$\"';|&<>\\"):
		return fmt.Errorf("must not contain shell metacharacters")
	case HasParentSegment(p):
		return fmt.Errorf("must not contain a parent directory segment")
	case path.Clean(p) == "/":
		return fmt.Errorf("cannot mount over the container root")
	}
	return nil
}

// ValidateSubPath verifies that subPath is a relative path without traversal segments.
func ValidateSubPath(subPath string) error {
	if subPath == "" {
		return nil
	}
	if strings.HasPrefix(subPath, "/") {
		return fmt.Errorf("subPath %q must be relative (cannot start with /)", subPath)
	}
	if HasControlOrNUL(subPath) || strings.ContainsAny(subPath, " \t\n\r") {
		return fmt.Errorf("subPath %q must not contain whitespace or control characters", subPath)
	}
	if HasParentSegment(subPath) {
		return fmt.Errorf("subPath %q must not contain '..'", subPath)
	}
	return nil
}

// ValidateRelativeKeyPath validates a projected ConfigMap/Secret KeyToPath relative path.
func ValidateRelativeKeyPath(p string) error {
	if strings.TrimSpace(p) == "" {
		return fmt.Errorf("item path is required")
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") {
		return fmt.Errorf("item path %q must be a clean relative file path", p)
	}
	if HasControlOrNUL(p) || strings.ContainsAny(p, " \t\n\r\\") {
		return fmt.Errorf("item path %q contains invalid characters", p)
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("item path %q must not contain empty, '.' or '..' segments", p)
		}
	}
	return nil
}

// ValidateWorkingDir verifies that workingDir, if set, is a safe absolute path.
func ValidateWorkingDir(workingDir string) error {
	if workingDir == "" {
		return nil
	}
	if !strings.HasPrefix(workingDir, "/") {
		return fmt.Errorf("workingDir %q must be absolute (start with /)", workingDir)
	}
	if HasControlOrNUL(workingDir) || strings.ContainsAny(workingDir, " \t\n\r") {
		return fmt.Errorf("workingDir %q must not contain whitespace or control characters", workingDir)
	}
	if HasParentSegment(workingDir) {
		return fmt.Errorf("workingDir %q must not contain '..'", workingDir)
	}
	return nil
}

// ValidateResourceName verifies that a referenced Kubernetes object name contains no slashes,
// traversal segments, control characters, or whitespace.
func ValidateResourceName(name string) error {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || trimmed != name {
		return fmt.Errorf("resource name %q must be non-empty without surrounding whitespace", name)
	}
	if HasControlOrNUL(name) || strings.ContainsAny(name, "/\\ \t\n\r") || HasParentSegment(name) {
		return fmt.Errorf("resource name %q contains invalid characters", name)
	}
	return nil
}

// IsSubPath reports whether child equals parent or resides strictly underneath parent.
func IsSubPath(parent, child string) bool {
	p := path.Clean(parent)
	c := path.Clean(child)
	if p == c {
		return true
	}
	if p == "/" {
		return strings.HasPrefix(c, "/")
	}
	return strings.HasPrefix(c, p+"/")
}

// ValidateSafeFilename checks that name is a single shell- and SSH-config-safe filename
// matching ^[A-Za-z0-9._-]+$ (excluding "." and "..") and <= 128 bytes.
func ValidateSafeFilename(name string) error {
	if name == "" {
		return fmt.Errorf("filename is required")
	}
	if len(name) > 128 {
		return fmt.Errorf("filename %q exceeds 128 characters", name)
	}
	if name == "." || name == ".." {
		return fmt.Errorf("filename %q must not be '.' or '..'", name)
	}
	for i := range len(name) {
		c := name[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-'
		if !ok {
			return fmt.Errorf("filename %q must match [A-Za-z0-9._-]+", name)
		}
	}
	return nil
}

// ValidateTopologyKey checks that key is a plausible Kubernetes label key for topology placement.
func ValidateTopologyKey(key string) error {
	trimmed := strings.TrimSpace(key)
	if trimmed == "" || trimmed != key {
		return fmt.Errorf("topology key must be non-empty without surrounding whitespace")
	}
	if len(key) > 253 {
		return fmt.Errorf("topology key %q exceeds 253 characters", key)
	}
	if HasControlOrNUL(key) || strings.ContainsAny(key, " \t\n\r") || HasParentSegment(key) {
		return fmt.Errorf("topology key %q contains invalid characters", key)
	}
	if strings.Count(key, "/") > 1 {
		return fmt.Errorf("topology key %q may contain at most one '/'", key)
	}
	if strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") {
		return fmt.Errorf("topology key %q cannot start or end with '/'", key)
	}
	return nil
}
