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
	"net/url"
	"path"
	"slices"
	"strings"
)

// DefaultAllowedDatasetSchemes lists the default object-storage URI schemes
// permitted in spec.datasetMounts[].uri.
var DefaultAllowedDatasetSchemes = []string{"s3", "tos", "oss", "gs", "cos"}

var reservedEnvNames = map[string]bool{
	"TASK_ID":        true,
	"RUN_ID":         true,
	"RESTART_COUNT":  true,
	"NNODES":         true,
	"NODE_RANK":      true,
	"MASTER_ADDR":    true,
	"MASTER_PORT":    true,
	"CHECKPOINT_DIR": true,
	"ROLE_NAME":      true,
	"ROLE_INDEX":     true,
	"ROLE_REPLICAS":  true,
	"TOTAL_WORKERS":  true,
	"LEADER_ADDR":    true,
}

// ReservedEnvNames returns the sorted list of exact reserved environment variable names.
func ReservedEnvNames() []string {
	return slices.Sorted(maps.Keys(reservedEnvNames))
}

// IsReservedEnv reports whether name is injected by the platform or Trainer
// and must not be overridden by user env specs.
func IsReservedEnv(name string) bool {
	return reservedEnvNames[name] || strings.HasPrefix(name, "PET_")
}

// ValidateEnvName checks that name is a valid, non-reserved environment variable identifier.
func ValidateEnvName(name string) error {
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
	if IsReservedEnv(name) {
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

func hasControlOrNUL(s string) bool {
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
	case hasControlOrNUL(p):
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
	if hasControlOrNUL(subPath) || strings.ContainsAny(subPath, " \t\n\r") {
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
	if strings.HasPrefix(p, "/") {
		return fmt.Errorf("item path %q must be relative", p)
	}
	if hasControlOrNUL(p) || strings.ContainsAny(p, " \t\n\r\\") {
		return fmt.Errorf("item path %q contains invalid characters", p)
	}
	if HasParentSegment(p) {
		return fmt.Errorf("item path %q must not contain '..'", p)
	}
	return nil
}

// ValidateDatasetURI checks that raw is a valid object-storage URI whose scheme
// is in allowedSchemes (defaults to DefaultAllowedDatasetSchemes when empty).
func ValidateDatasetURI(raw string, allowedSchemes []string) error {
	if raw == "" {
		return fmt.Errorf("uri is required")
	}
	if hasControlOrNUL(raw) || strings.ContainsAny(raw, " \t\n\r") {
		return fmt.Errorf("uri must not contain whitespace or control characters")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return fmt.Errorf("must be a valid URI like s3://bucket/prefix or tos://bucket/prefix")
	}
	if u.User != nil {
		return fmt.Errorf("uri must not embed plaintext credentials; use secretRef")
	}
	schemes := allowedSchemes
	if len(schemes) == 0 {
		schemes = DefaultAllowedDatasetSchemes
	}
	scheme := strings.ToLower(u.Scheme)
	allowed := false
	for _, s := range schemes {
		if strings.ToLower(strings.TrimSpace(s)) == scheme {
			allowed = true
			break
		}
	}
	if !allowed {
		return fmt.Errorf("uri scheme %q is not in allowed schemes (%s)", u.Scheme, strings.Join(schemes, ","))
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
	if hasControlOrNUL(workingDir) || strings.ContainsAny(workingDir, " \t\n\r") {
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
	if hasControlOrNUL(name) || strings.ContainsAny(name, "/\\ \t\n\r") || HasParentSegment(name) {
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

// ValidateTopologyKey checks that key is a plausible Kubernetes label key for topology placement.
func ValidateTopologyKey(key string) error {
	trimmed := strings.TrimSpace(key)
	if trimmed == "" || trimmed != key {
		return fmt.Errorf("topology key must be non-empty without surrounding whitespace")
	}
	if len(key) > 253 {
		return fmt.Errorf("topology key %q exceeds 253 characters", key)
	}
	if hasControlOrNUL(key) || strings.ContainsAny(key, " \t\n\r") || HasParentSegment(key) {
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
