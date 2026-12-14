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

// Package naming provides deterministic Kubernetes object name truncation,
// shell escaping, secret redaction, and container mount-path validation helpers
// shared across render, batch, controller, CLI, and admission packages.
package naming

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
	"strings"
)

const (
	// MaxDNSLabelLen is the 63-character Kubernetes DNS label ceiling.
	MaxDNSLabelLen = 63

	// PlatformShmPath is the /dev/shm volume mounted into every worker container.
	PlatformShmPath = "/dev/shm"
)

// QualifiedName joins prefix and suffix with a hyphen, staying within 63
// characters by inserting a deterministic short SHA-256 digest when truncation
// is needed so long prefixes never collide.
func QualifiedName(prefix, suffix string) string {
	cleanPrefix := Sanitize(prefix)
	cleanSuffix := Sanitize(suffix)
	full := cleanPrefix + "-" + cleanSuffix
	if len(full) <= MaxDNSLabelLen && full != "-" {
		return strings.Trim(full, "-")
	}
	sum := sha256.Sum256([]byte(prefix + "/" + suffix))
	hash := hex.EncodeToString(sum[:4])
	if len(cleanSuffix) > 24 {
		cleanSuffix = strings.Trim(cleanSuffix[:24], "-")
	}
	tail := "-" + hash
	if cleanSuffix != "" {
		tail += "-" + cleanSuffix
	}
	headMax := max(MaxDNSLabelLen-len(tail), 1)
	head := cleanPrefix
	if len(head) > headMax {
		head = strings.Trim(head[:headMax], "-")
	}
	if head == "" {
		head = "t"
	}
	return head + tail
}

// Sanitize normalizes s to lowercase RFC-1123 alphanumeric characters and single hyphens.
func Sanitize(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastDash := false
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
			continue
		}
		if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

// PathOverlaps reports whether two absolute mount paths equal or nest inside each other.
func PathOverlaps(a, b string) bool {
	ca := path.Clean(a)
	cb := path.Clean(b)
	if ca == "/" || cb == "/" {
		return true
	}
	return ca == cb || strings.HasPrefix(ca, cb+"/") || strings.HasPrefix(cb, ca+"/")
}

// ShellSingleQuote safely quotes s as a POSIX single-quoted literal so no
// shell variable expansion, command substitution, or globbing can occur.
func ShellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
