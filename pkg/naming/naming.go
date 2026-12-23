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
// secret redaction, and container mount-path validation helpers shared across
// render, controller, CLI, validation, and admission packages.
package naming

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
	"strings"
	"unicode/utf8"
)

const (
	// MaxDNSLabelLen is the 63-character Kubernetes DNS label ceiling.
	MaxDNSLabelLen = 63

	// PlatformShmPath is the /dev/shm volume mounted into every worker container.
	PlatformShmPath = "/dev/shm"

	// PlatformRuntimePath is the ephemeral runtime directory used for hostfile/SSH artifacts.
	PlatformRuntimePath = "/var/run/training"

	// RuntimeVolumeName is the internal emptyDir volume holding generated runtime files.
	RuntimeVolumeName = "training-runtime"

	// SSHKeyVolumeName is the internal read-only Secret volume mounted for spec.ssh.
	SSHKeyVolumeName = "training-ssh-key"

	// ReservedContainerNode is the main training container name.
	ReservedContainerNode = "node"

	// ReservedContainerBootstrap is the system initContainer materializing hostfile and SSH configs.
	ReservedContainerBootstrap = "training-bootstrap"

	// ReservedContainerSSHD is the system native sidecar running non-privileged sshd.
	ReservedContainerSSHD = "training-sshd"
)

// QualifiedName joins prefix and suffix with a hyphen, staying within 63
// characters by inserting a deterministic short SHA-256 digest when truncation
// is needed so long prefixes never collide.
func QualifiedName(prefix, suffix string) string {
	return QualifiedNameWithLimit(prefix, suffix, MaxDNSLabelLen)
}

// AutoSSHSecretName returns the deterministic DNS-1123 Secret name generated for
// a TrainTask's ephemeral SSH keypair when spec.ssh.secretName is omitted.
// Incorporating a hash of taskUID prevents cross-run collisions and pre-squatting.
func AutoSSHSecretName(taskName, taskUID string) string {
	seed := taskUID
	if seed == "" {
		seed = taskName
	}
	sum := sha256.Sum256([]byte(seed))
	return QualifiedName(taskName, "ssh-"+hex.EncodeToString(sum[:4]))
}

// QualifiedNameWithLimit joins prefix and suffix with a hyphen while keeping
// the result within maxLen (capped at MaxDNSLabelLen). When truncation is
// required, a deterministic 8-hex SHA-256 digest is embedded so distinct inputs
// never collide.
func QualifiedNameWithLimit(prefix, suffix string, maxLen int) string {
	if maxLen <= 0 || maxLen > MaxDNSLabelLen {
		maxLen = MaxDNSLabelLen
	}
	cleanPrefix := Sanitize(prefix)
	cleanSuffix := Sanitize(suffix)
	full := cleanPrefix + "-" + cleanSuffix
	if len(full) <= maxLen && full != "-" && cleanPrefix == prefix && cleanSuffix == suffix {
		return strings.Trim(full, "-")
	}
	sum := sha256.Sum256([]byte(prefix + "/" + suffix))
	hash := hex.EncodeToString(sum[:4])
	maxSuffix := min(24, max(maxLen-11, 0))
	if len(cleanSuffix) > maxSuffix {
		cleanSuffix = strings.Trim(cleanSuffix[:maxSuffix], "-")
	}
	tail := "-" + hash
	if cleanSuffix != "" {
		tail += "-" + cleanSuffix
	}
	headMax := max(maxLen-len(tail), 1)
	head := cleanPrefix
	if len(head) > headMax {
		head = strings.Trim(head[:headMax], "-")
	}
	if head == "" {
		head = "t"
	}
	res := head + tail
	if len(res) > maxLen {
		res = strings.Trim(res[:maxLen], "-")
	}
	return res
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

// TruncateTailUTF8 keeps up to limit trailing bytes of msg on a valid UTF-8 rune
// boundary (aligning to the next newline when possible) and prefixes "..." when truncated.
func TruncateTailUTF8(msg string, limit int) string {
	if limit <= 0 || len(msg) <= limit {
		return msg
	}
	cut := len(msg) - limit
	for cut < len(msg) && !utf8.RuneStart(msg[cut]) {
		cut++
	}
	msg = msg[cut:]
	if idx := strings.IndexByte(msg, '\n'); idx >= 0 && idx < len(msg)-1 {
		msg = msg[idx+1:]
	}
	return "..." + msg
}

// TruncateHeadUTF8 keeps up to limit leading bytes (including the "..." suffix)
// on a valid UTF-8 rune boundary.
func TruncateHeadUTF8(msg string, limit int) string {
	if limit <= 0 || len(msg) <= limit {
		return msg
	}
	if limit <= 3 {
		return "..."[:limit]
	}
	cut := limit - 3
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut] + "..."
}

// RedactAndTruncateTail redacts credentials BEFORE UTF-8 safe tail truncation
// so partial secrets at boundaries can never survive into status or events.
func RedactAndTruncateTail(msg string, limit int) string {
	return TruncateTailUTF8(RedactSecrets(msg), limit)
}

// RedactAndTruncateHead redacts credentials BEFORE UTF-8 safe head truncation.
func RedactAndTruncateHead(msg string, limit int) string {
	return TruncateHeadUTF8(RedactSecrets(msg), limit)
}
