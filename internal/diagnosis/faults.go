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

// Package diagnosis implements framework-agnostic node health tracking,
// hardware/collective grey-fault matching, multi-replica preflight attribution
// with anti-poisoning bounds, and standardized SuspectedNodeFault events shared
// between TrainTaskReconciler and the external Enhancer controller.
package diagnosis

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/scclabs/training/pkg/naming"
)

const (
	// MaxFailureSummaryLen bounds redacted failure messages written to status and events.
	MaxFailureSummaryLen = 1024

	// EvidenceSourceAnnotation marks a SuspectedNodeFault event's evidence provenance so
	// external node-health consumers can treat tenant-reported evidence accordingly.
	EvidenceSourceAnnotation = "training.scclabs.dev/evidence-source"

	// EvidenceSourceTenantPod is the provenance of evidence derived from tenant-controlled
	// container output (termination message or logs).
	EvidenceSourceTenantPod = "tenant-pod"

	// SuspectedNodeFaultReason is the standard Kubernetes Warning Event reason emitted
	// with Related: Node whenever a workload detects suspected hardware or fabric faults.
	SuspectedNodeFaultReason = "SuspectedNodeFault"
)

// GreyFaultPatterns require hardware/collective error context to avoid false
// positives on ordinary user Python stack traces (e.g. "maxid" or "nccl_utils.py").
var GreyFaultPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\bxid(?:\s*\([^)]{1,32}\))?[\s:=#]*\d+\b`),
	regexp.MustCompile(`(?i)\bnccl\b.*(?:error|unhandled|timeout|watchdog|remote|system error|internal error|failure|fault)`),
	regexp.MustCompile(`(?i)\b(?:watchdog|flight recorder)\b.*(?:timeout|nccl|rccl|hccl|collective)`),
	regexp.MustCompile(`(?i)\b(?:ecc error|uncorrectable.*ecc|ecc.*uncorrectable|uncorrectable.*error|hbm ecc)\b`),
	regexp.MustCompile(`(?i)\bcuda error:\s*(?:hardware|ecc|illegal|uncorrectable|unknown|launch failure|devices-busy)`),
	regexp.MustCompile(`(?i)\b(?:ibv_[a-z0-9_]+|mlx5_[a-z0-9_]*)\b.*(?:fail|err|timeout|fatal|local protection|retry exceeded)`),
	regexp.MustCompile(`(?i)\brdma\b.*(?:error|fail|timeout|disconnect|broken|fatal|retry exceeded)`),
	regexp.MustCompile(`(?i)\brccl\b.*(?:error|timeout|watchdog|fail)`),
	regexp.MustCompile(`(?i)\b(?:hip error|gpu reset|aicore error)\b`),
	regexp.MustCompile(`(?i)\bhccl\b.*(?:error|timeout|fail|abort)`),
	// torchrun failure summaries truncate NCCL watchdog context and retain only the
	// SIGABRT exitcode -6 signature from the aborted peer ranks.
	regexp.MustCompile(`(?is)(?:\bexitcode\s*:\s*-6\b.*\bSIGABRT\b|\bSIGABRT\b.*\bexitcode\s*:\s*-6\b)`),
}

// ParseNodeFaultPatterns compiles optional operator-supplied hardware/fabric fault regex patterns.
func ParseNodeFaultPatterns(entries []string) ([]*regexp.Regexp, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	out := make([]*regexp.Regexp, 0, len(entries))
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		re, err := regexp.Compile(s)
		if err != nil {
			return nil, fmt.Errorf("invalid node fault regex %q: %w", raw, err)
		}
		out = append(out, re)
	}
	return out, nil
}

// IsSuspectedHardwareOrCommFault reports whether summary contains contextual
// hardware or collective transport failure evidence warranting node isolation.
func IsSuspectedHardwareOrCommFault(summary string, extra []*regexp.Regexp) bool {
	if summary == "" {
		return false
	}
	for _, re := range GreyFaultPatterns {
		if re.MatchString(summary) {
			return true
		}
	}
	for _, re := range extra {
		if re != nil && re.MatchString(summary) {
			return true
		}
	}
	return false
}

// FirstFailure captures the earliest terminated failing container across a set of pods.
type FirstFailure struct {
	Summary       string
	NodeName      string
	PodName       string
	ContainerName string
	Reason        string
	ExitCode      int32
	HasExitCode   bool
	FinishedAt    time.Time
}

// EffectiveTerminatedState returns a container's current Terminated state, falling back
// to LastTerminationState.Terminated when the container is not Ready (covering RestartPolicy
// OnFailure/Always crash loops where kubelet has already moved to Waiting/Running).
func EffectiveTerminatedState(cs corev1.ContainerStatus) *corev1.ContainerStateTerminated {
	if cs.State.Terminated != nil {
		return cs.State.Terminated
	}
	if !cs.Ready && cs.LastTerminationState.Terminated != nil {
		return cs.LastTerminationState.Terminated
	}
	return nil
}

// ExtractFirstFailure locks onto the container that failed earliest across pods
// (preferring non-zero exits over exit-0 terminations, inspecting both main and init/sidecar
// containers, and breaking timestamp ties deterministically by Pod name).
func ExtractFirstFailure(
	pods []*corev1.Pod,
	include func(*corev1.Pod) bool,
) FirstFailure {
	var (
		best       string
		bestReason string
		bestNode   string
		bestPod    string
		bestCont   string
		bestCode   int32
		bestTime   time.Time
		found      bool
		hasCode    bool
	)
	consider := func(p *corev1.Pod, statuses []corev1.ContainerStatus, allowZeroOnFailed bool) {
		for _, cs := range statuses {
			term := EffectiveTerminatedState(cs)
			if term == nil {
				continue
			}
			if term.ExitCode == 0 && (!allowZeroOnFailed || p.Status.Phase != corev1.PodFailed) {
				continue
			}
			isNonZero := term.ExitCode != 0
			msg := strings.TrimSpace(term.Message)
			if msg == "" {
				if term.Reason != "" {
					msg = fmt.Sprintf("container %s terminated (%s, exit code %d)", cs.Name, term.Reason, term.ExitCode)
				} else {
					msg = fmt.Sprintf("container %s exited with code %d", cs.Name, term.ExitCode)
				}
			}
			finished := term.FinishedAt.Time
			if found {
				// Always prefer a non-zero failing exit over an exit-0 termination.
				if hasCode && !isNonZero {
					continue
				}
				if hasCode == isNonZero {
					switch {
					case finished.IsZero() && bestTime.IsZero():
						if p.Name >= bestPod {
							continue
						}
					case finished.IsZero():
						continue
					case !bestTime.IsZero() && finished.After(bestTime):
						continue
					case !bestTime.IsZero() && finished.Equal(bestTime) && p.Name >= bestPod:
						continue
					}
				}
			}
			best, bestReason, bestNode, bestPod, bestCont, bestCode, bestTime, found =
				msg, term.Reason, p.Spec.NodeName, p.Name, cs.Name, term.ExitCode, finished, true
			hasCode = isNonZero
		}
	}
	for _, p := range pods {
		if include != nil && !include(p) {
			continue
		}
		consider(p, p.Status.ContainerStatuses, true)
		consider(p, p.Status.InitContainerStatuses, false)
	}
	summary := naming.RedactAndTruncateTail(best, MaxFailureSummaryLen)
	if bestReason == "OOMKilled" && summary != "" && !strings.Contains(strings.ToLower(summary), "oomkilled") {
		prefix := fmt.Sprintf("OOMKilled (exit code %d): ", bestCode)
		if len(prefix)+len(summary) > MaxFailureSummaryLen {
			summary = naming.TruncateTailUTF8(summary, max(MaxFailureSummaryLen-len(prefix)-3, 1))
		}
		summary = prefix + summary
	}
	return FirstFailure{
		Summary:       summary,
		NodeName:      bestNode,
		PodName:       bestPod,
		ContainerName: bestCont,
		Reason:        bestReason,
		ExitCode:      bestCode,
		HasExitCode:   hasCode,
		FinishedAt:    bestTime,
	}
}

// PodCompletionIndex returns the Indexed Job completion index for pod p.
func PodCompletionIndex(p *corev1.Pod) string {
	if idx := p.Labels[batchv1.JobCompletionIndexAnnotation]; idx != "" {
		return idx
	}
	return p.Annotations[batchv1.JobCompletionIndexAnnotation]
}

// PodReady reports whether pod p has PodReady=True (or running fallback when condition is absent).
func PodReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return p.Status.Phase == corev1.PodRunning
}

// BuildSuspectedNodeFaultEvent formats a standardized SuspectedNodeFault Warning Event
// carrying a Related Node reference and tenant-pod evidence provenance annotation.
func BuildSuspectedNodeFaultEvent(
	nodeName, workloadTag, source, reason, extraMeta, evidence string,
) (related *corev1.Node, annotations map[string]string, message string) {
	redacted := naming.RedactAndTruncateTail(evidence, MaxFailureSummaryLen)
	related = &corev1.Node{
		APIVersion: "v1",
		Kind:       "Node",
		Name:       nodeName,
	}
	annotations = map[string]string{
		EvidenceSourceAnnotation: EvidenceSourceTenantPod,
	}
	var prefix strings.Builder
	fmt.Fprintf(&prefix, "node=%s", nodeName)
	if workloadTag != "" {
		fmt.Fprintf(&prefix, " %s", workloadTag)
	}
	fmt.Fprintf(&prefix, " source=%s reason=%s", source, reason)
	if extraMeta != "" {
		fmt.Fprintf(&prefix, " %s", extraMeta)
	}
	head := prefix.String() + ": "
	// Kubernetes Event messages are capped at 1024 characters; keep the structured
	// context prefix and truncate the evidence tail so the event is accepted.
	if budget := MaxFailureSummaryLen - len(head); len(redacted) > budget {
		redacted = naming.TruncateTailUTF8(redacted, max(budget-3, 1))
	}
	return related, annotations, head + redacted
}
