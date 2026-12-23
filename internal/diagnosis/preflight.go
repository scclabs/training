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

package diagnosis

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
)

const (
	// DefaultPreflightSettleWindow bounds multi-replica failure aggregation before isolating minority nodes.
	DefaultPreflightSettleWindow = 3 * time.Second

	// MaxPreflightIsolatedNodes caps simultaneous node isolations from one preflight failure event.
	MaxPreflightIsolatedNodes = 4
)

// SuspectTarget maps a peer identifier (pod name, group:idx, hostname, FQDN)
// to its actual hosting node and peer group metadata.
type SuspectTarget struct {
	NodeName  string
	GroupName string
	Replicas  int
}

// PreflightPodFailure captures one structured preflight failure parsed from a pod termination log.
type PreflightPodFailure struct {
	Pod        *corev1.Pod
	GroupName  string
	Replicas   int
	Failure    runtimehelper.PreflightFailure
	FinishedAt time.Time
}

// PreflightEvalInput configures framework-agnostic preflight failure aggregation and anti-poisoning evaluation.
type PreflightEvalInput struct {
	Pods               []*corev1.Pod
	WorkloadDone       bool
	Now                time.Time
	SettleWindow       time.Duration
	ContainerNameOf    func(*corev1.Pod) string
	SkipPod            func(*corev1.Pod) bool
	GroupOf            func(*corev1.Pod) (name string, replicas int)
	SuspectIndex       map[string]SuspectTarget
	ExtraFaultPatterns []*regexp.Regexp
}

// PreflightEvalResult summarizes aggregated preflight failure attribution.
type PreflightEvalResult struct {
	HasFailures   bool
	SettleWait    time.Duration
	Primary       PreflightPodFailure
	Summary       string
	SuspectNodes  []string
	ShouldIsolate bool
	EventReason   string
}

// BuildSuspectIndex maps every active pod (by pod name, group:index, and optional JobSet
// headless short/FQDN hostnames) to its hosting NodeName and group metadata so tenant-reported
// suspect lists can never target arbitrary cluster nodes.
func BuildSuspectIndex(
	jobSetName string,
	pods []*corev1.Pod,
	groupOf func(*corev1.Pod) (name string, replicas int),
) map[string]SuspectTarget {
	return BuildSuspectIndexWithSubdomain(jobSetName, jobSetName, pods, groupOf)
}

// BuildSuspectIndexWithSubdomain builds the suspect lookup map supporting custom JobSet
// network subdomains and multi-replica ReplicatedJobs (jobset.sigs.k8s.io/job-index > 0).
func BuildSuspectIndexWithSubdomain(
	jobSetName, subdomain string,
	pods []*corev1.Pod,
	groupOf func(*corev1.Pod) (name string, replicas int),
) map[string]SuspectTarget {
	if subdomain == "" {
		subdomain = jobSetName
	}
	out := make(map[string]SuspectTarget, len(pods)*4)
	for _, p := range pods {
		if p.Spec.NodeName == "" {
			continue
		}
		gName, gReps := "", 1
		if groupOf != nil {
			gName, gReps = groupOf(p)
		}
		target := SuspectTarget{
			NodeName:  p.Spec.NodeName,
			GroupName: gName,
			Replicas:  max(gReps, 1),
		}
		out[p.Name] = target
		if gName == "" {
			continue
		}
		idx := PodCompletionIndex(p)
		if idx == "" {
			continue
		}
		jobIdx := p.Labels["jobset.sigs.k8s.io/job-index"]
		if jobIdx == "" {
			jobIdx = "0"
		}
		if jobIdx == "0" {
			out[gName+":"+idx] = target
		}
		out[gName+":"+jobIdx+":"+idx] = target
		if jobSetName != "" {
			shortHost := fmt.Sprintf("%s-%s-%s-%s", jobSetName, gName, jobIdx, idx)
			out[shortHost] = target
			out[shortHost+"."+subdomain] = target
		}
	}
	return out
}

// PreflightSuspectedEventReason maps a preflight failure class to its SuspectedNodeFault reason token.
func PreflightSuspectedEventReason(class string) string {
	switch class {
	case runtimehelper.PreflightClassComm:
		return "PreflightCommFault"
	case runtimehelper.PreflightClassStorage:
		return "PreflightStorageFault"
	default:
		return "PreflightHardwareFault"
	}
}

// EvaluatePreflightFailures inspects pods for structured preflight failures, enforces the
// multi-replica aggregation settle window and majority anti-poisoning bounds, and returns
// whether minority faulty nodes should be isolated/reported.
func EvaluatePreflightFailures(in PreflightEvalInput) PreflightEvalResult {
	failures := collectPreflightFailures(in)
	if len(failures) == 0 {
		return PreflightEvalResult{}
	}

	primary := selectPrimaryPreflightFailure(failures)
	detail := strings.TrimSpace(primary.Failure.Detail)
	if detail == "" {
		detail = fmt.Sprintf("preflight %s check failed (exit code %d)", primary.Failure.Check, primary.Failure.ExitCode)
	}
	redacted := naming.RedactAndTruncateTail(detail, MaxFailureSummaryLen)

	suspectSet := make(map[string]struct{}, len(failures))
	failedPods := make(map[*corev1.Pod]struct{}, len(failures))
	for _, f := range failures {
		failedPods[f.Pod] = struct{}{}
	}
	targetGroup := primary.GroupName
	targetReplicas := max(primary.Replicas, 1)
	foundPeerTarget := false
	unresolvedSuspectPods := 0

	for _, f := range failures {
		// Never pollute suspect isolation with unrelated non-isolatable classes (e.g. config or benign custom errors).
		if f.Failure.Class != primary.Failure.Class {
			continue
		}
		if len(f.Failure.Suspects) > 0 {
			resolvedAny := false
			for _, rawSuspect := range f.Failure.Suspects {
				if target, ok := in.SuspectIndex[rawSuspect]; ok && target.NodeName != "" {
					suspectSet[target.NodeName] = struct{}{}
					resolvedAny = true
					if !foundPeerTarget && target.GroupName != "" {
						targetGroup = target.GroupName
						targetReplicas = max(target.Replicas, 1)
						foundPeerTarget = true
					}
				}
			}
			if !resolvedAny {
				unresolvedSuspectPods++
			}
			continue
		}
		if f.Pod.Spec.NodeName != "" {
			suspectSet[f.Pod.Spec.NodeName] = struct{}{}
		}
	}

	failingGroupPods := 0
	for _, f := range failures {
		if targetGroup == "" || f.GroupName == targetGroup {
			failingGroupPods++
		}
	}
	if failingGroupPods == 0 {
		failingGroupPods = len(failures)
	}

	failingGroupReplicas := max(primary.Replicas, 1)
	suspectNodes := make([]string, 0, len(suspectSet))
	for n := range suspectSet {
		suspectNodes = append(suspectNodes, n)
	}
	slices.Sort(suspectNodes)

	distinctGroupNodes := countDistinctGroupNodes(in, targetGroup)
	maxIsolate := min(max(1, targetReplicas/4), MaxPreflightIsolatedNodes)

	// Wait a short settle window when a multi-replica group fails (even if JobSet already flipped
	// to Failed under BackoffLimit=0) so widespread failures (script bugs, bad thresholds, global
	// outages) cannot be misclassified as a minority failure due to Informer arrival order.
	if in.SettleWindow > 0 && failingGroupReplicas > 1 &&
		primary.Failure.Class != runtimehelper.PreflightClassConfig &&
		len(suspectNodes) <= maxIsolate && failingGroupPods < targetReplicas && !primary.FinishedAt.IsZero() {
		if elapsed := in.Now.Sub(primary.FinishedAt); elapsed < in.SettleWindow {
			rem := min(max(in.SettleWindow-elapsed, 500*time.Millisecond), in.SettleWindow)
			return PreflightEvalResult{
				HasFailures: true,
				SettleWait:  rem,
				Primary:     primary,
				Summary:     redacted,
			}
		}
	}

	shouldIsolate := shouldIsolatePreflightNodes(
		in, targetGroup, primary, suspectNodes, failedPods, targetReplicas, distinctGroupNodes,
		failingGroupPods, unresolvedSuspectPods, maxIsolate,
	)

	return PreflightEvalResult{
		HasFailures:   true,
		Primary:       primary,
		Summary:       redacted,
		SuspectNodes:  suspectNodes,
		ShouldIsolate: shouldIsolate,
		EventReason:   PreflightSuspectedEventReason(primary.Failure.Class),
	}
}

func collectPreflightFailures(in PreflightEvalInput) []PreflightPodFailure {
	var failures []PreflightPodFailure
	for _, p := range in.Pods {
		if in.SkipPod != nil && in.SkipPod(p) {
			continue
		}
		wantContainer := naming.ReservedContainerNode
		if in.ContainerNameOf != nil {
			if c := in.ContainerNameOf(p); c != "" {
				wantContainer = c
			}
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name != wantContainer {
				continue
			}
			term := EffectiveTerminatedState(cs)
			if term == nil || term.ExitCode == 0 {
				continue
			}
			pf, ok := runtimehelper.ParsePreflightFailure(term.Message)
			if !ok {
				continue
			}
			if pf.ExitCode == 0 {
				pf.ExitCode = term.ExitCode
			}
			gName, gReps := "", 1
			if in.GroupOf != nil {
				gName, gReps = in.GroupOf(p)
			}
			failures = append(failures, PreflightPodFailure{
				Pod:        p,
				GroupName:  gName,
				Replicas:   max(gReps, 1),
				Failure:    pf,
				FinishedAt: term.FinishedAt.Time,
			})
		}
	}
	return failures
}

func selectPrimaryPreflightFailure(failures []PreflightPodFailure) PreflightPodFailure {
	best := failures[0]
	for _, f := range failures[1:] {
		switch {
		case f.FinishedAt.IsZero() && best.FinishedAt.IsZero():
			if f.Pod.Name < best.Pod.Name {
				best = f
			}
		case f.FinishedAt.IsZero():
			continue
		case best.FinishedAt.IsZero():
			best = f
		case f.FinishedAt.Before(best.FinishedAt):
			best = f
		case f.FinishedAt.Equal(best.FinishedAt) && f.Pod.Name < best.Pod.Name:
			best = f
		}
	}
	return best
}

func countDistinctGroupNodes(in PreflightEvalInput, targetGroup string) int {
	nodes := make(map[string]struct{}, len(in.Pods))
	for _, p := range in.Pods {
		if p.Spec.NodeName == "" || !podInGroup(in, p, targetGroup) {
			continue
		}
		nodes[p.Spec.NodeName] = struct{}{}
	}
	return len(nodes)
}

func withinAntiPoisoningBounds(
	suspectNodes []string,
	targetReplicas, distinctGroupNodes, failingGroupPods, unresolvedSuspectPods, maxIsolate int,
) bool {
	if len(suspectNodes) == 0 {
		return false
	}
	if targetReplicas <= 1 {
		return len(suspectNodes) == 1
	}
	if len(suspectNodes) > maxIsolate {
		return false
	}
	if unresolvedSuspectPods > 0 && failingGroupPods > max(1, targetReplicas/4) {
		return false
	}
	if distinctGroupNodes > 1 {
		maxIsolateNodes := min(max(1, distinctGroupNodes/4), MaxPreflightIsolatedNodes)
		if len(suspectNodes) > maxIsolateNodes || len(suspectNodes) >= distinctGroupNodes {
			return false
		}
		return failingGroupPods < targetReplicas
	}
	// Single-node or unscheduled multi-replica fallback: cap by failing pod ratio.
	return failingGroupPods <= max(1, targetReplicas/4)
}

func shouldIsolatePreflightNodes(
	in PreflightEvalInput,
	targetGroup string,
	primary PreflightPodFailure,
	suspectNodes []string,
	failedPods map[*corev1.Pod]struct{},
	targetReplicas int,
	distinctGroupNodes int,
	failingGroupPods int,
	unresolvedSuspectPods int,
	maxIsolate int,
) bool {
	if len(suspectNodes) == 0 {
		return false
	}
	withinBounds := withinAntiPoisoningBounds(
		suspectNodes, targetReplicas, distinctGroupNodes, failingGroupPods, unresolvedSuspectPods, maxIsolate,
	)
	cls := primary.Failure.Class
	switch cls {
	case runtimehelper.PreflightClassConfig:
		return false
	case runtimehelper.PreflightClassHardware, runtimehelper.PreflightClassComm:
		return withinBounds
	case runtimehelper.PreflightClassStorage:
		if targetReplicas < 2 || !withinBounds {
			return false
		}
		return hasHealthyGroupPeer(in, targetGroup, suspectNodes, failedPods)
	case runtimehelper.PreflightClassTimeout:
		if targetReplicas < 2 || !withinBounds {
			return false
		}
		return hasHealthyGroupPeer(in, targetGroup, suspectNodes, failedPods)
	case runtimehelper.PreflightClassCustom:
		if !IsSuspectedHardwareOrCommFault(primary.Failure.Detail, in.ExtraFaultPatterns) {
			return false
		}
		return withinBounds
	default:
		return false
	}
}

func podInGroup(in PreflightEvalInput, p *corev1.Pod, targetGroup string) bool {
	if targetGroup == "" || in.GroupOf == nil {
		return true
	}
	gName, _ := in.GroupOf(p)
	return gName == targetGroup
}

func hasHealthyGroupPeer(
	in PreflightEvalInput,
	targetGroup string,
	suspectNodes []string,
	failedPods map[*corev1.Pod]struct{},
) bool {
	for _, p := range in.Pods {
		if _, failed := failedPods[p]; failed {
			continue
		}
		if !podInGroup(in, p, targetGroup) {
			continue
		}
		if p.Spec.NodeName != "" && slices.Contains(suspectNodes, p.Spec.NodeName) {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || containerSucceeded(in, p) ||
			(p.Status.Phase == corev1.PodRunning && PodReady(p)) {
			return true
		}
	}
	return false
}

func containerSucceeded(in PreflightEvalInput, p *corev1.Pod) bool {
	want := naming.ReservedContainerNode
	if in.ContainerNameOf != nil {
		if c := in.ContainerNameOf(p); c != "" {
			want = c
		}
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == want && cs.State.Terminated != nil && cs.State.Terminated.ExitCode == 0 {
			return true
		}
	}
	return false
}
