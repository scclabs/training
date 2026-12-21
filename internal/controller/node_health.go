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

package controller

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

// NodeConditionRule matches a NodeCondition that marks a node unhealthy.
type NodeConditionRule struct {
	Type            corev1.NodeConditionType
	UnhealthyStatus corev1.ConditionStatus
}

// NodeTaintRule matches a Node taint that marks a node unhealthy/quarantined.
type NodeTaintRule struct {
	Key      string
	Value    string
	HasValue bool
}

type nodeHealthState uint8

const (
	nodeStateHealthy nodeHealthState = iota
	nodeStateUnhealthy
	nodeStateConditionUnhealthy
	nodeStateUnknown
)

type nodeHealthEntry struct {
	state            nodeHealthState
	hasUnhealthyCond bool
	unknownSinceUnix int64
	condSinceUnix    int64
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

// ParseNodeConditionRules parses flag entries into NodeConditionRules.
func ParseNodeConditionRules(entries []string) ([]NodeConditionRule, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	rules := make([]NodeConditionRule, 0, len(entries))
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		condType, statusStr, hasEq := strings.Cut(s, "=")
		condType = strings.TrimSpace(condType)
		if condType == "" {
			return nil, fmt.Errorf("node condition rule %q has an empty type", raw)
		}
		status := corev1.ConditionTrue
		if hasEq {
			switch strings.ToLower(strings.TrimSpace(statusStr)) {
			case "true":
				status = corev1.ConditionTrue
			case "false":
				status = corev1.ConditionFalse
			case "unknown":
				status = corev1.ConditionUnknown
			default:
				return nil, fmt.Errorf("node condition rule %q: status must be True, False or Unknown", raw)
			}
		}
		rules = append(rules, NodeConditionRule{
			Type:            corev1.NodeConditionType(condType),
			UnhealthyStatus: status,
		})
	}
	return rules, nil
}

// ParseNodeTaintRules parses flag entries into NodeTaintRules.
func ParseNodeTaintRules(entries []string) ([]NodeTaintRule, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	rules := make([]NodeTaintRule, 0, len(entries))
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		key, val, hasEq := strings.Cut(s, "=")
		key = strings.TrimSpace(key)
		if key == "" {
			return nil, fmt.Errorf("node taint rule %q has an empty key", raw)
		}
		rules = append(rules, NodeTaintRule{
			Key:      key,
			Value:    strings.TrimSpace(val),
			HasValue: hasEq,
		})
	}
	return rules, nil
}

func (r *TrainTaskReconciler) hasUnhealthyTaint(n *corev1.Node) bool {
	for _, rule := range r.UnhealthyNodeTaints {
		for _, t := range n.Spec.Taints {
			if t.Key == rule.Key && (!rule.HasValue || t.Value == rule.Value) {
				return true
			}
		}
	}
	return false
}

func (r *TrainTaskReconciler) latestUnhealthyConditionUnix(n *corev1.Node) (matched bool, latestUnix int64) {
	for _, rule := range r.UnhealthyNodeConditions {
		for _, c := range n.Status.Conditions {
			if c.Type == rule.Type && c.Status == rule.UnhealthyStatus {
				matched = true
				if !c.LastTransitionTime.IsZero() {
					if ts := c.LastTransitionTime.UnixNano(); ts > latestUnix {
						latestUnix = ts
					}
				}
			}
		}
	}
	return matched, latestUnix
}

func (r *TrainTaskReconciler) classifyNode(n *corev1.Node) nodeHealthEntry {
	if r.hasUnhealthyTaint(n) {
		return nodeHealthEntry{state: nodeStateUnhealthy}
	}

	var readyUnknown bool
	var unknownSinceUnix int64
	foundReady := false
	for _, c := range n.Status.Conditions {
		if c.Type != corev1.NodeReady {
			continue
		}
		foundReady = true
		switch c.Status {
		case corev1.ConditionTrue:
			// Ready; check custom unhealthy conditions below.
		case corev1.ConditionFalse:
			return nodeHealthEntry{state: nodeStateUnhealthy}
		case corev1.ConditionUnknown:
			if c.LastTransitionTime.IsZero() {
				return nodeHealthEntry{state: nodeStateUnhealthy}
			}
			readyUnknown = true
			unknownSinceUnix = c.LastTransitionTime.UnixNano()
		default:
			return nodeHealthEntry{state: nodeStateUnhealthy}
		}
		break
	}
	if !foundReady {
		return nodeHealthEntry{state: nodeStateUnhealthy}
	}

	hasCond, condSinceUnix := r.latestUnhealthyConditionUnix(n)
	if readyUnknown {
		return nodeHealthEntry{
			state:            nodeStateUnknown,
			hasUnhealthyCond: hasCond,
			unknownSinceUnix: unknownSinceUnix,
			condSinceUnix:    condSinceUnix,
		}
	}
	if hasCond {
		return nodeHealthEntry{
			state:            nodeStateConditionUnhealthy,
			hasUnhealthyCond: true,
			condSinceUnix:    condSinceUnix,
		}
	}
	return nodeHealthEntry{state: nodeStateHealthy}
}

func (e nodeHealthEntry) isHardUnhealthyAt(now time.Time) bool {
	switch e.state {
	case nodeStateUnhealthy:
		return true
	case nodeStateUnknown:
		return now.Sub(time.Unix(0, e.unknownSinceUnix)) > nodeUnknownGrace
	default:
		return false
	}
}

func conditionAppliesToPod(condSinceUnix int64, p *corev1.Pod) bool {
	if condSinceUnix == 0 || p == nil || p.CreationTimestamp.IsZero() {
		return true
	}
	return condSinceUnix >= p.CreationTimestamp.UnixNano()
}

func entryHealthAt(e nodeHealthEntry, now time.Time) (unhealthy bool, unknownWait time.Duration) {
	return entryHealthForPod(e, now, nil, false)
}

func entryHealthForPod(
	e nodeHealthEntry,
	now time.Time,
	pod *corev1.Pod,
	proactive bool,
) (unhealthy bool, unknownWait time.Duration) {
	switch e.state {
	case nodeStateHealthy:
		return false, 0
	case nodeStateUnhealthy:
		return true, 0
	case nodeStateConditionUnhealthy:
		if !proactive || conditionAppliesToPod(e.condSinceUnix, pod) {
			return true, 0
		}
		return false, 0
	case nodeStateUnknown:
		since := time.Unix(0, e.unknownSinceUnix)
		if now.Sub(since) > nodeUnknownGrace {
			return true, 0
		}
		if e.hasUnhealthyCond && (!proactive || conditionAppliesToPod(e.condSinceUnix, pod)) {
			return true, 0
		}
		rem := since.Add(nodeUnknownGrace).Sub(now) + time.Second
		return false, max(rem, time.Second)
	default:
		return true, 0
	}
}

func (r *TrainTaskReconciler) isNodeUnhealthy(n *corev1.Node, now time.Time) bool {
	unhealthy, _ := entryHealthAt(r.classifyNode(n), now)
	return unhealthy
}

func nodeReadyStatus(n *corev1.Node) corev1.ConditionStatus {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status
		}
	}
	return ""
}

func (r *TrainTaskReconciler) upsertNodeHealth(n *corev1.Node) {
	if n == nil || n.Name == "" {
		return
	}
	next := r.classifyNode(n)
	if prev, ok := r.nodeHealthSnap.Load(n.Name); ok && prev.(nodeHealthEntry) == next {
		return
	}
	r.nodeHealthSnap.Store(n.Name, next)
}

func (r *TrainTaskReconciler) deleteNodeHealth(name string) {
	if name != "" {
		r.nodeHealthSnap.Delete(name)
	}
}

func (r *TrainTaskReconciler) nodeHealthTransitionPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			n, ok := e.Object.(*corev1.Node)
			if !ok {
				return false
			}
			if r.nodeHealthSnapEnabled {
				r.upsertNodeHealth(n)
			}
			return r.isNodeUnhealthy(n, r.now()) || nodeReadyStatus(n) == corev1.ConditionUnknown
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return false
			}
			if r.nodeHealthSnapEnabled {
				r.upsertNodeHealth(newNode)
			}
			now := r.now()
			oldEntry := r.classifyNode(oldNode)
			newEntry := r.classifyNode(newNode)
			oldUnhealthy, _ := entryHealthAt(oldEntry, now)
			newUnhealthy, _ := entryHealthAt(newEntry, now)
			if !oldUnhealthy && newUnhealthy {
				return true
			}
			oldHard := oldEntry.isHardUnhealthyAt(now)
			newHard := newEntry.isHardUnhealthyAt(now)
			if !oldHard && newHard {
				return true
			}
			if !oldHard && newEntry.hasUnhealthyCond && newEntry.condSinceUnix > oldEntry.condSinceUnix {
				return true
			}
			// Enqueue on transition into Ready=Unknown so affected tasks schedule a
			// RequeueAfter timer for the 1-minute grace expiry even if no further Node updates arrive.
			return nodeReadyStatus(oldNode) != corev1.ConditionUnknown && nodeReadyStatus(newNode) == corev1.ConditionUnknown
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if r.nodeHealthSnapEnabled {
				if n, ok := e.Object.(*corev1.Node); ok {
					r.deleteNodeHealth(n.Name)
				}
			}
			return true
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

func (r *TrainTaskReconciler) mapNodeToTasks(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.listTasksOnNode(ctx, obj.GetName())
}

func (r *TrainTaskReconciler) checkNodeHealthEntry(
	ctx context.Context,
	nodeName string,
) (nodeHealthEntry, bool) {
	if raw, ok := r.nodeHealthSnap.Load(nodeName); ok {
		return raw.(nodeHealthEntry), true
	}
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			return nodeHealthEntry{state: nodeStateUnhealthy}, true
		}
		return nodeHealthEntry{}, false
	}
	return r.classifyNode(&node), true
}

func (r *TrainTaskReconciler) excludeUnhealthyPodNodes(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	pods []*corev1.Pod,
	now time.Time,
	proactive bool,
	delta *roundMetricDelta,
) (foundUnhealthy bool, minUnknownWait time.Duration) {
	var settledBuf [8]string
	settledSlice := settledBuf[:0]
	var settledMap map[string]struct{}
	if len(pods) > len(settledBuf) {
		settledMap = make(map[string]struct{}, min(len(pods), 64))
	}
	isSettled := func(name string) bool {
		if settledMap != nil {
			_, done := settledMap[name]
			return done
		}
		return slices.Contains(settledSlice, name)
	}
	markSettled := func(name string) {
		if settledMap != nil {
			settledMap[name] = struct{}{}
		} else {
			settledSlice = append(settledSlice, name)
		}
	}

	var condCache map[string]nodeHealthEntry
	for _, p := range pods {
		nodeName := p.Spec.NodeName
		if nodeName == "" || isSettled(nodeName) {
			continue
		}

		var entry nodeHealthEntry
		var ok bool
		if condCache != nil {
			entry, ok = condCache[nodeName]
		}
		if !ok {
			entry, ok = r.checkNodeHealthEntry(ctx, nodeName)
			if !ok {
				markSettled(nodeName)
				continue
			}
		}

		unhealthy, wait := entryHealthForPod(entry, now, p, proactive)
		if unhealthy {
			r.excludeNode(task, nodeName, delta)
			foundUnhealthy = true
			markSettled(nodeName)
			continue
		}
		if wait > 0 && (minUnknownWait == 0 || wait < minUnknownWait) {
			minUnknownWait = wait
		}
		if proactive && entry.hasUnhealthyCond {
			// Another pod on the same node may have an earlier CreationTimestamp that
			// predates entry.condSinceUnix; cache the entry and keep checking later pods.
			if condCache == nil {
				condCache = make(map[string]nodeHealthEntry, 4)
			}
			condCache[nodeName] = entry
			continue
		}
		markSettled(nodeName)
	}
	return foundUnhealthy, minUnknownWait
}

// excludeNode adds node to status.excludedNodes using an independent FIFO cap
// for auto-excluded nodes so user-pinned spec.excludedNodes never starve auto-exclusion.
func (r *TrainTaskReconciler) excludeNode(task *trainingv1alpha1.TrainTask, node string, delta *roundMetricDelta) {
	if slices.Contains(task.Status.ExcludedNodes, node) {
		return
	}
	isUserPinned := slices.Contains(task.Spec.ExcludedNodes, node)
	if !isUserPinned {
		var autoCount int
		firstAutoIdx := -1
		for i, existing := range task.Status.ExcludedNodes {
			if !slices.Contains(task.Spec.ExcludedNodes, existing) {
				autoCount++
				if firstAutoIdx < 0 {
					firstAutoIdx = i
				}
			}
		}
		if autoCount >= maxAutoExcludedNodes && firstAutoIdx >= 0 {
			task.Status.ExcludedNodes = slices.Delete(task.Status.ExcludedNodes, firstAutoIdx, firstAutoIdx+1)
		}
	}
	task.Status.ExcludedNodes = append(task.Status.ExcludedNodes, node)
	delta.deferEvent(corev1.EventTypeWarning, "NodeExcluded",
		fmt.Sprintf("node %s excluded for the rest of run %d", node, task.Spec.RunID))
}

const (
	// EvidenceSourceAnnotation marks a SuspectedNodeFault event's evidence provenance so
	// external node-health consumers can treat tenant-reported evidence accordingly.
	EvidenceSourceAnnotation = "training.scclabs.dev/evidence-source"
	// EvidenceSourceTenantPod is the provenance of evidence derived from tenant-controlled
	// container output (termination message or logs).
	EvidenceSourceTenantPod = "tenant-pod"
)

// reportSuspectedNode emits a standardized SuspectedNodeFault Kubernetes Warning Event
// carrying a Related Node reference so external node-health systems can consume it purely via K8s Events.
// Evidence originates from tenant-controlled container output, so the event identifies the
// originating task and carries the tenant-pod provenance annotation.
func (r *TrainTaskReconciler) reportSuspectedNode(
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	nodeName, source, reason, evidence string,
	delta *roundMetricDelta,
) {
	if nodeName == "" {
		return
	}
	redacted := naming.RedactAndTruncateTail(evidence, maxFailureSummaryLen)
	relatedNode := &corev1.Node{
		APIVersion: "v1", Kind: "Node",
		Name: nodeName,
	}
	taskRef := ""
	if task != nil {
		taskRef = fmt.Sprintf(" task=%s/%s", task.Namespace, task.Name)
	}
	delta.deferAnnotatedRelatedEvent(
		relatedNode,
		map[string]string{EvidenceSourceAnnotation: EvidenceSourceTenantPod},
		corev1.EventTypeWarning,
		"SuspectedNodeFault",
		fmt.Sprintf("node=%s%s source=%s reason=%s run=%d round=%d: %s",
			nodeName, taskRef, source, reason, round.RunID, round.Round, redacted),
	)
}
