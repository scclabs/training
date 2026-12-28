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
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

// NodeUnknownGrace is the grace period before NodeReady=Unknown triggers NodeFailure.
const NodeUnknownGrace = time.Minute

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

// NodeHealthEntry is a compact immutable snapshot of a Node's health classification.
type NodeHealthEntry struct {
	state            nodeHealthState
	hasUnhealthyCond bool
	unknownSinceUnix int64
	condSinceUnix    int64
}

// HasUnhealthyCondition reports whether a custom unhealthy NodeCondition is active.
func (e NodeHealthEntry) HasUnhealthyCondition() bool { return e.hasUnhealthyCond }

// IsHardUnhealthyAt reports whether the node is deterministically unhealthy (taint, Ready=False, or Unknown > grace).
func (e NodeHealthEntry) IsHardUnhealthyAt(now time.Time) bool {
	switch e.state {
	case nodeStateUnhealthy:
		return true
	case nodeStateUnknown:
		return now.Sub(time.Unix(0, e.unknownSinceUnix)) > NodeUnknownGrace
	default:
		return false
	}
}

// UnknownExpiredAt reports whether the node is NodeReady=Unknown beyond the grace period.
func (e NodeHealthEntry) UnknownExpiredAt(now time.Time) bool {
	return e.state == nodeStateUnknown && now.Sub(time.Unix(0, e.unknownSinceUnix)) > NodeUnknownGrace
}

func conditionAppliesToPod(condSinceUnix int64, p *corev1.Pod) bool {
	if condSinceUnix == 0 || p == nil || p.CreationTimestamp.IsZero() {
		return true
	}
	return condSinceUnix >= p.CreationTimestamp.UnixNano()
}

// EntryHealthAt evaluates e at time now without pod-creation timestamp gating.
func EntryHealthAt(e NodeHealthEntry, now time.Time) (unhealthy bool, unknownWait time.Duration) {
	return EntryHealthForPod(e, now, nil, false)
}

// EntryHealthForPod evaluates e for pod at time now. When proactive is true, pre-existing
// unhealthy custom conditions that predated pod creation do not proactively abort healthy pods.
func EntryHealthForPod(
	e NodeHealthEntry,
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
		if now.Sub(since) > NodeUnknownGrace {
			return true, 0
		}
		if e.hasUnhealthyCond && (!proactive || conditionAppliesToPod(e.condSinceUnix, pod)) {
			return true, 0
		}
		rem := since.Add(NodeUnknownGrace).Sub(now) + time.Second
		return false, max(rem, time.Second)
	default:
		return true, 0
	}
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

// NodeHealthTracker classifies Nodes and maintains an optional lock-free snapshot map
// populated synchronously by Node watch predicates.
type NodeHealthTracker struct {
	ConditionRules []NodeConditionRule
	TaintRules     []NodeTaintRule

	snap        sync.Map
	snapEnabled bool
}

// EnableSnapshot turns on synchronous snapshot updates from watch predicates.
func (t *NodeHealthTracker) EnableSnapshot() {
	t.snapEnabled = true
}

func (t *NodeHealthTracker) hasUnhealthyTaint(n *corev1.Node) bool {
	for _, rule := range t.TaintRules {
		for _, taint := range n.Spec.Taints {
			if taint.Key == rule.Key && (!rule.HasValue || taint.Value == rule.Value) {
				return true
			}
		}
	}
	return false
}

func (t *NodeHealthTracker) latestUnhealthyConditionUnix(n *corev1.Node) (matched bool, latestUnix int64) {
	for _, rule := range t.ConditionRules {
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

// ClassifyNode computes the compact NodeHealthEntry for node n.
func (t *NodeHealthTracker) ClassifyNode(n *corev1.Node) NodeHealthEntry {
	if t.hasUnhealthyTaint(n) {
		return NodeHealthEntry{state: nodeStateUnhealthy}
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
		case corev1.ConditionFalse:
			return NodeHealthEntry{state: nodeStateUnhealthy}
		case corev1.ConditionUnknown:
			if c.LastTransitionTime.IsZero() {
				return NodeHealthEntry{state: nodeStateUnhealthy}
			}
			readyUnknown = true
			unknownSinceUnix = c.LastTransitionTime.UnixNano()
		default:
			return NodeHealthEntry{state: nodeStateUnhealthy}
		}
		break
	}
	if !foundReady {
		return NodeHealthEntry{state: nodeStateUnhealthy}
	}

	hasCond, condSinceUnix := t.latestUnhealthyConditionUnix(n)
	if readyUnknown {
		return NodeHealthEntry{
			state:            nodeStateUnknown,
			hasUnhealthyCond: hasCond,
			unknownSinceUnix: unknownSinceUnix,
			condSinceUnix:    condSinceUnix,
		}
	}
	if hasCond {
		return NodeHealthEntry{
			state:            nodeStateConditionUnhealthy,
			hasUnhealthyCond: true,
			condSinceUnix:    condSinceUnix,
		}
	}
	return NodeHealthEntry{state: nodeStateHealthy}
}

// IsNodeUnhealthy reports whether node n is unhealthy at time now.
func (t *NodeHealthTracker) IsNodeUnhealthy(n *corev1.Node, now time.Time) bool {
	unhealthy, _ := EntryHealthAt(t.ClassifyNode(n), now)
	return unhealthy
}

// Upsert stores the latest NodeHealthEntry for n into the lock-free snapshot.
func (t *NodeHealthTracker) Upsert(n *corev1.Node) {
	if n == nil || n.Name == "" {
		return
	}
	next := t.ClassifyNode(n)
	if prev, ok := t.snap.Load(n.Name); ok && prev.(NodeHealthEntry) == next {
		return
	}
	t.snap.Store(n.Name, next)
}

// Delete removes name from the lock-free snapshot.
func (t *NodeHealthTracker) Delete(name string) {
	if name != "" {
		t.snap.Delete(name)
	}
}

// CheckEntry fetches nodeName's health entry from the lock-free snapshot, falling back to reader.
func (t *NodeHealthTracker) CheckEntry(ctx context.Context, reader client.Reader, nodeName string) (NodeHealthEntry, bool) {
	if raw, ok := t.snap.Load(nodeName); ok {
		return raw.(NodeHealthEntry), true
	}
	if reader == nil {
		return NodeHealthEntry{}, false
	}
	var node corev1.Node
	if err := reader.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			return NodeHealthEntry{state: nodeStateUnhealthy}, true
		}
		return NodeHealthEntry{}, false
	}
	return t.ClassifyNode(&node), true
}

// NodeReadyStatus returns the status of NodeReady on n.
func NodeReadyStatus(n *corev1.Node) corev1.ConditionStatus {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status
		}
	}
	return ""
}

// TransitionPredicate updates the lock-free snapshot and triggers reconciliation only on
// unhealthy or Ready=Unknown transitions.
func (t *NodeHealthTracker) TransitionPredicate(nowFn func() time.Time) predicate.Predicate {
	return t.transitionPredicate(nowFn, true)
}

// WatchOnlyTransitionPredicate triggers reconciliation on unhealthy or Ready=Unknown
// transitions without mutating the shared snapshot, preventing cross-informer listener races
// when multiple controllers share one NodeHealthTracker.
func (t *NodeHealthTracker) WatchOnlyTransitionPredicate(nowFn func() time.Time) predicate.Predicate {
	return t.transitionPredicate(nowFn, false)
}

func (t *NodeHealthTracker) transitionPredicate(nowFn func() time.Time, mutateSnap bool) predicate.Predicate {
	if nowFn == nil {
		nowFn = time.Now
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			n, ok := e.Object.(*corev1.Node)
			if !ok {
				return false
			}
			if mutateSnap && t.snapEnabled {
				t.Upsert(n)
			}
			return t.IsNodeUnhealthy(n, nowFn()) || NodeReadyStatus(n) == corev1.ConditionUnknown
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return false
			}
			if mutateSnap && t.snapEnabled {
				t.Upsert(newNode)
			}
			now := nowFn()
			oldEntry := t.ClassifyNode(oldNode)
			newEntry := t.ClassifyNode(newNode)
			oldUnhealthy, _ := EntryHealthAt(oldEntry, now)
			newUnhealthy, _ := EntryHealthAt(newEntry, now)
			if !oldUnhealthy && newUnhealthy {
				return true
			}
			oldHard := oldEntry.IsHardUnhealthyAt(now)
			newHard := newEntry.IsHardUnhealthyAt(now)
			if !oldHard && newHard {
				return true
			}
			if !oldHard && newEntry.hasUnhealthyCond && newEntry.condSinceUnix > oldEntry.condSinceUnix {
				return true
			}
			return NodeReadyStatus(oldNode) != corev1.ConditionUnknown && NodeReadyStatus(newNode) == corev1.ConditionUnknown
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if mutateSnap && t.snapEnabled {
				if n, ok := e.Object.(*corev1.Node); ok {
					t.Delete(n.Name)
				}
			}
			return true
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}
