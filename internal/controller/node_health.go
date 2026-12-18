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
	"github.com/scclabs/training/internal/core"
	"github.com/scclabs/training/internal/render"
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

func (r *TrainTaskReconciler) isNodeUnhealthy(n *corev1.Node, now time.Time) bool {
	if nodeUnhealthy(n, now) {
		return true
	}
	for _, rule := range r.UnhealthyNodeConditions {
		for _, c := range n.Status.Conditions {
			if c.Type == rule.Type && c.Status == rule.UnhealthyStatus {
				return true
			}
		}
	}
	for _, rule := range r.UnhealthyNodeTaints {
		for _, t := range n.Spec.Taints {
			if t.Key == rule.Key && (!rule.HasValue || t.Value == rule.Value) {
				return true
			}
		}
	}
	return false
}

func (r *TrainTaskReconciler) nodeHealthTransitionPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			n, ok := e.Object.(*corev1.Node)
			return ok && r.isNodeUnhealthy(n, r.now())
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return false
			}
			now := r.now()
			return !r.isNodeUnhealthy(oldNode, now) && r.isNodeUnhealthy(newNode, now)
		},
		DeleteFunc:  func(_ event.DeleteEvent) bool { return true },
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

func (r *TrainTaskReconciler) mapNodeToTasks(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.listTasksOnNode(ctx, obj.GetName())
}

func (r *TrainTaskReconciler) excludeUnhealthyPodNodes(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	pods []corev1.Pod,
	now time.Time,
	delta *roundMetricDelta,
) bool {
	foundUnhealthy := false
	seen := make(map[string]struct{}, len(pods))
	for i := range pods {
		nodeName := pods[i].Spec.NodeName
		if nodeName == "" {
			continue
		}
		if _, done := seen[nodeName]; done {
			continue
		}
		seen[nodeName] = struct{}{}
		var node corev1.Node
		if err := r.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				r.excludeNode(task, nodeName, delta)
				foundUnhealthy = true
			}
			continue
		}
		if r.isNodeUnhealthy(&node, now) {
			r.excludeNode(task, nodeName, delta)
			foundUnhealthy = true
		}
	}
	return foundUnhealthy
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

func nodeUnhealthy(n *corev1.Node, now time.Time) bool {
	for _, c := range n.Status.Conditions {
		if c.Type != corev1.NodeReady {
			continue
		}
		switch c.Status {
		case corev1.ConditionTrue:
			return false
		case corev1.ConditionFalse:
			return true
		case corev1.ConditionUnknown:
			if c.LastTransitionTime.IsZero() {
				return true
			}
			return now.Sub(c.LastTransitionTime.Time) > nodeUnknownGrace
		}
	}
	return true
}

// reportSuspectedNode emits a standardized SuspectedNodeFault K8s Event (with Related: Node)
// and defers any optional FaultSink submission until after the status patch commits.
func (r *TrainTaskReconciler) reportSuspectedNode(
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	nodeName, source, reason, evidence string,
	delta *roundMetricDelta,
) {
	if nodeName == "" {
		return
	}
	redacted := redactAndTruncate(evidence)
	relatedNode := &corev1.Node{
		APIVersion: "v1", Kind: "Node",
		Name: nodeName,
	}
	delta.deferRelatedEvent(
		relatedNode,
		corev1.EventTypeWarning,
		"SuspectedNodeFault",
		fmt.Sprintf("node=%s source=%s reason=%s run=%d round=%d: %s",
			nodeName, source, reason, round.RunID, round.Round, redacted),
	)
	delta.deferNodeReport(core.SuspectedNodeEvent{
		TaskNamespace: task.Namespace,
		TaskName:      task.Name,
		RunID:         round.RunID,
		Round:         round.Round,
		NodeName:      nodeName,
		Source:        source,
		Reason:        reason,
		Evidence:      redacted,
	})
}
