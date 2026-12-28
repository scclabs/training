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
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/diagnosis"
	"github.com/scclabs/training/internal/render"
)

// NodeConditionRule matches a NodeCondition that marks a node unhealthy.
type NodeConditionRule = diagnosis.NodeConditionRule

// NodeTaintRule matches a Node taint that marks a node unhealthy/quarantined.
type NodeTaintRule = diagnosis.NodeTaintRule

const (
	// EvidenceSourceAnnotation marks a SuspectedNodeFault event's evidence provenance.
	EvidenceSourceAnnotation = diagnosis.EvidenceSourceAnnotation
	// EvidenceSourceTenantPod is the provenance of evidence derived from tenant-controlled pods.
	EvidenceSourceTenantPod = diagnosis.EvidenceSourceTenantPod
)

// ParseNodeFaultPatterns compiles optional operator-supplied hardware/fabric fault regex patterns.
func ParseNodeFaultPatterns(entries []string) ([]*regexp.Regexp, error) {
	return diagnosis.ParseNodeFaultPatterns(entries)
}

// ParseNodeConditionRules parses flag entries into NodeConditionRules.
func ParseNodeConditionRules(entries []string) ([]NodeConditionRule, error) {
	return diagnosis.ParseNodeConditionRules(entries)
}

// ParseNodeTaintRules parses flag entries into NodeTaintRules.
func ParseNodeTaintRules(entries []string) ([]NodeTaintRule, error) {
	return diagnosis.ParseNodeTaintRules(entries)
}

func (r *TrainTaskReconciler) tracker() *diagnosis.NodeHealthTracker {
	r.trackerOnce.Do(func() {
		r.nodeTracker.ConditionRules = r.UnhealthyNodeConditions
		r.nodeTracker.TaintRules = r.UnhealthyNodeTaints
	})
	return &r.nodeTracker
}

func (r *TrainTaskReconciler) upsertNodeHealth(n *corev1.Node) {
	r.tracker().Upsert(n)
}

func (r *TrainTaskReconciler) nodeHealthTransitionPredicate() predicate.Predicate {
	return r.tracker().TransitionPredicate(r.now)
}

func (r *TrainTaskReconciler) mapNodeToTasks(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.listTasksOnNode(ctx, obj.GetName())
}

func (r *TrainTaskReconciler) excludeUnhealthyPodNodes(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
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

	trk := r.tracker()
	var condCache map[string]diagnosis.NodeHealthEntry
	for _, p := range pods {
		// Never abort or misclassify a multi-stage/multi-shard run because a node that hosted
		// an already-completed (PodSucceeded) pod scaled down or became unhealthy later.
		if p.Status.Phase == corev1.PodSucceeded || mainContainerSucceeded(p) {
			continue
		}
		nodeName := p.Spec.NodeName
		if nodeName == "" || isSettled(nodeName) {
			continue
		}

		var entry diagnosis.NodeHealthEntry
		var ok bool
		if condCache != nil {
			entry, ok = condCache[nodeName]
		}
		if !ok {
			entry, ok = trk.CheckEntry(ctx, r.Client, nodeName)
			if !ok {
				markSettled(nodeName)
				continue
			}
		}

		unhealthy, wait := diagnosis.EntryHealthForPod(entry, now, p, proactive)
		if unhealthy {
			r.excludeNode(task, nodeName, delta)
			if entry.UnknownExpiredAt(now) {
				r.reportSuspectedNode(task, round, nodeName, "training", "NodeNotReady",
					fmt.Sprintf("node %s NodeReady=Unknown exceeded %s grace period", nodeName, diagnosis.NodeUnknownGrace), delta)
			}
			foundUnhealthy = true
			markSettled(nodeName)
			continue
		}
		if wait > 0 && (minUnknownWait == 0 || wait < minUnknownWait) {
			minUnknownWait = wait
		}
		if proactive && entry.HasUnhealthyCondition() {
			if condCache == nil {
				condCache = make(map[string]diagnosis.NodeHealthEntry, 4)
			}
			condCache[nodeName] = entry
			continue
		}
		markSettled(nodeName)
	}
	return foundUnhealthy, minUnknownWait
}

// pruneExcludedNodes clamps auto-excluded (non-user-pinned) entries to maxAutoExcludedNodes
// so status.excludedNodes remains strictly O(1) bounded even across repeated spec.excludedNodes edits.
func (r *TrainTaskReconciler) pruneExcludedNodes(task *trainingv1alpha1.TrainTask) {
	if len(task.Status.ExcludedNodes) <= maxAutoExcludedNodes {
		return
	}
	var autoCount int
	for _, existing := range task.Status.ExcludedNodes {
		if !slices.Contains(task.Spec.ExcludedNodes, existing) {
			autoCount++
		}
	}
	excess := autoCount - maxAutoExcludedNodes
	if excess <= 0 {
		return
	}
	kept := make([]string, 0, len(task.Status.ExcludedNodes)-excess)
	for _, existing := range task.Status.ExcludedNodes {
		if excess > 0 && !slices.Contains(task.Spec.ExcludedNodes, existing) {
			excess--
			continue
		}
		kept = append(kept, existing)
	}
	task.Status.ExcludedNodes = kept
}

// excludeNode adds node to status.excludedNodes using an independent FIFO cap
// for auto-excluded nodes so user-pinned spec.excludedNodes never starve auto-exclusion.
func (r *TrainTaskReconciler) excludeNode(task *trainingv1alpha1.TrainTask, node string, delta *roundMetricDelta) {
	if slices.Contains(task.Status.ExcludedNodes, node) {
		return
	}
	r.pruneExcludedNodes(task)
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

// reportSuspectedNode emits a standardized SuspectedNodeFault Kubernetes Warning Event
// carrying a Related Node reference so external node-health systems can consume it purely via K8s Events.
func (r *TrainTaskReconciler) reportSuspectedNode(
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	nodeName, source, reason, evidence string,
	delta *roundMetricDelta,
) {
	if nodeName == "" {
		return
	}
	workloadTag := ""
	if task != nil {
		workloadTag = fmt.Sprintf("task=%s/%s", task.Namespace, task.Name)
	}
	extraMeta := fmt.Sprintf("run=%d round=%d", round.RunID, round.Round)
	relatedNode, anns, msg := diagnosis.BuildSuspectedNodeFaultEvent(
		nodeName, workloadTag, source, reason, extraMeta, evidence,
	)
	delta.deferAnnotatedRelatedEvent(
		relatedNode,
		anns,
		corev1.EventTypeWarning,
		diagnosis.SuspectedNodeFaultReason,
		msg,
	)
}
