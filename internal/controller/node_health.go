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
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/naming"
)

const maxFailureSummaryLen = 2048

// NodeReportGVK identifies the optional cluster-scoped nodehealth NodeReport resource.
var NodeReportGVK = schema.GroupVersionKind{
	Group: "nodehealth.scclabs.dev", Version: "v1alpha1", Kind: "NodeReport",
}

// +kubebuilder:rbac:groups=nodehealth.scclabs.dev,resources=nodereports,verbs=create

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

// isNodeUnhealthy reports whether the node fails the standard NodeReady check
// or matches any operator-configured unhealthy condition or taint rule.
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

// nodeHealthTransitionPredicate triggers TrainTask reconciliation only when a
// Node newly turns unhealthy or is deleted, avoiding noisy heartbeat wakeups.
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
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return true
		},
		GenericFunc: func(_ event.GenericEvent) bool {
			return false
		},
	}
}

// mapNodeToTasks enqueues active TrainTasks that have at least one worker placed on the Node,
// using O(1) FieldIndexer lookups when registered on the Manager.
func (r *TrainTaskReconciler) mapNodeToTasks(ctx context.Context, obj client.Object) []reconcile.Request {
	nodeName := obj.GetName()
	if nodeName == "" {
		return nil
	}
	var list trainjobv1alpha1.TrainTaskList
	if r.UseFieldIndex {
		if err := r.List(ctx, &list, client.MatchingFields{WorkerNodeIndexField: nodeName}); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			tk := &list.Items[i]
			if tk.Status.Phase.IsTerminal() {
				continue
			}
			out = append(out, reconcile.Request{
				NamespacedName: client.ObjectKeyFromObject(tk),
			})
		}
		return out
	}

	if err := r.List(ctx, &list); err != nil {
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		tk := &list.Items[i]
		if tk.Status.Phase.IsTerminal() {
			continue
		}
		for _, w := range tk.Status.Workers {
			if w.Node == nodeName {
				out = append(out, reconcile.Request{
					NamespacedName: client.ObjectKeyFromObject(tk),
				})
				break
			}
		}
	}
	return out
}

// extractFailureSummary returns the termination message of the container that
// failed first in the round.
func extractFailureSummary(pods []corev1.Pod) string {
	summary, _ := extractFirstFailure(pods)
	return summary
}

// extractFirstFailure returns the truncated termination message and hosting
// node name of the container that failed earliest in the round.
func extractFirstFailure(pods []corev1.Pod) (string, string) {
	var (
		best     string
		bestNode string
		bestTime time.Time
		found    bool
	)
	for i := range pods {
		for _, cs := range pods[i].Status.ContainerStatuses {
			term := cs.State.Terminated
			if term == nil {
				continue
			}
			if term.ExitCode == 0 && pods[i].Status.Phase != corev1.PodFailed {
				continue
			}
			msg := strings.TrimSpace(term.Message)
			if msg == "" {
				continue
			}
			finished := term.FinishedAt.Time
			if found && (finished.IsZero() || (!bestTime.IsZero() && !finished.Before(bestTime))) {
				continue
			}
			best, bestNode, bestTime, found = msg, pods[i].Spec.NodeName, finished, true
		}
	}
	return truncateSummary(best), bestNode
}

// greyFaultMarkers lists case-insensitive error substrings that indicate
// suspected node-level hardware or collective transport grey failures rather
// than ordinary user script errors.
var greyFaultMarkers = []string{
	"nccl",
	"watchdog",
	"ecc error",
	"uncorrectable",
	"xid",
	"cuda error: hardware",
	"ibv_",
	"mlx5",
	"rdma",
	// AMD ROCm / RCCL heterogeneous hardware & collective markers.
	"rccl",
	"hip error",
	"gpu reset",
	// Huawei Ascend CANN / HCCL heterogeneous hardware & collective markers.
	"hccl",
	"aicore error",
	"hbm ecc",
}

// isSuspectedHardwareOrCommFault reports whether summary contains hardware or
// collective communication timeout indicators warranting node quarantine & diagnosis.
func isSuspectedHardwareOrCommFault(summary string) bool {
	if summary == "" {
		return false
	}
	lower := strings.ToLower(summary)
	for _, marker := range greyFaultMarkers {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// fileSuspectedNodeReport submits a cluster-scoped Suspected NodeReport via
// unstructured client when nodehealth is installed, silently skipping when the
// NodeReport CRD is absent or reporting is disabled.
func (r *TrainTaskReconciler) fileSuspectedNodeReport(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	round render.Round,
	nodeName, source, reason, evidence string,
) {
	if r.DisableNodeReporting || nodeName == "" {
		return
	}
	if err := naming.ValidateResourceName(nodeName); err != nil {
		return
	}
	evidence = truncateSummary(evidence)
	reportName := naming.QualifiedName(
		fmt.Sprintf("%s-%s-r%d-%d", task.Namespace, task.Name, round.RunID, round.Round),
		nodeName,
	)
	report := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": NodeReportGVK.GroupVersion().String(),
		"kind":       NodeReportGVK.Kind,
		"metadata": map[string]any{
			"name": reportName,
			"labels": map[string]any{
				render.ManagedByLabel: render.ManagedByValue,
				render.TaskLabel:      task.Name,
			},
		},
		"spec": map[string]any{
			"nodeName": nodeName,
			"severity": "Suspected",
			"source":   source,
			"taskRef":  task.Namespace + "/" + task.Name,
			"reason":   reason,
			"evidence": evidence,
		},
	}}
	if err := r.Create(ctx, report); err != nil {
		if apierrors.IsAlreadyExists(err) || meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
			return
		}
		log.FromContext(ctx).V(1).Info("Failed to submit NodeReport",
			"trainTask", task.Name, "node", nodeName, "err", err)
	}
}

func truncateSummary(msg string) string {
	if len(msg) <= maxFailureSummaryLen {
		return msg
	}
	cut := len(msg) - maxFailureSummaryLen
	for cut < len(msg) && !utf8.RuneStart(msg[cut]) {
		cut++
	}
	msg = msg[cut:]
	if idx := strings.IndexByte(msg, '\n'); idx >= 0 && idx < len(msg)-1 {
		msg = msg[idx+1:]
	}
	return "..." + msg
}
