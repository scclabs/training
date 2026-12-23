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

package render

import (
	"maps"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func effectiveTopology(
	task *trainingv1alpha1.TrainTask,
	rr resolvedRole,
) (topoKey string, required, unconstrained bool) {
	topo := rr.topology
	if topo == nil && task != nil {
		topo = task.Spec.Topology
	}
	if topo == nil {
		return "", false, false
	}
	if topo.Unconstrained {
		return "", false, true
	}
	if topo.Required != "" {
		return topo.Required, true, false
	}
	if topo.Preferred != "" {
		return topo.Preferred, false, false
	}
	return "", false, false
}

func effectiveSpreadPolicy(
	task *trainingv1alpha1.TrainTask,
	rr resolvedRole,
	useHostNetwork bool,
) trainingv1alpha1.SpreadPolicy {
	if useHostNetwork {
		return trainingv1alpha1.SpreadPolicyRequired
	}
	if rr.spreadPolicy != "" {
		return rr.spreadPolicy
	}
	if task != nil && task.Spec.SpreadPolicy != "" {
		return task.Spec.SpreadPolicy
	}
	return trainingv1alpha1.SpreadPolicyPreferred
}

func rdmaResource(opts Options) (corev1.ResourceName, resource.Quantity) {
	count := int64(1)
	if opts.RDMAPerWorker > 0 {
		count = int64(opts.RDMAPerWorker)
	}
	return corev1.ResourceName(opts.RDMAResourceName), *resource.NewQuantity(count, resource.DecimalSI)
}

func roleNodeSelector(selector map[string]string) map[string]string {
	if len(selector) == 0 {
		return nil
	}
	return maps.Clone(selector)
}

// roleTolerations injects tolerations ONLY for resources actually requested by the role
// (matched via pre-compiled TolerationByResource), so pure-CPU roles never tolerate GPU node taints.
func roleTolerations(
	res corev1.ResourceList,
	userTols []corev1.Toleration,
	compiled *compiledOptions,
) []corev1.Toleration {
	var auto []corev1.Toleration
	if len(res) > 0 && len(compiled.tolerations) > 0 {
		for i := range compiled.tolerations {
			entry := &compiled.tolerations[i]
			if qty, ok := res[entry.resName]; ok && qty.Sign() > 0 {
				auto = append(auto, entry.tol)
			}
		}
	}
	return mergeTolerations(auto, userTols)
}

func affinity(
	task *trainingv1alpha1.TrainTask,
	r Round,
	rr resolvedRole,
	totalWorkers int32,
	queueEnabled, useHostNetwork bool,
) *corev1.Affinity {
	a := &corev1.Affinity{}
	roundSelector := &metav1.LabelSelector{
		MatchLabels: map[string]string{
			InstanceLabel: task.Name,
			RunIDLabel:    strconv.Itoa(int(r.RunID)),
			RoundLabel:    strconv.Itoa(int(r.Round)),
		},
	}

	if useHostNetwork && totalWorkers > 1 {
		// HostNetwork pods across any role in the same round share host ports (SSH, rendezvous),
		// so require anti-affinity across all roles in the round even for single-replica roles.
		a.PodAntiAffinity = &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				LabelSelector: roundSelector.DeepCopy(),
				TopologyKey:   HostnameLabel,
			}},
		}
	} else if rr.replicas > 1 {
		spread := effectiveSpreadPolicy(task, rr, useHostNetwork)
		if spread != trainingv1alpha1.SpreadPolicyNone {
			antiSelector := roundSelector.DeepCopy()
			antiSelector.MatchLabels[RoleLabel] = rr.name
			term := corev1.PodAffinityTerm{
				LabelSelector: antiSelector,
				TopologyKey:   HostnameLabel,
			}
			if spread == trainingv1alpha1.SpreadPolicyRequired {
				a.PodAntiAffinity = &corev1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term},
				}
			} else {
				a.PodAntiAffinity = &corev1.PodAntiAffinity{
					PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
						Weight:          100,
						PodAffinityTerm: term,
					}},
				}
			}
		}
	}

	if totalWorkers > 1 && !queueEnabled {
		if topoKey, required, unconstrained := effectiveTopology(task, rr); topoKey != "" && !unconstrained {
			topoSel := roundSelector.DeepCopy()
			topoSel.MatchLabels[TopologyGroupLabel] = topologyGroupHash(topoKey)
			term := corev1.PodAffinityTerm{
				LabelSelector: topoSel,
				TopologyKey:   topoKey,
			}
			if required {
				a.PodAffinity = &corev1.PodAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term},
				}
			} else {
				a.PodAffinity = &corev1.PodAffinity{
					PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
						Weight:          100,
						PodAffinityTerm: term,
					}},
				}
			}
		}
	}

	if len(r.ExcludedNodes) > 0 {
		a.NodeAffinity = &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      HostnameLabel,
						Operator: corev1.NodeSelectorOpNotIn,
						Values:   r.ExcludedNodes,
					}},
				}},
			},
		}
	}
	if a.PodAntiAffinity == nil && a.PodAffinity == nil && a.NodeAffinity == nil {
		return nil
	}
	return a
}
