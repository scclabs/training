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

func effectiveGPUResourceName(flavor *FlavorShape, opts Options) corev1.ResourceName {
	if flavor != nil && flavor.GPUResourceName != "" {
		return corev1.ResourceName(flavor.GPUResourceName)
	}
	if opts.GPUResourceName != "" {
		return corev1.ResourceName(opts.GPUResourceName)
	}
	return GPUKey
}

func effectiveTopology(task *trainingv1alpha1.TrainTask, flavor *FlavorShape) (string, bool) {
	if task != nil && task.Spec.Topology != nil {
		if task.Spec.Topology.Required != "" {
			return task.Spec.Topology.Required, true
		}
		if task.Spec.Topology.Preferred != "" {
			return task.Spec.Topology.Preferred, false
		}
	}
	if flavor != nil && flavor.TopologyDomain != "" {
		return flavor.TopologyDomain, false
	}
	return "", false
}

func rdmaResource(opts Options) (corev1.ResourceName, resource.Quantity) {
	key := RDMAKey
	if opts.RDMAResourceName != "" {
		key = corev1.ResourceName(opts.RDMAResourceName)
	}
	count := int64(1)
	if opts.RDMAPerWorker > 0 {
		count = int64(opts.RDMAPerWorker)
	}
	return key, *resource.NewQuantity(count, resource.DecimalSI)
}

func roleNodeSelector(gpuType string, selector map[string]string, opts Options) map[string]string {
	out := map[string]string{}
	if gpuType != "" {
		out[gpuLabel(opts)] = gpuType
	}
	maps.Copy(out, selector)
	if len(out) == 0 {
		return nil
	}
	return out
}

func roleTolerations(
	capType trainingv1alpha1.CapacityType,
	userTols []corev1.Toleration,
	opts Options,
) []corev1.Toleration {
	keys := opts.GPUTolerationKeys
	if len(keys) == 0 {
		keys = []string{"nvidia.com/gpu"}
	}
	out := make([]corev1.Toleration, 0, len(keys)+len(opts.SpotTolerationKeys)+len(userTols))
	for _, k := range keys {
		out = append(out, corev1.Toleration{
			Key:      k,
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		})
	}
	if capType == trainingv1alpha1.CapacitySpot {
		for _, k := range opts.SpotTolerationKeys {
			if k == "" {
				continue
			}
			out = append(out, corev1.Toleration{
				Key:      k,
				Operator: corev1.TolerationOpExists,
				Effect:   corev1.TaintEffectNoSchedule,
			})
		}
	}
	return append(out, userTols...)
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

	// Anti-affinity spreads pods of the same role across distinct hosts when replicas > 1.
	// Standalone GPU workloads and hostNetwork RDMA pods enforce hard anti-affinity.
	// Queued non-hostNetwork workloads and CPU-only multi-role workloads use soft
	// anti-affinity (weight 100) so Kueue TAS hostname topology assignments (which pack
	// sub-node GPU pods onto one host for locality) never deadlock against hard anti-affinity.
	if rr.replicas > 1 {
		antiSelector := roundSelector.DeepCopy()
		if len(task.Spec.Roles) > 0 {
			antiSelector.MatchLabels[RoleLabel] = rr.name
		}
		term := corev1.PodAffinityTerm{
			LabelSelector: antiSelector,
			TopologyKey:   HostnameLabel,
		}
		useSoft := (len(task.Spec.Roles) > 0 && rr.resources.GPUsPerWorker == 0) ||
			(queueEnabled && !useHostNetwork)
		if useSoft {
			a.PodAntiAffinity = &corev1.PodAntiAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
					Weight:          100,
					PodAffinityTerm: term,
				}},
			}
		} else {
			a.PodAntiAffinity = &corev1.PodAntiAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term},
			}
		}
	}

	if totalWorkers > 1 && !queueEnabled {
		if topoKey, required := effectiveTopology(task, rr.flavor); topoKey != "" {
			term := corev1.PodAffinityTerm{
				LabelSelector: roundSelector.DeepCopy(),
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

func gpuLabel(opts Options) string {
	if opts.GPULabel == "" {
		return GPULabel
	}
	return opts.GPULabel
}

func parseQuantityOrDefault(s string, fallback resource.Quantity) resource.Quantity {
	if s == "" {
		return fallback.DeepCopy()
	}
	q, err := resource.ParseQuantity(s)
	if err != nil {
		return fallback.DeepCopy()
	}
	return q
}
