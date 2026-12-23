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

package enhancer

import (
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

// BuildJobSetServices renders enhancer-managed ClusterIP Services for exposed ports declared
// on an external JobSet via enhance.training.scclabs.dev/expose-ports.
func BuildJobSetServices(js *jobsetv1alpha2.JobSet, specs []ExposedPortSpec) []*corev1.Service {
	if js == nil || len(specs) == 0 {
		return nil
	}

	type groupKey struct {
		role   string
		target string
	}
	var order []groupKey
	grouped := make(map[groupKey][]corev1.ServicePort, len(specs))
	for _, s := range specs {
		k := groupKey{role: s.Role, target: s.Target}
		if _, exists := grouped[k]; !exists {
			order = append(order, k)
		}
		sp := corev1.ServicePort{
			Name:       s.Name,
			Port:       s.Port,
			TargetPort: intstr.FromInt32(s.Port),
			Protocol:   corev1.ProtocolTCP,
		}
		if s.AppProtocol != "" {
			ap := s.AppProtocol
			sp.AppProtocol = &ap
		}
		grouped[k] = append(grouped[k], sp)
	}

	owner := metav1.OwnerReference{
		APIVersion:         jobsetv1alpha2.GroupVersion.String(),
		Kind:               "JobSet",
		Name:               js.Name,
		UID:                js.UID,
		Controller:         new(false),
		BlockOwnerDeletion: new(false),
	}

	nonIndexedRoles := make(map[string]bool, len(js.Spec.ReplicatedJobs))
	for i := range js.Spec.ReplicatedJobs {
		rj := &js.Spec.ReplicatedJobs[i]
		if rj.Template.Spec.CompletionMode != nil && *rj.Template.Spec.CompletionMode == batchv1.NonIndexedCompletion {
			nonIndexedRoles[rj.Name] = true
		}
	}

	svcs := make([]*corev1.Service, 0, len(order))
	for _, k := range order {
		suffix := k.role + "-svc"
		if k.target == "All" {
			suffix = k.role + "-svc-all"
		}
		svcName := naming.QualifiedName(js.Name, suffix)
		selector := map[string]string{
			jobsetv1alpha2.JobSetNameKey:        js.Name,
			jobsetv1alpha2.ReplicatedJobNameKey: k.role,
		}
		if k.target == targetLeader {
			selector[jobsetv1alpha2.JobIndexKey] = "0"
			if !nonIndexedRoles[k.role] {
				selector[batchv1.JobCompletionIndexAnnotation] = "0"
			}
		}
		svcs = append(svcs, &corev1.Service{
			Name:            svcName,
			Namespace:       js.Namespace,
			OwnerReferences: []metav1.OwnerReference{owner},
			Labels: map[string]string{
				"app.kubernetes.io/name":      "training",
				"app.kubernetes.io/component": "enhancer-endpoint",
				render.ManagedByLabel:         ManagedByValue,
				EnhancedJobSetLabel:           js.Name,
				render.RoleLabel:              k.role,
			},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: selector,
				Ports:    grouped[k],
			},
		})
	}
	return svcs
}
