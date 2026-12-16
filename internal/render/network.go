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
	"fmt"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
)

// TaskServices returns ClusterIP Services and status ServiceEndpoints for any
// exposed container/sidecar ports on the active round.
func TaskServices(task *trainingv1alpha1.TrainTask, r Round) ([]*corev1.Service, []trainingv1alpha1.ServiceEndpoint) {
	roles := resolveRoles(task, r)
	var svcs []*corev1.Service
	var endpoints []trainingv1alpha1.ServiceEndpoint

	for _, rr := range roles {
		var svcPorts []corev1.ServicePort
		addPort := func(p trainingv1alpha1.ContainerPortSpec) {
			if !p.Expose {
				return
			}
			proto := p.Protocol
			if proto == "" {
				proto = corev1.ProtocolTCP
			}
			svcPorts = append(svcPorts, corev1.ServicePort{
				Name:       p.Name,
				Port:       p.ContainerPort,
				TargetPort: intstr.FromInt32(p.ContainerPort),
				Protocol:   proto,
			})
		}
		for _, p := range rr.ports {
			addPort(p)
		}
		for _, sc := range task.Spec.Sidecars {
			if sc.LeaderOnly && !rr.isLeader {
				continue
			}
			for _, p := range sc.Ports {
				addPort(p)
			}
		}
		if len(svcPorts) == 0 {
			continue
		}

		suffix := "svc"
		if len(task.Spec.Roles) > 0 {
			suffix = rr.name + "-svc"
		}
		svcName := naming.QualifiedName(task.Name, suffix)
		selector := map[string]string{
			TaskLabel:  task.Name,
			RunIDLabel: strconv.Itoa(int(r.RunID)),
			RoundLabel: strconv.Itoa(int(r.Round)),
			RoleLabel:  rr.name,
			"batch.kubernetes.io/job-completion-index": "0",
		}
		svc := &corev1.Service{
			Name:      svcName,
			Namespace: task.Namespace,
			Labels: map[string]string{
				appNameLabel:      appNameValue,
				appComponentLabel: "endpoint",
				TaskLabel:         task.Name,
				RoleLabel:         rr.name,
				ManagedByLabel:    ManagedByValue,
			},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: selector,
				Ports:    svcPorts,
			},
		}
		svcs = append(svcs, svc)
		for _, sp := range svcPorts {
			scheme := "http"
			if sp.Protocol == corev1.ProtocolUDP {
				scheme = "udp"
			}
			endpoints = append(endpoints, trainingv1alpha1.ServiceEndpoint{
				Name:        sp.Name,
				Role:        rr.name,
				ServiceName: svcName,
				Port:        sp.Port,
				Protocol:    sp.Protocol,
				URL:         fmt.Sprintf("%s://%s.%s.svc:%d", scheme, svcName, task.Namespace, sp.Port),
			})
		}
	}
	return svcs, endpoints
}

// TaskNetworkPolicy builds a per-task NetworkPolicy restricting worker ingress
// to peer workers of the same TrainTask (plus same-namespace / allowlisted
// namespace access to explicitly exposed service ports) and blocking egress to
// link-local and cloud metadata endpoints.
func TaskNetworkPolicy(task *trainingv1alpha1.TrainTask, opts ...Options) *networkingv1.NetworkPolicy {
	var opt Options
	if len(opts) > 0 {
		opt = opts[0]
	}
	name := naming.QualifiedName(task.Name, "netpol")
	selector := map[string]string{
		TaskLabel:      task.Name,
		ManagedByLabel: ManagedByValue,
	}
	ingress := []networkingv1.NetworkPolicyIngressRule{{
		From: []networkingv1.NetworkPolicyPeer{{
			PodSelector: &metav1.LabelSelector{MatchLabels: selector},
		}},
	}}
	var exposedPorts []networkingv1.NetworkPolicyPort
	addExposed := func(ports []trainingv1alpha1.ContainerPortSpec) {
		for _, p := range ports {
			if !p.Expose {
				continue
			}
			proto := p.Protocol
			if proto == "" {
				proto = corev1.ProtocolTCP
			}
			port := intstr.FromInt32(p.ContainerPort)
			exposedPorts = append(exposedPorts, networkingv1.NetworkPolicyPort{
				Protocol: &proto,
				Port:     &port,
			})
		}
	}
	addExposed(task.Spec.Ports)
	for i := range task.Spec.Roles {
		addExposed(task.Spec.Roles[i].Ports)
	}
	for i := range task.Spec.Sidecars {
		addExposed(task.Spec.Sidecars[i].Ports)
	}
	if len(exposedPorts) > 0 {
		// Restrict exposed ports to same-namespace pods by default plus any
		// operator-allowlisted ingress/gateway namespaces, preventing cross-tenant RCE.
		fromPeers := []networkingv1.NetworkPolicyPeer{{
			PodSelector: &metav1.LabelSelector{},
		}}
		for _, ns := range opt.ExposedPortIngressNamespaces {
			if ns == "" {
				continue
			}
			fromPeers = append(fromPeers, networkingv1.NetworkPolicyPeer{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"kubernetes.io/metadata.name": ns},
				},
			})
		}
		ingress = append(ingress, networkingv1.NetworkPolicyIngressRule{
			From:  fromPeers,
			Ports: exposedPorts,
		})
	}
	return &networkingv1.NetworkPolicy{
		Name:      name,
		Namespace: task.Namespace,
		Labels: map[string]string{
			appNameLabel:      appNameValue,
			appComponentLabel: "network-isolation",
			TaskLabel:         task.Name,
			ManagedByLabel:    ManagedByValue,
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: selector},
			PolicyTypes: []networkingv1.PolicyType{
				networkingv1.PolicyTypeIngress,
				networkingv1.PolicyTypeEgress,
			},
			Ingress: ingress,
			Egress: []networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{
					{
						IPBlock: &networkingv1.IPBlock{
							CIDR: "0.0.0.0/0",
							Except: []string{
								"169.254.0.0/16",     // Link-local & AWS/GCP/Azure/Volcengine/Tencent metadata
								"100.100.100.200/32", // Alibaba Cloud metadata
							},
						},
					},
					{
						IPBlock: &networkingv1.IPBlock{
							CIDR: "::/0",
							Except: []string{
								"fd00:ec2::254/128", // AWS IPv6 IMDS
								"fe80::/10",         // IPv6 link-local
							},
						},
					},
				},
			}},
		},
	}
}
