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
