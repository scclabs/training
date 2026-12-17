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
	"github.com/scclabs/training/pkg/validation"
)

// TaskServices returns ClusterIP Services and status ServiceEndpoints for any
// exposed container/sidecar ports on the active round.
func TaskServices(task *trainingv1alpha1.TrainTask, r Round) ([]*corev1.Service, []trainingv1alpha1.ServiceEndpoint) {
	roles := resolveRoles(task, r)
	var svcs []*corev1.Service
	var endpoints []trainingv1alpha1.ServiceEndpoint

	for _, rr := range roles {
		var leaderPorts []corev1.ServicePort
		var allPorts []corev1.ServicePort
		addPort := func(p trainingv1alpha1.ContainerPortSpec) {
			if !p.Expose {
				return
			}
			proto := p.Protocol
			if proto == "" {
				proto = corev1.ProtocolTCP
			}
			sp := corev1.ServicePort{
				Name:       p.Name,
				Port:       p.ContainerPort,
				TargetPort: intstr.FromInt32(p.ContainerPort),
				Protocol:   proto,
			}
			if p.AppProtocol != "" {
				ap := p.AppProtocol
				sp.AppProtocol = &ap
			}
			if p.EffectiveExposeTarget() == trainingv1alpha1.PortExposeTargetAll {
				allPorts = append(allPorts, sp)
			} else {
				leaderPorts = append(leaderPorts, sp)
			}
		}
		for _, p := range rr.ports {
			addPort(p)
		}
		for _, sc := range task.Spec.Sidecars {
			if !validation.SidecarAppliesToRole(sc, rr.name, rr.isLeader) {
				continue
			}
			for _, p := range sc.Ports {
				addPort(p)
			}
		}

		emitService := func(ports []corev1.ServicePort, target trainingv1alpha1.PortExposeTarget) {
			if len(ports) == 0 {
				return
			}
			suffix := "svc"
			if target == trainingv1alpha1.PortExposeTargetAll {
				suffix = "all-svc"
			}
			if len(task.Spec.Roles) > 0 {
				suffix = rr.name + "-" + suffix
			}
			svcName := naming.QualifiedName(task.Name, suffix)
			selector := map[string]string{
				TaskLabel:  task.Name,
				RunIDLabel: strconv.Itoa(int(r.RunID)),
				RoundLabel: strconv.Itoa(int(r.Round)),
				RoleLabel:  rr.name,
			}
			if target == trainingv1alpha1.PortExposeTargetLeader {
				selector["batch.kubernetes.io/job-completion-index"] = "0"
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
					Ports:    ports,
				},
			}
			svcs = append(svcs, svc)
			for _, sp := range ports {
				appProto := ""
				if sp.AppProtocol != nil {
					appProto = *sp.AppProtocol
				}
				scheme := endpointScheme(sp.Protocol, appProto)
				endpoints = append(endpoints, trainingv1alpha1.ServiceEndpoint{
					Name:        sp.Name,
					Role:        rr.name,
					ServiceName: svcName,
					Port:        sp.Port,
					Protocol:    sp.Protocol,
					AppProtocol: appProto,
					URL:         fmt.Sprintf("%s://%s.%s.svc:%d", scheme, svcName, task.Namespace, sp.Port),
				})
			}
		}

		emitService(leaderPorts, trainingv1alpha1.PortExposeTargetLeader)
		emitService(allPorts, trainingv1alpha1.PortExposeTargetAll)
	}
	return svcs, endpoints
}

func endpointScheme(proto corev1.Protocol, appProtocol string) string {
	if appProtocol != "" {
		return appProtocol
	}
	if proto == corev1.ProtocolUDP {
		return "udp"
	}
	return "http"
}
