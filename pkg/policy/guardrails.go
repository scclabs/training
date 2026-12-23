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

// Package policy provides framework-agnostic Kubernetes PodSpec security guardrails
// shared between TrainTask admission/defense-in-depth validation and the external
// open-source workload Enhancer validating webhooks.
package policy

import (
	"fmt"
	"path"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/scclabs/training/pkg/naming"
)

// GuardrailOptions configures cluster-wide PodSpec security policies enforced on
// enhanced external workloads (JobSet / Pod) without coupling to any external CRD.
type GuardrailOptions struct {
	RequireNonRoot            bool
	AllowHostNetwork          bool
	AllowHostPID              bool
	AllowHostIPC              bool
	AllowPrivileged           bool
	AllowCustomServiceAccount bool
	DefaultServiceAccount     string
	DeniedPriorityClasses     []string
	AllowedRuntimeClasses     []string
	AllowedSchedulers         []string
}

// ValidatePodSpec enforces operator security guardrails on a standard Kubernetes PodSpec.
// Note that /dev/shm is explicitly permitted because distributed training workloads
// (PyTorch, NCCL, Ray, MPI) commonly mount their own shared-memory EmptyDir volume.
func ValidatePodSpec(spec *corev1.PodSpec, p *field.Path, opts GuardrailOptions) field.ErrorList {
	if spec == nil {
		return nil
	}
	var errs field.ErrorList

	if spec.HostNetwork && !opts.AllowHostNetwork {
		errs = append(errs, field.Forbidden(p.Child("hostNetwork"),
			"hostNetwork is disabled by operator policy"))
	}
	if spec.HostPID && !opts.AllowHostPID {
		errs = append(errs, field.Forbidden(p.Child("hostPID"),
			"hostPID is forbidden by operator policy"))
	}
	if spec.HostIPC && !opts.AllowHostIPC {
		errs = append(errs, field.Forbidden(p.Child("hostIPC"),
			"hostIPC is forbidden by operator policy"))
	}
	if spec.PriorityClassName != "" && slices.Contains(opts.DeniedPriorityClasses, spec.PriorityClassName) {
		errs = append(errs, field.Forbidden(p.Child("priorityClassName"),
			fmt.Sprintf("priorityClassName %q is forbidden by operator policy", spec.PriorityClassName)))
	}
	if spec.RuntimeClassName != nil && *spec.RuntimeClassName != "" &&
		len(opts.AllowedRuntimeClasses) > 0 && !slices.Contains(opts.AllowedRuntimeClasses, *spec.RuntimeClassName) {
		errs = append(errs, field.Forbidden(p.Child("runtimeClassName"),
			fmt.Sprintf("runtimeClassName %q is not in operator allowed list", *spec.RuntimeClassName)))
	}
	if spec.SchedulerName != "" && spec.SchedulerName != corev1.DefaultSchedulerName &&
		len(opts.AllowedSchedulers) > 0 && !slices.Contains(opts.AllowedSchedulers, spec.SchedulerName) {
		errs = append(errs, field.Forbidden(p.Child("schedulerName"),
			fmt.Sprintf("schedulerName %q is not in operator allowed list", spec.SchedulerName)))
	}
	if !opts.AllowCustomServiceAccount && spec.ServiceAccountName != "" &&
		spec.ServiceAccountName != "default" && spec.ServiceAccountName != opts.DefaultServiceAccount {
		errs = append(errs, field.Forbidden(p.Child("serviceAccountName"),
			"custom serviceAccountName is disabled by operator policy"))
	}

	if opts.RequireNonRoot {
		errs = append(errs, validatePodNonRoot(spec, p)...)
	}

	errs = append(errs, validateContainers(spec.InitContainers, p.Child("initContainers"), opts)...)
	errs = append(errs, validateContainers(spec.Containers, p.Child("containers"), opts)...)
	return errs
}

func validatePodNonRoot(spec *corev1.PodSpec, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	podNonRoot := spec.SecurityContext != nil &&
		spec.SecurityContext.RunAsNonRoot != nil && *spec.SecurityContext.RunAsNonRoot
	if spec.SecurityContext != nil && spec.SecurityContext.RunAsUser != nil && *spec.SecurityContext.RunAsUser == 0 {
		errs = append(errs, field.Forbidden(p.Child("securityContext", "runAsUser"),
			"runAsUser=0 is forbidden when non-root policy is enforced"))
	}

	checkList := func(containers []corev1.Container, cp *field.Path) {
		for i := range containers {
			c := &containers[i]
			if naming.IsReservedContainerName(c.Name) && c.Name != naming.ReservedContainerNode {
				continue
			}
			sc := c.SecurityContext
			if sc != nil && sc.RunAsUser != nil && *sc.RunAsUser == 0 {
				errs = append(errs, field.Forbidden(cp.Index(i).Child("securityContext", "runAsUser"),
					"runAsUser=0 is forbidden when non-root policy is enforced"))
			}
			cNonRoot := podNonRoot
			if sc != nil && sc.RunAsNonRoot != nil {
				cNonRoot = *sc.RunAsNonRoot
			}
			if !cNonRoot {
				errs = append(errs, field.Forbidden(cp.Index(i).Child("securityContext", "runAsNonRoot"),
					"runAsNonRoot=true is required by operator policy"))
			}
		}
	}
	checkList(spec.InitContainers, p.Child("initContainers"))
	checkList(spec.Containers, p.Child("containers"))
	return errs
}

func validateContainers(containers []corev1.Container, p *field.Path, opts GuardrailOptions) field.ErrorList {
	var errs field.ErrorList
	for i := range containers {
		c := &containers[i]
		cp := p.Index(i)
		if !opts.AllowPrivileged && c.SecurityContext != nil &&
			c.SecurityContext.Privileged != nil && *c.SecurityContext.Privileged {
			errs = append(errs, field.Forbidden(cp.Child("securityContext", "privileged"),
				"privileged containers are forbidden by operator policy"))
		}
		for mi, vm := range c.VolumeMounts {
			if isForbiddenExternalMountPath(vm.MountPath, vm.Name) {
				errs = append(errs, field.Forbidden(cp.Child("volumeMounts").Index(mi).Child("mountPath"),
					fmt.Sprintf("cannot mount over kernel pseudo-filesystem or reserved path %q", vm.MountPath)))
			}
		}
	}
	return errs
}

func isForbiddenExternalMountPath(rawPath, volName string) bool {
	if rawPath == "" {
		return false
	}
	cleaned := path.Clean(rawPath)
	if cleaned == "/" {
		return true
	}
	if naming.PathOverlaps(cleaned, naming.PlatformShmPath) {
		return false
	}
	if naming.PathOverlaps(cleaned, naming.PlatformRuntimePath) {
		// Permit operator-injected training-runtime / training-ssh-key volumes.
		return volName != naming.RuntimeVolumeName && volName != naming.SSHKeyVolumeName
	}
	for _, forbidden := range []string{"/proc", "/sys", "/dev"} {
		if naming.PathOverlaps(cleaned, forbidden) {
			return true
		}
	}
	return false
}
