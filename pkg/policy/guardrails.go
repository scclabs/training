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
	"strings"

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
	AllowHostPath             bool
	AllowCustomServiceAccount bool
	DefaultServiceAccount     string
	DeniedPriorityClasses     []string
	AllowedRuntimeClasses     []string
	AllowedSchedulers         []string
}

var forbiddenCapabilities = map[string]struct{}{
	"ALL":                {},
	"SYS_ADMIN":          {},
	"SYS_PTRACE":         {},
	"SYS_MODULE":         {},
	"SYS_CHROOT":         {},
	"SYS_RAWIO":          {},
	"SYS_BOOT":           {},
	"SYS_RESOURCE":       {},
	"SYS_TIME":           {},
	"NET_ADMIN":          {},
	"DAC_OVERRIDE":       {},
	"DAC_READ_SEARCH":    {},
	"SETUID":             {},
	"SETGID":             {},
	"MKNOD":              {},
	"MAC_ADMIN":          {},
	"MAC_OVERRIDE":       {},
	"AUDIT_CONTROL":      {},
	"SYSLOG":             {},
	"BPF":                {},
	"PERFMON":            {},
	"CHECKPOINT_RESTORE": {},
}

// ValidatePodSpec enforces operator security guardrails on a standard Kubernetes PodSpec.
// Note that /dev/shm is explicitly permitted (when backed by EmptyDir) because distributed
// training workloads (PyTorch, NCCL, Ray, MPI) commonly mount shared-memory volumes.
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
	if !opts.AllowCustomServiceAccount {
		if isForbiddenServiceAccount(spec.ServiceAccountName, opts.DefaultServiceAccount) {
			errs = append(errs, field.Forbidden(p.Child("serviceAccountName"),
				"custom serviceAccountName is disabled by operator policy"))
		}
		if isForbiddenServiceAccount(spec.DeprecatedServiceAccount, opts.DefaultServiceAccount) {
			errs = append(errs, field.Forbidden(p.Child("serviceAccount"),
				"custom serviceAccount is disabled by operator policy"))
		}
	}

	volByName := make(map[string]*corev1.Volume, len(spec.Volumes))
	for i := range spec.Volumes {
		v := &spec.Volumes[i]
		volByName[v.Name] = v
		if !opts.AllowHostPath && v.HostPath != nil {
			errs = append(errs, field.Forbidden(p.Child("volumes").Index(i).Child("hostPath"),
				"hostPath volumes are forbidden by operator policy"))
		}
	}

	if !opts.AllowPrivileged && spec.SecurityContext != nil {
		if spec.SecurityContext.SELinuxOptions != nil && spec.SecurityContext.SELinuxOptions.Type == "spc_t" {
			errs = append(errs, field.Forbidden(p.Child("securityContext", "seLinuxOptions", "type"),
				"SELinux type spc_t is forbidden by operator policy"))
		}
	}

	if opts.RequireNonRoot {
		errs = append(errs, validatePodNonRoot(spec, p)...)
	}

	errs = append(errs, validateContainers(spec.InitContainers, p.Child("initContainers"), volByName, opts)...)
	errs = append(errs, validateContainers(spec.Containers, p.Child("containers"), volByName, opts)...)
	return errs
}

func isForbiddenServiceAccount(sa, defaultSA string) bool {
	return sa != "" && sa != "default" && sa != defaultSA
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

func validateContainers(
	containers []corev1.Container,
	p *field.Path,
	volByName map[string]*corev1.Volume,
	opts GuardrailOptions,
) field.ErrorList {
	var errs field.ErrorList
	for i := range containers {
		c := &containers[i]
		cp := p.Index(i)
		if !opts.AllowHostNetwork {
			for pi, port := range c.Ports {
				if port.HostPort != 0 {
					errs = append(errs, field.Forbidden(cp.Child("ports").Index(pi).Child("hostPort"),
						"hostPort is forbidden when hostNetwork is disabled by operator policy"))
				}
			}
		}
		if !opts.AllowPrivileged && c.SecurityContext != nil {
			sc := c.SecurityContext
			if sc.Privileged != nil && *sc.Privileged {
				errs = append(errs, field.Forbidden(cp.Child("securityContext", "privileged"),
					"privileged containers are forbidden by operator policy"))
			}
			if sc.AllowPrivilegeEscalation != nil && *sc.AllowPrivilegeEscalation {
				errs = append(errs, field.Forbidden(cp.Child("securityContext", "allowPrivilegeEscalation"),
					"allowPrivilegeEscalation=true is forbidden by operator policy"))
			}
			if sc.ProcMount != nil && *sc.ProcMount == corev1.UnmaskedProcMount {
				errs = append(errs, field.Forbidden(cp.Child("securityContext", "procMount"),
					"unmasked procMount is forbidden by operator policy"))
			}
			if sc.SELinuxOptions != nil && sc.SELinuxOptions.Type == "spc_t" {
				errs = append(errs, field.Forbidden(cp.Child("securityContext", "seLinuxOptions", "type"),
					"SELinux type spc_t is forbidden by operator policy"))
			}
			if sc.Capabilities != nil {
				for ci, capName := range sc.Capabilities.Add {
					norm := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(string(capName))), "CAP_")
					if _, bad := forbiddenCapabilities[norm]; bad {
						errs = append(errs, field.Forbidden(
							cp.Child("securityContext", "capabilities", "add").Index(ci),
							fmt.Sprintf("capability %q is forbidden by operator policy", capName)))
					}
				}
			}
		}
		for mi, vm := range c.VolumeMounts {
			if isForbiddenExternalMountPath(vm, volByName) {
				errs = append(errs, field.Forbidden(cp.Child("volumeMounts").Index(mi).Child("mountPath"),
					fmt.Sprintf("cannot mount over kernel pseudo-filesystem or reserved path %q", vm.MountPath)))
			}
		}
	}
	return errs
}

func isPathEqualOrUnder(candidate, base string) bool {
	return candidate == base || strings.HasPrefix(candidate, base+"/")
}

const runtimeSSHKeysPath = naming.PlatformRuntimePath + "/ssh-keys"

func isForbiddenExternalMountPath(vm corev1.VolumeMount, volByName map[string]*corev1.Volume) bool {
	if vm.MountPath == "" {
		return false
	}
	cleaned := path.Clean(vm.MountPath)
	if cleaned == "/" {
		return true
	}
	if isPathEqualOrUnder(cleaned, naming.PlatformShmPath) {
		if v, ok := volByName[vm.Name]; ok {
			return v == nil || v.EmptyDir == nil
		}
		return len(volByName) > 0
	}
	if naming.PathOverlaps(cleaned, naming.PlatformRuntimePath) {
		// Permit only operator-injected training-runtime (EmptyDir at exact runtime path)
		// and training-ssh-key (read-only Secret at ssh-keys subdir); reject parent shadowing
		// (e.g. /var or /var/run) and arbitrary sub-path hijacking (e.g. /var/run/training/bin).
		switch vm.Name {
		case naming.RuntimeVolumeName:
			if cleaned != naming.PlatformRuntimePath {
				return true
			}
			if v, ok := volByName[vm.Name]; ok {
				return v == nil || v.EmptyDir == nil
			}
			return len(volByName) > 0
		case naming.SSHKeyVolumeName:
			if !vm.ReadOnly || !isPathEqualOrUnder(cleaned, runtimeSSHKeysPath) {
				return true
			}
			if v, ok := volByName[vm.Name]; ok {
				return v == nil || v.Secret == nil
			}
			return len(volByName) > 0
		default:
			return true
		}
	}
	for _, forbidden := range []string{"/proc", "/sys", "/dev"} {
		if naming.PathOverlaps(cleaned, forbidden) {
			return true
		}
	}
	return false
}
