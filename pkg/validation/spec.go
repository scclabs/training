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

package validation

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	k8svalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
)

var appProtocolPattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.+]*[a-z0-9])?$`)

func validateImageRef(img string, required bool) error {
	if strings.TrimSpace(img) == "" {
		if required {
			return fmt.Errorf("image is required")
		}
		return nil
	}
	if naming.HasControlOrNUL(img) || strings.ContainsAny(img, " \t\n\r") {
		return fmt.Errorf("image must not contain whitespace or control characters")
	}
	return nil
}

func validateCommandLines(cmd []string, required bool) error {
	if len(cmd) == 0 || strings.TrimSpace(strings.Join(cmd, "")) == "" {
		if required {
			return fmt.Errorf("startup command is required")
		}
		return nil
	}
	if len(cmd) > 64 {
		return fmt.Errorf("command cannot exceed 64 entries")
	}
	for _, line := range cmd {
		if strings.ContainsRune(line, '\x00') {
			return fmt.Errorf("command must not contain NUL bytes")
		}
	}
	return nil
}

func validateScriptText(script string) error {
	if len(script) > 65536 {
		return fmt.Errorf("script cannot exceed 65536 bytes")
	}
	if strings.ContainsRune(script, '\x00') {
		return fmt.Errorf("script must not contain NUL bytes")
	}
	if script != "" && strings.TrimSpace(script) == "" {
		return fmt.Errorf("script cannot be blank whitespace")
	}
	return nil
}

func validateCommandOrScript(p *field.Path, cmd []string, script string, required bool) field.ErrorList {
	var errs field.ErrorList
	hasCmd := len(cmd) > 0
	hasScript := script != ""
	if hasCmd {
		if err := validateCommandLines(cmd, true); err != nil {
			errs = append(errs, field.Invalid(p.Child("command"), "", err.Error()))
		}
	}
	if hasScript {
		if err := validateScriptText(script); err != nil {
			errs = append(errs, field.Invalid(p.Child("script"), "", err.Error()))
		}
	}
	if required && !hasCmd && !hasScript {
		errs = append(errs, field.Required(p.Child("command"), "startup command or script is required"))
	}
	return errs
}

func validateCoreEnumsAndLimits(p *field.Path, spec *trainingv1alpha1.TrainTaskSpec) field.ErrorList {
	var errs field.ErrorList
	switch spec.CompletionPolicy {
	case "", trainingv1alpha1.CompletionPolicyAll, trainingv1alpha1.CompletionPolicyLeader:
	default:
		errs = append(errs, field.Invalid(p.Child("completionPolicy"), spec.CompletionPolicy, "must be All or Leader"))
	}
	switch spec.CapacityType {
	case "", trainingv1alpha1.CapacityGuaranteed, trainingv1alpha1.CapacitySpot:
	default:
		errs = append(errs, field.Invalid(p.Child("capacityType"), spec.CapacityType, "must be Guaranteed or Spot"))
	}
	if spec.MasterPort != nil && (*spec.MasterPort < 1024 || *spec.MasterPort > 65535) {
		errs = append(errs, field.Invalid(p.Child("masterPort"), *spec.MasterPort,
			"masterPort must be between 1024 and 65535"))
	}
	if spec.TerminationGracePeriodSeconds != nil &&
		(*spec.TerminationGracePeriodSeconds < 0 || *spec.TerminationGracePeriodSeconds > 3600) {
		errs = append(errs, field.Invalid(p.Child("terminationGracePeriodSeconds"),
			*spec.TerminationGracePeriodSeconds, "must be between 0 and 3600"))
	}
	if spec.TTLSecondsAfterFinished != nil && *spec.TTLSecondsAfterFinished < 0 {
		errs = append(errs, field.Invalid(p.Child("ttlSecondsAfterFinished"),
			*spec.TTLSecondsAfterFinished, "must be >= 0"))
	}
	if spec.RunID < 0 {
		errs = append(errs, field.Invalid(p.Child("runID"), spec.RunID, "must be >= 1"))
	}
	return errs
}

func validateFaultTolerance(p *field.Path, ft trainingv1alpha1.FaultTolerance) field.ErrorList {
	var errs field.ErrorList
	if ft.MaxRestarts != nil && (*ft.MaxRestarts < 0 || *ft.MaxRestarts > 100) {
		errs = append(errs, field.Invalid(p.Child("maxRestarts"), *ft.MaxRestarts, "must be between 0 and 100"))
	}
	if ft.MaxPreemptions != nil && (*ft.MaxPreemptions < 0 || *ft.MaxPreemptions > 1000) {
		errs = append(errs, field.Invalid(p.Child("maxPreemptions"), *ft.MaxPreemptions, "must be between 0 and 1000"))
	}
	if ft.MaxNodeFailures != nil && (*ft.MaxNodeFailures < 0 || *ft.MaxNodeFailures > 1000) {
		errs = append(errs, field.Invalid(p.Child("maxNodeFailures"), *ft.MaxNodeFailures, "must be between 0 and 1000"))
	}
	if ft.QueueTimeoutSeconds != nil &&
		(*ft.QueueTimeoutSeconds < 0 || (*ft.QueueTimeoutSeconds > 0 && *ft.QueueTimeoutSeconds < 60)) {
		errs = append(errs, field.Invalid(p.Child("queueTimeoutSeconds"), *ft.QueueTimeoutSeconds,
			"must be 0 (unlimited) or >= 60"))
	}
	if ft.MaxRuntimeSeconds != nil && (*ft.MaxRuntimeSeconds < 0 ||
		(*ft.MaxRuntimeSeconds > 0 && (*ft.MaxRuntimeSeconds < 60 || *ft.MaxRuntimeSeconds > 2592000))) {
		errs = append(errs, field.Invalid(p.Child("maxRuntimeSeconds"), *ft.MaxRuntimeSeconds,
			"must be 0 (unlimited) or between 60 and 2592000"))
	}
	return errs
}

func validateRoles(root *field.Path, spec *trainingv1alpha1.TrainTaskSpec, opts Options) field.ErrorList {
	var errs field.ErrorList
	p := root.Child("roles")
	if len(spec.Roles) > 8 {
		errs = append(errs, field.TooMany(p, len(spec.Roles), 8))
	}
	seen := make(map[string]bool, len(spec.Roles))
	anyCompletionRequired := false
	hasRequiredTrue := false
	for i := range spec.Roles {
		role := &spec.Roles[i]
		rp := p.Index(i)
		errs = append(errs, validateRoleIdentity(rp, role, seen)...)
		errs = append(errs, validateRoleExecution(rp, role, spec, opts)...)
		if role.CompletionRequired != nil {
			anyCompletionRequired = true
			if *role.CompletionRequired {
				hasRequiredTrue = true
			}
		}
	}
	if anyCompletionRequired {
		if spec.CompletionPolicy == trainingv1alpha1.CompletionPolicyLeader {
			errs = append(errs, field.Invalid(root.Child("completionPolicy"), spec.CompletionPolicy,
				"cannot combine completionPolicy=Leader with role.completionRequired"))
		}
		if !hasRequiredTrue {
			errs = append(errs, field.Invalid(p, "",
				"at least one role must set completionRequired=true when role.completionRequired is used"))
		}
	}
	return errs
}

func validateRoleIdentity(rp *field.Path, role *trainingv1alpha1.RoleSpec, seen map[string]bool) field.ErrorList {
	var errs field.ErrorList
	if len(role.Name) > 32 {
		errs = append(errs, field.TooLong(rp.Child("name"), role.Name, 32))
	} else if nameErrs := k8svalidation.IsDNS1123Label(role.Name); len(nameErrs) > 0 {
		errs = append(errs, field.Invalid(rp.Child("name"), role.Name, strings.Join(nameErrs, "; ")))
	} else if naming.IsReservedRoleName(role.Name) {
		errs = append(errs, field.Forbidden(rp.Child("name"),
			"role.name collides with reserved platform environment prefixes (role, pet, pet-*)"))
	} else if seen[role.Name] {
		errs = append(errs, field.Duplicate(rp.Child("name"), role.Name))
	}
	seen[role.Name] = true
	if role.Replicas < 1 || role.Replicas > 256 {
		errs = append(errs, field.Invalid(rp.Child("replicas"), role.Replicas,
			"replicas must be between 1 and 256"))
	}
	return errs
}

func validateRoleExecution(
	rp *field.Path,
	role *trainingv1alpha1.RoleSpec,
	spec *trainingv1alpha1.TrainTaskSpec,
	opts Options,
) field.ErrorList {
	var errs field.ErrorList
	if strings.TrimSpace(role.Image) == "" && strings.TrimSpace(spec.Image) == "" {
		errs = append(errs, field.Required(rp.Child("image"), "image is required when spec.image is empty"))
	} else if role.Image != "" {
		if err := validateImageRef(role.Image, false); err != nil {
			errs = append(errs, field.Invalid(rp.Child("image"), role.Image, err.Error()))
		}
	}
	if len(role.Command) > 0 && strings.TrimSpace(role.Script) != "" {
		errs = append(errs, field.Invalid(rp.Child("script"), "", "role.command and role.script are mutually exclusive"))
	}
	roleHasExec := len(role.Command) > 0 || role.Script != ""
	if roleHasExec {
		errs = append(errs, validateCommandOrScript(rp, role.Command, role.Script, true)...)
	} else if len(spec.Command) == 0 && strings.TrimSpace(spec.Script) == "" {
		errs = append(errs, field.Required(rp.Child("command"),
			"role command or script is required when spec.command and spec.script are empty"))
	}
	if err := naming.ValidateWorkingDir(role.WorkingDir); err != nil {
		errs = append(errs, field.Invalid(rp.Child("workingDir"), role.WorkingDir, err.Error()))
	}
	if role.InstanceTypeRef != "" {
		if opts.DisallowInstanceTypeRef {
			errs = append(errs, field.Forbidden(rp.Child("instanceTypeRef"),
				"instanceTypeRef is disabled because --enable-workspace-integration is false"))
		} else if err := naming.ValidateResourceName(role.InstanceTypeRef); err != nil {
			errs = append(errs, field.Invalid(rp.Child("instanceTypeRef"), role.InstanceTypeRef, err.Error()))
		}
	}
	if role.Resources != nil {
		errs = append(errs, validateResources(rp.Child("resources"), *role.Resources)...)
	}
	errs = append(errs, validateEnv(rp.Child("env"), role.Env)...)
	errs = append(errs, validateEnvFrom(rp.Child("envFrom"), role.EnvFrom)...)
	errs = append(errs, validatePorts(rp.Child("ports"), role.Ports)...)
	return errs
}

func validatePorts(p *field.Path, ports []trainingv1alpha1.ContainerPortSpec) field.ErrorList {
	var errs field.ErrorList
	seenName := make(map[string]bool, len(ports))
	seenNum := make(map[string]bool, len(ports))
	for i, cp := range ports {
		ip := p.Index(i)
		if err := naming.ValidateResourceName(cp.Name); err != nil {
			errs = append(errs, field.Invalid(ip.Child("name"), cp.Name, err.Error()))
		} else if seenName[cp.Name] {
			errs = append(errs, field.Duplicate(ip.Child("name"), cp.Name))
		}
		seenName[cp.Name] = true
		if cp.ContainerPort < 1 || cp.ContainerPort > 65535 {
			errs = append(errs, field.Invalid(ip.Child("containerPort"), cp.ContainerPort,
				"must be between 1 and 65535"))
		}
		proto := normalizeProtocol(cp.Protocol)
		if proto != corev1.ProtocolTCP && proto != corev1.ProtocolUDP {
			errs = append(errs, field.Invalid(ip.Child("protocol"), cp.Protocol, "must be TCP or UDP"))
		}
		if cp.AppProtocol != "" {
			if len(cp.AppProtocol) > 63 || !appProtocolPattern.MatchString(cp.AppProtocol) {
				errs = append(errs, field.Invalid(ip.Child("appProtocol"), cp.AppProtocol,
					"appProtocol must be a valid protocol identifier (<=63 chars)"))
			}
		}
		switch cp.ExposeTarget {
		case "":
		case trainingv1alpha1.PortExposeTargetLeader, trainingv1alpha1.PortExposeTargetAll:
			if !cp.Expose {
				errs = append(errs, field.Invalid(ip.Child("exposeTarget"), cp.ExposeTarget,
					"exposeTarget requires expose=true"))
			}
		default:
			errs = append(errs, field.Invalid(ip.Child("exposeTarget"), cp.ExposeTarget,
				"must be Leader or All"))
		}
		key := fmt.Sprintf("%s/%d", proto, cp.ContainerPort)
		if seenNum[key] {
			errs = append(errs, field.Duplicate(ip.Child("containerPort"), cp.ContainerPort))
		}
		seenNum[key] = true
	}
	return errs
}

func normalizeProtocol(p corev1.Protocol) corev1.Protocol {
	if p == "" {
		return corev1.ProtocolTCP
	}
	return p
}

// SidecarAppliesToRole reports whether sidecar sc should run on roleName (with isLeader flag).
func SidecarAppliesToRole(sc trainingv1alpha1.SidecarSpec, roleName string, isLeader bool) bool {
	if len(sc.Roles) > 0 {
		return slices.Contains(sc.Roles, roleName)
	}
	if sc.LeaderOnly {
		return isLeader
	}
	return true
}

// validateCrossContainerExposedPorts prevents duplicate ServicePort names or
// (protocol, port) collisions across worker ports and sidecar ports on the same Service.
func validateCrossContainerExposedPorts(root *field.Path, spec *trainingv1alpha1.TrainTaskSpec) field.ErrorList {
	if len(spec.Sidecars) == 0 {
		return nil
	}
	checkGroup := func(workerPorts []trainingv1alpha1.ContainerPortSpec, roleName string, isLeader bool) field.ErrorList {
		var errs field.ErrorList
		seenName := make(map[string]bool, len(workerPorts)+len(spec.Sidecars))
		seenNum := make(map[string]bool, len(workerPorts)+len(spec.Sidecars))
		for _, cp := range workerPorts {
			if !cp.Expose {
				continue
			}
			target := cp.EffectiveExposeTarget()
			seenName[string(target)+"/"+cp.Name] = true
			seenNum[fmt.Sprintf("%s/%s/%d", target, normalizeProtocol(cp.Protocol), cp.ContainerPort)] = true
		}
		for si, sc := range spec.Sidecars {
			if !SidecarAppliesToRole(sc, roleName, isLeader) {
				continue
			}
			for pi, cp := range sc.Ports {
				if !cp.Expose {
					continue
				}
				pp := root.Child("sidecars").Index(si).Child("ports").Index(pi)
				target := cp.EffectiveExposeTarget()
				nameKey := string(target) + "/" + cp.Name
				if seenName[nameKey] {
					errs = append(errs, field.Duplicate(pp.Child("name"), cp.Name))
				}
				seenName[nameKey] = true
				numKey := fmt.Sprintf("%s/%s/%d", target, normalizeProtocol(cp.Protocol), cp.ContainerPort)
				if seenNum[numKey] {
					errs = append(errs, field.Duplicate(pp.Child("containerPort"), cp.ContainerPort))
				}
				seenNum[numKey] = true
			}
		}
		return errs
	}

	if len(spec.Roles) == 0 {
		return checkGroup(spec.Ports, "", true)
	}
	var errs field.ErrorList
	for i := range spec.Roles {
		errs = append(errs, checkGroup(spec.Roles[i].Ports, spec.Roles[i].Name, i == 0)...)
	}
	return errs
}

func validateSidecars(
	p *field.Path,
	sidecars []trainingv1alpha1.SidecarSpec,
	inits []trainingv1alpha1.InitContainerSpec,
	roles []trainingv1alpha1.RoleSpec,
) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[string]bool, len(sidecars)+len(inits))
	for _, ic := range inits {
		seen[ic.Name] = true
	}
	definedRoles := make(map[string]bool, len(roles))
	for i := range roles {
		definedRoles[roles[i].Name] = true
	}
	maxCPU := resource.MustParse("8")
	maxMem := resource.MustParse("32Gi")
	for i, sc := range sidecars {
		sp := p.Index(i)
		if err := naming.ValidateResourceName(sc.Name); err != nil {
			errs = append(errs, field.Invalid(sp.Child("name"), sc.Name, err.Error()))
		} else if sc.Name == ReservedContainerNode {
			errs = append(errs, field.Forbidden(sp.Child("name"),
				"sidecar name collides with reserved container name"))
		} else if seen[sc.Name] {
			errs = append(errs, field.Duplicate(sp.Child("name"), sc.Name))
		}
		seen[sc.Name] = true
		if err := validateImageRef(sc.Image, true); err != nil {
			errs = append(errs, field.Invalid(sp.Child("image"), sc.Image, err.Error()))
		}
		if err := validateCommandLines(sc.Command, true); err != nil {
			errs = append(errs, field.Invalid(sp.Child("command"), "", err.Error()))
		}
		if sc.CPU != nil && (sc.CPU.Sign() <= 0 || sc.CPU.Cmp(maxCPU) > 0) {
			errs = append(errs, field.Invalid(sp.Child("cpu"), sc.CPU.String(),
				"sidecar cpu must be > 0 and <= 8"))
		}
		if sc.Memory != nil && (sc.Memory.Sign() <= 0 || sc.Memory.Cmp(maxMem) > 0) {
			errs = append(errs, field.Invalid(sp.Child("memory"), sc.Memory.String(),
				"sidecar memory must be > 0 and <= 32Gi"))
		}
		if sc.LeaderOnly && len(sc.Roles) > 0 {
			errs = append(errs, field.Invalid(sp.Child("roles"), sc.Roles,
				"sidecar.leaderOnly and sidecar.roles are mutually exclusive"))
		}
		seenRole := make(map[string]bool, len(sc.Roles))
		for ri, rn := range sc.Roles {
			if len(roles) == 0 || !definedRoles[rn] {
				errs = append(errs, field.Invalid(sp.Child("roles").Index(ri), rn,
					"must reference a defined role in spec.roles[]"))
			} else if seenRole[rn] {
				errs = append(errs, field.Duplicate(sp.Child("roles").Index(ri), rn))
			}
			seenRole[rn] = true
		}
		errs = append(errs, validatePorts(sp.Child("ports"), sc.Ports)...)
		errs = append(errs, validateEnv(sp.Child("env"), sc.Env)...)
		errs = append(errs, validateEnvFrom(sp.Child("envFrom"), sc.EnvFrom)...)
	}
	return errs
}

func validateInitContainers(
	p *field.Path,
	inits []trainingv1alpha1.InitContainerSpec,
) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[string]bool, len(inits))
	for i, ic := range inits {
		ip := p.Index(i)
		if err := naming.ValidateResourceName(ic.Name); err != nil {
			errs = append(errs, field.Invalid(ip.Child("name"), ic.Name, err.Error()))
		} else if ic.Name == ReservedContainerNode {
			errs = append(errs, field.Forbidden(ip.Child("name"),
				"initContainer name collides with reserved container name"))
		} else if seen[ic.Name] {
			errs = append(errs, field.Duplicate(ip.Child("name"), ic.Name))
		}
		seen[ic.Name] = true
		if err := validateImageRef(ic.Image, true); err != nil {
			errs = append(errs, field.Invalid(ip.Child("image"), ic.Image, err.Error()))
		}
		if err := validateCommandLines(ic.Command, true); err != nil {
			errs = append(errs, field.Invalid(ip.Child("command"), "", err.Error()))
		}
		errs = append(errs, validateEnv(ip.Child("env"), ic.Env)...)
		errs = append(errs, validateEnvFrom(ip.Child("envFrom"), ic.EnvFrom)...)
	}
	return errs
}

func validateDebug(p *field.Path, d *trainingv1alpha1.DebugSpec) field.ErrorList {
	if d == nil {
		return nil
	}
	var errs field.ErrorList
	if d.RetainOnFailureSeconds != 0 &&
		(d.RetainOnFailureSeconds < 60 || d.RetainOnFailureSeconds > 14400) {
		errs = append(errs, field.Invalid(
			p.Child("retainOnFailureSeconds"),
			d.RetainOnFailureSeconds,
			"must be 0 or between 60 and 14400",
		))
	}
	if len(d.ReleaseToken) > 64 {
		errs = append(errs, field.TooLong(p.Child("releaseToken"), d.ReleaseToken, 64))
	}
	return errs
}

func validateExcludedNodes(p *field.Path, nodes []string) field.ErrorList {
	var errs field.ErrorList
	for i, n := range nodes {
		if err := naming.ValidateResourceName(n); err != nil {
			errs = append(errs, field.Invalid(p.Index(i), n, err.Error()))
		}
	}
	return errs
}

func validateResources(resPath *field.Path, res trainingv1alpha1.WorkerResources) field.ErrorList {
	var errs field.ErrorList
	if res.GPUsPerWorker != nil && *res.GPUsPerWorker < 0 {
		errs = append(errs, field.Invalid(resPath.Child("gpusPerWorker"), *res.GPUsPerWorker, "must be >= 0"))
	}
	checkPos := func(fieldName string, qty *resource.Quantity) {
		if qty == nil {
			return
		}
		if qty.Sign() <= 0 {
			errs = append(errs, field.Invalid(resPath.Child(fieldName), qty.String(),
				"must be greater than zero"))
		}
	}
	checkPos("cpu", res.CPU)
	checkPos("memory", res.Memory)
	checkPos("ephemeralStorage", res.EphemeralStorage)
	return errs
}

func validateEnv(envPath *field.Path, env []corev1.EnvVar) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[string]bool, len(env))
	for i, e := range env {
		idx := envPath.Index(i).Child("name")
		if err := naming.ValidateEnvName(e.Name); err != nil {
			switch {
			case len(e.Name) > 128:
				errs = append(errs, field.TooLong(idx, e.Name, 128))
			case naming.IsReservedEnv(e.Name):
				errs = append(errs, field.Forbidden(idx,
					"name is reserved by the platform and injected automatically"))
			default:
				errs = append(errs, field.Invalid(idx, e.Name,
					"must match [A-Za-z_][A-Za-z0-9_]*"))
			}
		}
		if seen[e.Name] {
			errs = append(errs, field.Duplicate(idx, e.Name))
		}
		seen[e.Name] = true
		if e.ValueFrom != nil {
			vfPath := envPath.Index(i).Child("valueFrom")
			if ref := e.ValueFrom.SecretKeyRef; ref != nil {
				if strings.TrimSpace(ref.Name) == "" {
					errs = append(errs, field.Required(vfPath.Child("secretKeyRef", "name"), "name is required"))
				}
				if strings.TrimSpace(ref.Key) == "" {
					errs = append(errs, field.Required(vfPath.Child("secretKeyRef", "key"), "key is required"))
				}
			}
			if ref := e.ValueFrom.ConfigMapKeyRef; ref != nil {
				if strings.TrimSpace(ref.Name) == "" {
					errs = append(errs, field.Required(vfPath.Child("configMapKeyRef", "name"), "name is required"))
				}
				if strings.TrimSpace(ref.Key) == "" {
					errs = append(errs, field.Required(vfPath.Child("configMapKeyRef", "key"), "key is required"))
				}
			}
		}
	}
	return errs
}

func validateEnvFrom(efPath *field.Path, envFrom []corev1.EnvFromSource) field.ErrorList {
	var errs field.ErrorList
	for i, src := range envFrom {
		hasCM := src.ConfigMapRef != nil
		hasSec := src.SecretRef != nil
		switch {
		case !hasCM && !hasSec:
			errs = append(errs, field.Required(efPath.Index(i),
				"must set either configMapRef or secretRef"))
		case hasCM && hasSec:
			errs = append(errs, field.Invalid(efPath.Index(i), "",
				"cannot set both configMapRef and secretRef"))
		case hasCM && strings.TrimSpace(src.ConfigMapRef.Name) == "":
			errs = append(errs, field.Required(efPath.Index(i).Child("configMapRef", "name"),
				"configMapRef.name is required"))
		case hasSec && strings.TrimSpace(src.SecretRef.Name) == "":
			errs = append(errs, field.Required(efPath.Index(i).Child("secretRef", "name"),
				"secretRef.name is required"))
		}
		if src.Prefix != "" && strings.ContainsAny(src.Prefix, "= \t\n\r") {
			errs = append(errs, field.Invalid(efPath.Index(i).Child("prefix"), src.Prefix,
				"prefix must not contain '=' or whitespace"))
		}
	}
	return errs
}

func validateImagePullSecrets(p *field.Path, secrets []corev1.LocalObjectReference) field.ErrorList {
	var errs field.ErrorList
	for i, s := range secrets {
		if strings.TrimSpace(s.Name) == "" {
			errs = append(errs, field.Required(p.Index(i).Child("name"), "name is required"))
		}
	}
	return errs
}

func validateImagePullPolicy(p *field.Path, policy corev1.PullPolicy) field.ErrorList {
	switch policy {
	case "", corev1.PullAlways, corev1.PullIfNotPresent, corev1.PullNever:
		return nil
	default:
		return field.ErrorList{field.Invalid(p, policy, "must be Always, IfNotPresent, or Never")}
	}
}

func validatePodAnnotations(p *field.Path, anns map[string]string) field.ErrorList {
	if len(anns) == 0 {
		return nil
	}
	var errs field.ErrorList
	if len(anns) > 32 {
		errs = append(errs, field.TooMany(p, len(anns), 32))
	}
	for k, v := range anns {
		if strings.HasPrefix(k, KueuePrefix) || strings.HasPrefix(k, TrainingPrefix) {
			errs = append(errs, field.Forbidden(p.Key(k),
				"reserved kueue.x-k8s.io/ and training.scclabs.dev/ prefixes are forbidden in podAnnotations"))
			continue
		}
		if keyErrs := k8svalidation.IsQualifiedName(k); len(keyErrs) > 0 {
			errs = append(errs, field.Invalid(p.Key(k), k, strings.Join(keyErrs, "; ")))
		}
		if strings.ContainsRune(v, '\x00') {
			errs = append(errs, field.Invalid(p.Key(k), "", "annotation value must not contain NUL bytes"))
		}
	}
	return errs
}

func validateTopology(p *field.Path, topo *trainingv1alpha1.TopologySpec) field.ErrorList {
	if topo == nil {
		return nil
	}
	var errs field.ErrorList
	if topo.Required != "" && topo.Preferred != "" {
		errs = append(errs, field.Invalid(p, "", "required and preferred are mutually exclusive"))
	}
	if topo.Required != "" {
		if err := naming.ValidateTopologyKey(topo.Required); err != nil {
			errs = append(errs, field.Invalid(p.Child("required"), topo.Required, err.Error()))
		}
	}
	if topo.Preferred != "" {
		if err := naming.ValidateTopologyKey(topo.Preferred); err != nil {
			errs = append(errs, field.Invalid(p.Child("preferred"), topo.Preferred, err.Error()))
		}
	}
	return errs
}

func validateServiceAccount(p *field.Path, sa string, opts Options) field.ErrorList {
	if sa == "" {
		return nil
	}
	if !opts.AllowCustomServiceAccount {
		return field.ErrorList{field.Forbidden(p,
			"custom serviceAccountName is disabled by operator policy")}
	}
	if err := naming.ValidateResourceName(sa); err != nil {
		return field.ErrorList{field.Invalid(p, sa, err.Error())}
	}
	return nil
}

func validateRuntimeClass(p *field.Path, rc string) field.ErrorList {
	if rc == "" {
		return nil
	}
	if err := naming.ValidateResourceName(rc); err != nil {
		return field.ErrorList{field.Invalid(p, rc, err.Error())}
	}
	return nil
}
