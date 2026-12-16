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
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	k8svalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
)

func validateRoles(root *field.Path, spec *trainingv1alpha1.TrainTaskSpec) field.ErrorList {
	var errs field.ErrorList
	p := root.Child("roles")
	seen := make(map[string]bool, len(spec.Roles))
	for i := range spec.Roles {
		role := &spec.Roles[i]
		rp := p.Index(i)
		if err := naming.ValidateResourceName(role.Name); err != nil {
			errs = append(errs, field.Invalid(rp.Child("name"), role.Name, err.Error()))
		} else if seen[role.Name] {
			errs = append(errs, field.Duplicate(rp.Child("name"), role.Name))
		}
		seen[role.Name] = true
		if role.Replicas < 1 || role.Replicas > 256 {
			errs = append(errs, field.Invalid(rp.Child("replicas"), role.Replicas,
				"replicas must be between 1 and 256"))
		}
		if strings.TrimSpace(role.Image) == "" && strings.TrimSpace(spec.Image) == "" {
			errs = append(errs, field.Required(rp.Child("image"), "image is required when spec.image is empty"))
		}
		cmd := role.Command
		if len(cmd) == 0 {
			cmd = spec.Command
		}
		if len(cmd) == 0 || strings.TrimSpace(strings.Join(cmd, "")) == "" {
			errs = append(errs, field.Required(rp.Child("command"),
				"command is required when spec.command is empty"))
		}
		if role.InstanceTypeRef != "" {
			if err := naming.ValidateResourceName(role.InstanceTypeRef); err != nil {
				errs = append(errs, field.Invalid(rp.Child("instanceTypeRef"), role.InstanceTypeRef, err.Error()))
			}
		}
		if role.Resources != nil {
			errs = append(errs, validateResources(rp.Child("resources"), *role.Resources)...)
		}
		errs = append(errs, validateEnv(rp.Child("env"), role.Env)...)
		errs = append(errs, validatePorts(rp.Child("ports"), role.Ports)...)
	}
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

// validateCrossContainerExposedPorts prevents duplicate ServicePort names or
// (protocol, port) collisions across worker ports and sidecar ports on the same Service.
func validateCrossContainerExposedPorts(root *field.Path, spec *trainingv1alpha1.TrainTaskSpec) field.ErrorList {
	if len(spec.Sidecars) == 0 {
		return nil
	}
	checkGroup := func(workerPorts []trainingv1alpha1.ContainerPortSpec, isLeader bool) field.ErrorList {
		var errs field.ErrorList
		seenName := make(map[string]bool, len(workerPorts)+len(spec.Sidecars))
		seenNum := make(map[string]bool, len(workerPorts)+len(spec.Sidecars))
		for _, cp := range workerPorts {
			if !cp.Expose {
				continue
			}
			seenName[cp.Name] = true
			seenNum[fmt.Sprintf("%s/%d", normalizeProtocol(cp.Protocol), cp.ContainerPort)] = true
		}
		for si, sc := range spec.Sidecars {
			if sc.LeaderOnly && !isLeader {
				continue
			}
			for pi, cp := range sc.Ports {
				if !cp.Expose {
					continue
				}
				pp := root.Child("sidecars").Index(si).Child("ports").Index(pi)
				if seenName[cp.Name] {
					errs = append(errs, field.Duplicate(pp.Child("name"), cp.Name))
				}
				seenName[cp.Name] = true
				key := fmt.Sprintf("%s/%d", normalizeProtocol(cp.Protocol), cp.ContainerPort)
				if seenNum[key] {
					errs = append(errs, field.Duplicate(pp.Child("containerPort"), cp.ContainerPort))
				}
				seenNum[key] = true
			}
		}
		return errs
	}

	if len(spec.Roles) == 0 {
		return checkGroup(spec.Ports, true)
	}
	var errs field.ErrorList
	for i := range spec.Roles {
		errs = append(errs, checkGroup(spec.Roles[i].Ports, i == 0)...)
	}
	return errs
}

func validateSidecars(
	p *field.Path,
	sidecars []trainingv1alpha1.SidecarSpec,
	inits []trainingv1alpha1.InitContainerSpec,
) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[string]bool, len(sidecars)+len(inits))
	for _, ic := range inits {
		seen[ic.Name] = true
	}
	maxCPU := resource.MustParse("8")
	maxMem := resource.MustParse("32Gi")
	for i, sc := range sidecars {
		sp := p.Index(i)
		if err := naming.ValidateResourceName(sc.Name); err != nil {
			errs = append(errs, field.Invalid(sp.Child("name"), sc.Name, err.Error()))
		} else if sc.Name == ReservedContainerNode || sc.Name == ReservedContainerPreflight {
			errs = append(errs, field.Forbidden(sp.Child("name"),
				"sidecar name collides with reserved container name"))
		} else if seen[sc.Name] {
			errs = append(errs, field.Duplicate(sp.Child("name"), sc.Name))
		}
		seen[sc.Name] = true
		if strings.TrimSpace(sc.Image) == "" {
			errs = append(errs, field.Required(sp.Child("image"), "image is required"))
		}
		if len(sc.Command) == 0 || strings.TrimSpace(strings.Join(sc.Command, "")) == "" {
			errs = append(errs, field.Required(sp.Child("command"), "command is required"))
		}
		if sc.CPU != "" {
			if qty, err := resource.ParseQuantity(sc.CPU); err != nil || qty.Sign() <= 0 || qty.Cmp(maxCPU) > 0 {
				errs = append(errs, field.Invalid(sp.Child("cpu"), sc.CPU,
					"sidecar cpu must be > 0 and <= 8"))
			}
		}
		if sc.Memory != "" {
			if qty, err := resource.ParseQuantity(sc.Memory); err != nil || qty.Sign() <= 0 || qty.Cmp(maxMem) > 0 {
				errs = append(errs, field.Invalid(sp.Child("memory"), sc.Memory,
					"sidecar memory must be > 0 and <= 32Gi"))
			}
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
		} else if ic.Name == ReservedContainerNode || ic.Name == ReservedContainerPreflight {
			errs = append(errs, field.Forbidden(ip.Child("name"),
				"initContainer name collides with reserved container name"))
		} else if seen[ic.Name] {
			errs = append(errs, field.Duplicate(ip.Child("name"), ic.Name))
		}
		seen[ic.Name] = true
		if strings.TrimSpace(ic.Image) == "" {
			errs = append(errs, field.Required(ip.Child("image"), "image is required"))
		}
		if len(ic.Command) == 0 || strings.TrimSpace(strings.Join(ic.Command, "")) == "" {
			errs = append(errs, field.Required(ip.Child("command"), "command is required"))
		}
		errs = append(errs, validateEnv(ip.Child("env"), ic.Env)...)
		errs = append(errs, validateEnvFrom(ip.Child("envFrom"), ic.EnvFrom)...)
	}
	return errs
}

func validatePreflight(p *field.Path, pf *trainingv1alpha1.PreflightCheckSpec) field.ErrorList {
	if pf == nil {
		return nil
	}
	var errs field.ErrorList
	if pf.TimeoutSeconds != 0 && (pf.TimeoutSeconds < 10 || pf.TimeoutSeconds > 600) {
		errs = append(errs, field.Invalid(p.Child("timeoutSeconds"), pf.TimeoutSeconds,
			"must be between 10 and 600"))
	}
	if strings.ContainsRune(pf.CustomCommand, '\x00') {
		errs = append(errs, field.Invalid(p.Child("customCommand"), "", "must not contain NUL bytes"))
	}
	return errs
}

func validateDebug(p *field.Path, d *trainingv1alpha1.DebugSpec) field.ErrorList {
	if d == nil {
		return nil
	}
	if d.RetainOnFailureSeconds != 0 &&
		(d.RetainOnFailureSeconds < 60 || d.RetainOnFailureSeconds > 14400) {
		return field.ErrorList{field.Invalid(
			p.Child("retainOnFailureSeconds"),
			d.RetainOnFailureSeconds,
			"must be 0 or between 60 and 14400",
		)}
	}
	return nil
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
	checkPos := func(fieldName, raw string) {
		if raw == "" {
			return
		}
		qty, err := resource.ParseQuantity(raw)
		if err != nil {
			errs = append(errs, field.Invalid(resPath.Child(fieldName), raw,
				fmt.Sprintf("invalid quantity: %v", err)))
		} else if qty.Sign() <= 0 {
			errs = append(errs, field.Invalid(resPath.Child(fieldName), raw,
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
