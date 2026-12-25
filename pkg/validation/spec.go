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
	"maps"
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

var (
	appProtocolPattern    = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)
	maxAuxCPU             = resource.MustParse("16")
	maxAuxMemory          = resource.MustParse("64Gi")
	maxAuxEphemeral       = resource.MustParse("200Gi")
	defaultAcceleratorSet = []string{"nvidia.com/gpu"}
)

// IsAcceleratorResourceName reports whether key identifies a GPU/NPU/TPU accelerator resource.
func IsAcceleratorResourceName(key corev1.ResourceName, configured []string) bool {
	if len(configured) == 0 {
		configured = defaultAcceleratorSet
	}
	ks := string(key)
	if slices.Contains(configured, ks) {
		return true
	}
	lower := strings.ToLower(ks)
	return strings.HasSuffix(lower, "/gpu") ||
		strings.HasPrefix(lower, "nvidia.com/mig-") ||
		strings.HasPrefix(lower, "huawei.com/") ||
		strings.Contains(lower, "ascend") ||
		strings.HasPrefix(lower, "habana.ai/") ||
		strings.HasPrefix(lower, "google.com/tpu")
}

// MergeResourceLists merges override onto base, returning a fresh map with deep-copied quantities.
func MergeResourceLists(base, override corev1.ResourceList) corev1.ResourceList {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	out := make(corev1.ResourceList, len(base)+len(override))
	for k, v := range base {
		out[k] = v.DeepCopy()
	}
	for k, v := range override {
		out[k] = v.DeepCopy()
	}
	return out
}

// MergeStringMaps merges override onto base, returning nil when both are empty.
func MergeStringMaps(base, override map[string]string) map[string]string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(override))
	maps.Copy(out, base)
	maps.Copy(out, override)
	return out
}

func allRolesDisableRendezvous(roles []trainingv1alpha1.RoleSpec) bool {
	if len(roles) == 0 {
		return false
	}
	for i := range roles {
		if roles[i].RendezvousScope != trainingv1alpha1.RendezvousScopeNone {
			return false
		}
	}
	return true
}

// IsRDMAResourceName reports whether key identifies an RDMA extended resource.
func IsRDMAResourceName(key corev1.ResourceName, configuredRDMA string) bool {
	ks := string(key)
	if configuredRDMA != "" && ks == configuredRDMA {
		return true
	}
	return strings.HasPrefix(ks, "rdma/") || ks == "nvidia.com/hostdev"
}

func validateImageRef(img string, required bool) error {
	if img == "" {
		if required {
			return fmt.Errorf("image is required")
		}
		return nil
	}
	if strings.TrimSpace(img) == "" {
		return fmt.Errorf("image must not be whitespace-only")
	}
	if naming.HasControlOrNUL(img) || strings.ContainsAny(img, " \t\n\r") {
		return fmt.Errorf("image must not contain whitespace or control characters")
	}
	return nil
}

func validateArgvList(items []string, fieldName string, maxItems int) error {
	if len(items) > maxItems {
		return fmt.Errorf("%s cannot exceed %d entries", fieldName, maxItems)
	}
	for _, entry := range items {
		if strings.ContainsRune(entry, '\x00') {
			return fmt.Errorf("%s must not contain NUL bytes", fieldName)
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

func validateExecutionSpec(
	p *field.Path,
	cmd, args []string,
	script string,
	required bool,
) field.ErrorList {
	var errs field.ErrorList
	hasCmd := len(cmd) > 0
	hasArgs := len(args) > 0
	hasScript := script != ""

	if hasScript && (hasCmd || hasArgs) {
		errs = append(errs, field.Invalid(p.Child("script"), "",
			"script is mutually exclusive with command and args"))
	}
	if hasCmd {
		if err := validateArgvList(cmd, "command", 64); err != nil {
			errs = append(errs, field.Invalid(p.Child("command"), "", err.Error()))
		} else if strings.TrimSpace(cmd[0]) == "" {
			errs = append(errs, field.Invalid(p.Child("command").Index(0), "", "command[0] must be non-empty"))
		}
	}
	if hasArgs {
		if err := validateArgvList(args, "args", 128); err != nil {
			errs = append(errs, field.Invalid(p.Child("args"), "", err.Error()))
		}
	}
	if hasScript {
		if err := validateScriptText(script); err != nil {
			errs = append(errs, field.Invalid(p.Child("script"), "", err.Error()))
		}
	}
	if required && !hasCmd && !hasArgs && !hasScript {
		errs = append(errs, field.Required(p.Child("command"),
			"at least one of command, args, or script is required"))
	}
	return errs
}

func validateCoreEnumsAndLimits(p *field.Path, spec *trainingv1alpha1.TrainTaskSpec) field.ErrorList {
	var errs field.ErrorList
	if len(spec.Description) > 200 {
		errs = append(errs, field.TooLong(p.Child("description"), spec.Description, 200))
	}
	if len(spec.ResumeToken) > 64 {
		errs = append(errs, field.TooLong(p.Child("resumeToken"), spec.ResumeToken, 64))
	}
	if spec.SpreadPolicy != "" {
		errs = append(errs, validateSpreadPolicyEnum(p.Child("spreadPolicy"), spec.SpreadPolicy)...)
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

func validateSpreadPolicyEnum(p *field.Path, sp trainingv1alpha1.SpreadPolicy) field.ErrorList {
	switch sp {
	case "", trainingv1alpha1.SpreadPolicyPreferred,
		trainingv1alpha1.SpreadPolicyRequired, trainingv1alpha1.SpreadPolicyNone:
		return nil
	default:
		return field.ErrorList{field.Invalid(p, sp, "must be Preferred, Required, or None")}
	}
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
	if ft.StartupTimeoutSeconds != nil && (*ft.StartupTimeoutSeconds < 60 || *ft.StartupTimeoutSeconds > 7200) {
		errs = append(errs, field.Invalid(p.Child("startupTimeoutSeconds"), *ft.StartupTimeoutSeconds,
			"must be between 60 and 7200"))
	}
	if len(ft.FastFailExitCodes) > 16 {
		errs = append(errs, field.TooMany(p.Child("fastFailExitCodes"), len(ft.FastFailExitCodes), 16))
	}
	seen := make(map[int32]bool, len(ft.FastFailExitCodes))
	for i, code := range ft.FastFailExitCodes {
		cp := p.Child("fastFailExitCodes").Index(i)
		if code < 1 || code > 255 {
			errs = append(errs, field.Invalid(cp, code, "must be between 1 and 255"))
		} else if seen[code] {
			errs = append(errs, field.Duplicate(cp, code))
		}
		seen[code] = true
	}
	return errs
}

func collectRoleNames(roles []trainingv1alpha1.RoleSpec) map[string]bool {
	out := make(map[string]bool, len(roles))
	for i := range roles {
		if roles[i].Name != "" {
			out[roles[i].Name] = true
		}
	}
	return out
}

func validateRoles(root *field.Path, spec *trainingv1alpha1.TrainTaskSpec, opts Options) field.ErrorList {
	var errs field.ErrorList
	p := root.Child("roles")
	if len(spec.Roles) == 0 {
		return append(errs, field.Required(p, "at least one role is required in spec.roles[]"))
	}
	if len(spec.Roles) > 8 {
		errs = append(errs, field.TooMany(p, len(spec.Roles), 8))
	}
	seen := make(map[string]bool, len(spec.Roles))
	for i := range spec.Roles {
		role := &spec.Roles[i]
		rp := p.Index(i)
		errs = append(errs, validateRoleIdentity(rp, role, seen)...)
		errs = append(errs, validateRoleBody(rp, role, spec, opts)...)
	}
	return errs
}

func validateRoleIdentity(rp *field.Path, role *trainingv1alpha1.RoleSpec, seen map[string]bool) field.ErrorList {
	var errs field.ErrorList
	if len(role.Name) > 24 {
		errs = append(errs, field.TooLong(rp.Child("name"), role.Name, 24))
	} else if nameErrs := k8svalidation.IsDNS1035Label(role.Name); len(nameErrs) > 0 {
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

func validateRoleBody(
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
	topHasExec := len(spec.Command) > 0 || len(spec.Args) > 0 || spec.Script != ""
	if role.HasExecutionSpec() {
		errs = append(errs, validateExecutionSpec(rp, role.Command, role.Args, role.Script, true)...)
	} else if !topHasExec {
		errs = append(errs, field.Required(rp.Child("command"),
			"role command, args, or script is required when spec.command, spec.args, and spec.script are empty"))
	}
	if err := naming.ValidateWorkingDir(role.WorkingDir); err != nil {
		errs = append(errs, field.Invalid(rp.Child("workingDir"), role.WorkingDir, err.Error()))
	} else if len(role.WorkingDir) > 512 {
		errs = append(errs, field.TooLong(rp.Child("workingDir"), role.WorkingDir, 512))
	}

	mergedRes := MergeResourceLists(spec.Resources, role.Resources)
	effRDMA := role.RDMA
	if effRDMA == nil {
		effRDMA = spec.RDMA
	}
	errs = append(errs, validateMainResources(rp.Child("resources"), role.Resources, 8, effRDMA, opts)...)
	if len(spec.Resources) > 0 && (len(role.Resources) > 0 || role.RDMA != nil) {
		errs = append(errs, validateMainResources(rp.Child("resources"), mergedRes, 16, effRDMA, opts)...)
	}

	allowRendezvous := role.RendezvousScope == trainingv1alpha1.RendezvousScopeNone
	errs = append(errs, validateRoleMechanisms(rp, role, spec, mergedRes, effRDMA, opts)...)
	errs = append(errs, validateEnv(rp.Child("env"), role.Env, allowRendezvous, 128)...)
	errs = append(errs, validateEnvFrom(rp.Child("envFrom"), role.EnvFrom, 32)...)
	errs = append(errs, validatePodLabels(rp.Child("podLabels"), role.PodLabels)...)
	errs = append(errs, validatePodAnnotations(rp.Child("podAnnotations"), role.PodAnnotations)...)
	errs = append(errs, validateNodeSelector(rp.Child("nodeSelector"), role.NodeSelector)...)
	errs = append(errs, validateTolerations(rp.Child("tolerations"), role.Tolerations)...)
	errs = append(errs, validatePorts(rp.Child("ports"), role.Ports, 16)...)
	errs = append(errs, validateTopology(rp.Child("topology"), role.Topology)...)
	errs = append(errs, validatePreStop(rp.Child("preStopCommand"), role.PreStopCommand)...)
	errs = append(errs, validateReadyCheck(rp.Child("readyCheck"), role.ReadyCheck)...)
	return errs
}

func validateRoleMechanisms(
	rp *field.Path,
	role *trainingv1alpha1.RoleSpec,
	spec *trainingv1alpha1.TrainTaskSpec,
	mergedRes corev1.ResourceList,
	effRDMA *bool,
	opts Options,
) field.ErrorList {
	var errs field.ErrorList
	errs = append(errs, validateSpreadPolicyEnum(rp.Child("spreadPolicy"), role.SpreadPolicy)...)
	switch role.RendezvousScope {
	case "", trainingv1alpha1.RendezvousScopeTask,
		trainingv1alpha1.RendezvousScopeRole, trainingv1alpha1.RendezvousScopeNone:
	default:
		errs = append(errs, field.Invalid(rp.Child("rendezvousScope"), role.RendezvousScope,
			"must be Task, Role, or None"))
	}
	switch role.RestartPolicy {
	case "", trainingv1alpha1.RoleRestartPolicyRound, trainingv1alpha1.RoleRestartPolicyPod:
	default:
		errs = append(errs, field.Invalid(rp.Child("restartPolicy"), role.RestartPolicy,
			"must be Round or Pod"))
	}
	if role.MaxPodFailures != nil {
		if role.RestartPolicy != trainingv1alpha1.RoleRestartPolicyPod {
			errs = append(errs, field.Forbidden(rp.Child("maxPodFailures"),
				"maxPodFailures is only allowed when restartPolicy is Pod"))
		} else if *role.MaxPodFailures < 1 || *role.MaxPodFailures > 100 {
			errs = append(errs, field.Invalid(rp.Child("maxPodFailures"), *role.MaxPodFailures,
				"must be between 1 and 100"))
		}
	}
	if role.Slots != nil && *role.Slots < 1 {
		errs = append(errs, field.Invalid(rp.Child("slots"), *role.Slots, "must be >= 1"))
	}
	effSpread := role.SpreadPolicy
	if effSpread == "" {
		effSpread = spec.SpreadPolicy
	}
	rdmaOn := effectiveRDMAEnabled(effRDMA, mergedRes, opts.RDMAResourceName)
	if rdmaOn && opts.AllowHostNetwork && effSpread == trainingv1alpha1.SpreadPolicyNone {
		errs = append(errs, field.Invalid(rp.Child("spreadPolicy"), effSpread,
			"spreadPolicy=None cannot be combined with hostNetwork RDMA"))
	}
	return errs
}

func effectiveRDMAEnabled(explicit *bool, res corev1.ResourceList, configuredRDMA string) bool {
	if explicit != nil {
		return *explicit
	}
	for k := range res {
		if IsRDMAResourceName(k, configuredRDMA) {
			return true
		}
	}
	return false
}

func validateLeaderAndSuccessPolicy(
	root *field.Path,
	spec *trainingv1alpha1.TrainTaskSpec,
	definedRoles map[string]bool,
) field.ErrorList {
	var errs field.ErrorList
	if spec.LeaderRole != "" && !definedRoles[spec.LeaderRole] {
		errs = append(errs, field.Invalid(root.Child("leaderRole"), spec.LeaderRole,
			"must reference a defined role in spec.roles[]"))
	}
	if sp := spec.SuccessPolicy; sp != nil {
		spp := root.Child("successPolicy")
		switch sp.Operator {
		case "", trainingv1alpha1.SuccessPolicyOperatorAll, trainingv1alpha1.SuccessPolicyOperatorAny:
		default:
			errs = append(errs, field.Invalid(spp.Child("operator"), sp.Operator, "must be All or Any"))
		}
		errs = append(errs, validateRoleRefList(spp.Child("targetRoles"), sp.TargetRoles, definedRoles)...)
	}
	return errs
}

func validateDependsOnDAG(
	rolesPath *field.Path,
	roles []trainingv1alpha1.RoleSpec,
	definedRoles map[string]bool,
) field.ErrorList {
	var errs field.ErrorList
	inDegree := make(map[string]int, len(roles))
	dependents := make(map[string][]string, len(roles))
	for i := range roles {
		inDegree[roles[i].Name] = 0
	}
	for i := range roles {
		role := &roles[i]
		dp := rolesPath.Index(i).Child("dependsOn")
		if len(role.DependsOn) > 5 {
			errs = append(errs, field.TooMany(dp, len(role.DependsOn), 5))
		}
		seenDep := make(map[string]bool, len(role.DependsOn))
		for j, dep := range role.DependsOn {
			depPath := dp.Index(j)
			switch dep.Status {
			case trainingv1alpha1.RoleDependencyReady, trainingv1alpha1.RoleDependencyComplete:
			default:
				errs = append(errs, field.Invalid(depPath.Child("status"), dep.Status,
					"must be Ready or Complete"))
			}
			switch {
			case dep.Role == role.Name:
				errs = append(errs, field.Invalid(depPath.Child("role"), dep.Role,
					"role cannot depend on itself"))
			case !definedRoles[dep.Role]:
				errs = append(errs, field.Invalid(depPath.Child("role"), dep.Role,
					"must reference a defined role in spec.roles[]"))
			case seenDep[dep.Role]:
				errs = append(errs, field.Duplicate(depPath.Child("role"), dep.Role))
			default:
				dependents[dep.Role] = append(dependents[dep.Role], role.Name)
				inDegree[role.Name]++
			}
			seenDep[dep.Role] = true
		}
	}
	if len(errs) > 0 {
		return errs
	}
	queue := make([]string, 0, len(roles))
	for i := range roles {
		if inDegree[roles[i].Name] == 0 {
			queue = append(queue, roles[i].Name)
		}
	}
	visited := 0
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		visited++
		for _, nxt := range dependents[cur] {
			inDegree[nxt]--
			if inDegree[nxt] == 0 {
				queue = append(queue, nxt)
			}
		}
	}
	if visited != len(roles) {
		errs = append(errs, field.Invalid(rolesPath, "",
			"roles[].dependsOn contains a dependency cycle"))
	}
	return errs
}

func validateMainResources(
	p *field.Path,
	res corev1.ResourceList,
	maxEntries int,
	explicitRDMA *bool,
	opts Options,
) field.ErrorList {
	if len(res) == 0 {
		return nil
	}
	var errs field.ErrorList
	if len(res) > maxEntries {
		errs = append(errs, field.TooMany(p, len(res), maxEntries))
	}
	accelCount := 0
	for k, qty := range res {
		ks := string(k)
		if keyErrs := k8svalidation.IsQualifiedName(ks); len(keyErrs) > 0 {
			errs = append(errs, field.Invalid(p.Key(ks), ks, strings.Join(keyErrs, "; ")))
			continue
		}
		if strings.HasPrefix(ks, "hugepages-") {
			errs = append(errs, field.Forbidden(p.Key(ks), "hugepages-* resources are forbidden"))
			continue
		}
		if qty.Sign() <= 0 {
			errs = append(errs, field.Invalid(p.Key(ks), qty.String(), "must be greater than zero"))
			continue
		}
		if IsAcceleratorResourceName(k, opts.GPUResourceNames) {
			accelCount++
			val, ok := qty.AsInt64()
			if !ok || qty.Cmp(*resource.NewQuantity(val, resource.DecimalSI)) != 0 {
				errs = append(errs, field.Invalid(p.Key(ks), qty.String(),
					"accelerator quantity must be a whole integer"))
			} else if val > 100000 {
				errs = append(errs, field.Invalid(p.Key(ks), qty.String(),
					"accelerator quantity must be <= 100000"))
			}
		}
		if IsRDMAResourceName(k, opts.RDMAResourceName) && explicitRDMA != nil && !*explicitRDMA {
			errs = append(errs, field.Invalid(p.Key(ks), qty.String(),
				"cannot declare explicit RDMA resource while rdma is explicitly false"))
		}
	}
	if accelCount > 1 {
		errs = append(errs, field.Invalid(p, "",
			"at most one accelerator resource type may be requested per role"))
	}
	return errs
}

func validateAuxResources(p *field.Path, res corev1.ResourceList, opts Options) field.ErrorList {
	if len(res) == 0 {
		return nil
	}
	var errs field.ErrorList
	if len(res) > 6 {
		errs = append(errs, field.TooMany(p, len(res), 6))
	}
	for k, qty := range res {
		ks := string(k)
		if keyErrs := k8svalidation.IsQualifiedName(ks); len(keyErrs) > 0 {
			errs = append(errs, field.Invalid(p.Key(ks), ks, strings.Join(keyErrs, "; ")))
			continue
		}
		if strings.HasPrefix(ks, "hugepages-") {
			errs = append(errs, field.Forbidden(p.Key(ks), "hugepages-* resources are forbidden"))
			continue
		}
		if qty.Sign() <= 0 {
			errs = append(errs, field.Invalid(p.Key(ks), qty.String(), "must be greater than zero"))
			continue
		}
		if IsAcceleratorResourceName(k, opts.GPUResourceNames) || IsRDMAResourceName(k, opts.RDMAResourceName) {
			errs = append(errs, field.Forbidden(p.Key(ks),
				"accelerator and RDMA resources are not permitted on initContainers or sidecars"))
			continue
		}
		switch k {
		case corev1.ResourceCPU:
			if qty.Cmp(maxAuxCPU) > 0 {
				errs = append(errs, field.Invalid(p.Key(ks), qty.String(), "must be <= 16"))
			}
		case corev1.ResourceMemory:
			if qty.Cmp(maxAuxMemory) > 0 {
				errs = append(errs, field.Invalid(p.Key(ks), qty.String(), "must be <= 64Gi"))
			}
		case corev1.ResourceEphemeralStorage:
			if qty.Cmp(maxAuxEphemeral) > 0 {
				errs = append(errs, field.Invalid(p.Key(ks), qty.String(), "must be <= 200Gi"))
			}
		}
	}
	return errs
}

func validateReadyCheck(p *field.Path, rc *trainingv1alpha1.ReadyCheckSpec) field.ErrorList {
	if rc == nil {
		return nil
	}
	errs := validateReadyCheckAction(p, rc)
	return append(errs, validateReadyCheckTimings(p, rc)...)
}

func validateReadyCheckAction(p *field.Path, rc *trainingv1alpha1.ReadyCheckSpec) field.ErrorList {
	var errs field.ErrorList
	kinds := 0
	if rc.TCPSocket != nil {
		kinds++
	}
	if rc.HTTPGet != nil {
		kinds++
	}
	if rc.Exec != nil {
		kinds++
	}
	if kinds != 1 {
		errs = append(errs, field.Invalid(p, "", "must specify exactly one of tcpSocket, httpGet, or exec"))
	}
	if rc.TCPSocket != nil && (rc.TCPSocket.Port < 1 || rc.TCPSocket.Port > 65535) {
		errs = append(errs, field.Invalid(p.Child("tcpSocket", "port"), rc.TCPSocket.Port,
			"must be between 1 and 65535"))
	}
	if rc.HTTPGet != nil {
		errs = append(errs, validateHTTPGetProbe(p.Child("httpGet"), rc.HTTPGet)...)
	}
	if rc.Exec != nil {
		ep := p.Child("exec", "command")
		if len(rc.Exec.Command) == 0 {
			errs = append(errs, field.Required(ep, "exec.command is required"))
		} else if err := validateArgvList(rc.Exec.Command, "command", 16); err != nil {
			errs = append(errs, field.Invalid(ep, "", err.Error()))
		}
	}
	return errs
}

func validateHTTPGetProbe(hp *field.Path, h *trainingv1alpha1.HTTPGetProbeSpec) field.ErrorList {
	var errs field.ErrorList
	if h.Port < 1 || h.Port > 65535 {
		errs = append(errs, field.Invalid(hp.Child("port"), h.Port, "must be between 1 and 65535"))
	}
	if h.Path != "" {
		if len(h.Path) > 256 {
			errs = append(errs, field.TooLong(hp.Child("path"), h.Path, 256))
		} else if !strings.HasPrefix(h.Path, "/") ||
			strings.ContainsAny(h.Path, " \t\n\r") || naming.HasControlOrNUL(h.Path) {
			errs = append(errs, field.Invalid(hp.Child("path"), h.Path,
				"must start with '/' and contain no whitespace or control characters"))
		}
	}
	if h.Scheme != "" && h.Scheme != corev1.URISchemeHTTP && h.Scheme != corev1.URISchemeHTTPS {
		errs = append(errs, field.Invalid(hp.Child("scheme"), h.Scheme, "must be HTTP or HTTPS"))
	}
	return errs
}

func validateReadyCheckTimings(p *field.Path, rc *trainingv1alpha1.ReadyCheckSpec) field.ErrorList {
	var errs field.ErrorList
	if rc.InitialDelaySeconds < 0 || rc.InitialDelaySeconds > 600 {
		errs = append(errs, field.Invalid(p.Child("initialDelaySeconds"), rc.InitialDelaySeconds,
			"must be between 0 and 600"))
	}
	if rc.PeriodSeconds != 0 && (rc.PeriodSeconds < 1 || rc.PeriodSeconds > 60) {
		errs = append(errs, field.Invalid(p.Child("periodSeconds"), rc.PeriodSeconds,
			"must be between 1 and 60"))
	}
	if rc.TimeoutSeconds != 0 && (rc.TimeoutSeconds < 1 || rc.TimeoutSeconds > 30) {
		errs = append(errs, field.Invalid(p.Child("timeoutSeconds"), rc.TimeoutSeconds,
			"must be between 1 and 30"))
	}
	if rc.FailureThreshold != 0 && (rc.FailureThreshold < 1 || rc.FailureThreshold > 360) {
		errs = append(errs, field.Invalid(p.Child("failureThreshold"), rc.FailureThreshold,
			"must be between 1 and 360"))
	}
	return errs
}

func validateHostfile(
	p *field.Path,
	hf *trainingv1alpha1.HostfileSpec,
	definedRoles map[string]bool,
) field.ErrorList {
	if hf == nil {
		return nil
	}
	var errs field.ErrorList
	switch hf.Format {
	case "", trainingv1alpha1.HostfileFormatOpenMPI,
		trainingv1alpha1.HostfileFormatPlain, trainingv1alpha1.HostfileFormatBoth:
	default:
		errs = append(errs, field.Invalid(p.Child("format"), hf.Format, "must be OpenMPI, Plain, or Both"))
	}
	errs = append(errs, validateRoleRefList(p.Child("roles"), hf.Roles, definedRoles)...)
	return errs
}

func validateSSH(
	p *field.Path,
	ssh *trainingv1alpha1.SSHSpec,
	spec *trainingv1alpha1.TrainTaskSpec,
	definedRoles map[string]bool,
	opts Options,
) field.ErrorList {
	if ssh == nil {
		return nil
	}
	var errs field.ErrorList
	if ssh.SecretName == "" {
		if opts.DisableAutoSSHSecret {
			errs = append(errs, field.Required(p.Child("secretName"),
				"secretName is required when auto SSH secret generation is disabled"))
		}
		if ssh.PrivateKeyFile != "" && ssh.PrivateKeyFile != "id_rsa" && ssh.PrivateKeyFile != "id_ed25519" {
			errs = append(errs, field.Invalid(p.Child("privateKeyFile"), ssh.PrivateKeyFile,
				"auto-generated SSH secret only provides id_rsa and id_ed25519"))
		}
		if ssh.AuthorizedKeysFile != "" && ssh.AuthorizedKeysFile != "authorized_keys" {
			errs = append(errs, field.Invalid(p.Child("authorizedKeysFile"), ssh.AuthorizedKeysFile,
				"auto-generated SSH secret only provides authorized_keys"))
		}
		if ssh.HostKeyFile != "" && ssh.HostKeyFile != "ssh_host_ed25519_key" {
			errs = append(errs, field.Invalid(p.Child("hostKeyFile"), ssh.HostKeyFile,
				"auto-generated SSH secret only provides ssh_host_ed25519_key"))
		}
	} else {
		errs = append(errs, validateDNS1123SubdomainRef(p.Child("secretName"), ssh.SecretName)...)
	}
	if ssh.Port != 0 && (ssh.Port < 1024 || ssh.Port > 65535) {
		errs = append(errs, field.Invalid(p.Child("port"), ssh.Port, "must be between 1024 and 65535"))
	}
	if len(ssh.ServerRoles) == 0 {
		errs = append(errs, field.Required(p.Child("serverRoles"), "at least one serverRole is required"))
	} else {
		errs = append(errs, validateRoleRefList(p.Child("serverRoles"), ssh.ServerRoles, definedRoles)...)
	}
	sshPort := ssh.Port
	if sshPort == 0 {
		sshPort = 2222
	}
	masterPort := int32(29500)
	if spec != nil && spec.MasterPort != nil && *spec.MasterPort > 0 {
		masterPort = *spec.MasterPort
	}
	if spec != nil && sshPort == masterPort {
		for i := range spec.Roles {
			role := &spec.Roles[i]
			if slices.Contains(ssh.ServerRoles, role.Name) &&
				role.EffectiveRendezvousScope() != trainingv1alpha1.RendezvousScopeNone {
				errs = append(errs, field.Invalid(p.Child("port"), sshPort,
					fmt.Sprintf("ssh.port %d collides with rendezvous masterPort on serverRole %q", sshPort, role.Name)))
				break
			}
		}
	}
	errs = append(errs, validateRoleRefList(p.Child("clientRoles"), ssh.ClientRoles, definedRoles)...)
	if ssh.Image != "" {
		if err := validateImageRef(ssh.Image, false); err != nil {
			errs = append(errs, field.Invalid(p.Child("image"), ssh.Image, err.Error()))
		}
	}
	checkKeyFile := func(name, val string) {
		if val == "" {
			return
		}
		if err := naming.ValidateSafeFilename(val); err != nil {
			errs = append(errs, field.Invalid(p.Child(name), val, err.Error()))
		}
	}
	checkKeyFile("privateKeyFile", ssh.PrivateKeyFile)
	checkKeyFile("authorizedKeysFile", ssh.AuthorizedKeysFile)
	checkKeyFile("hostKeyFile", ssh.HostKeyFile)
	return errs
}

// PreflightChecksApplyToRole reports whether built-in preflight checks apply to roleName.
func PreflightChecksApplyToRole(pf *trainingv1alpha1.PreflightSpec, roleName string) bool {
	if pf == nil || pf.Disabled {
		return false
	}
	if len(pf.Roles) > 0 {
		return slices.Contains(pf.Roles, roleName)
	}
	return true
}

// PreflightCommandAppliesToRole reports whether custom preflight command/script applies to roleName.
func PreflightCommandAppliesToRole(pf *trainingv1alpha1.PreflightSpec, roleName string) bool {
	if pf == nil || pf.Disabled {
		return false
	}
	if pf.Script == "" && len(pf.Command) == 0 {
		return false
	}
	if len(pf.CommandRoles) > 0 {
		return slices.Contains(pf.CommandRoles, roleName)
	}
	return PreflightChecksApplyToRole(pf, roleName)
}

func validatePreflight(
	p *field.Path,
	spec *trainingv1alpha1.TrainTaskSpec,
	definedRoles map[string]bool,
	opts Options,
) field.ErrorList {
	pf := spec.Preflight
	if pf == nil {
		return nil
	}
	var errs field.ErrorList
	if pf.TimeoutSeconds != 0 && (pf.TimeoutSeconds < 10 || pf.TimeoutSeconds > 1800) {
		errs = append(errs, field.Invalid(p.Child("timeoutSeconds"), pf.TimeoutSeconds,
			"must be between 10 and 1800"))
	}
	switch pf.FailurePolicy {
	case "", trainingv1alpha1.PreflightFailurePolicyIsolateAndRetry, trainingv1alpha1.PreflightFailurePolicyFailFast:
	default:
		errs = append(errs, field.Invalid(p.Child("failurePolicy"), pf.FailurePolicy,
			"must be IsolateAndRetry or FailFast"))
	}
	if pf.Disabled {
		if pf.Checks != nil || len(pf.Command) > 0 || len(pf.Args) > 0 || pf.Script != "" ||
			len(pf.Roles) > 0 || len(pf.CommandRoles) > 0 {
			errs = append(errs, field.Invalid(p.Child("disabled"), true,
				"disabled=true cannot be combined with checks, command, args, script, roles, or commandRoles"))
		}
		return errs
	}
	if opts.RuntimeImageDisabled {
		errs = append(errs, field.Forbidden(p,
			"spec.preflight requires built-in runtime injection (--runtime-image cannot be disabled)"))
	}
	if pf.Checks != nil {
		cp := p.Child("checks")
		if pf.Checks.MinRDMAPorts < 0 || pf.Checks.MinRDMAPorts > 32 {
			errs = append(errs, field.Invalid(cp.Child("minRDMAPorts"), pf.Checks.MinRDMAPorts,
				"must be between 1 and 32"))
		}
		if pf.Checks.MinRDMARateGbps < 0 || pf.Checks.MinRDMARateGbps > 1600 {
			errs = append(errs, field.Invalid(cp.Child("minRDMARateGbps"), pf.Checks.MinRDMARateGbps,
				"must be between 1 and 1600"))
		}
	}
	errs = append(errs, validateRoleRefList(p.Child("roles"), pf.Roles, definedRoles)...)
	errs = append(errs, validateRoleRefList(p.Child("commandRoles"), pf.CommandRoles, definedRoles)...)
	if len(pf.Args) > 0 && len(pf.Command) == 0 {
		errs = append(errs, field.Invalid(p.Child("args"), pf.Args, "preflight.args requires preflight.command"))
	}
	if len(pf.CommandRoles) > 0 && len(pf.Command) == 0 && pf.Script == "" {
		errs = append(errs, field.Invalid(p.Child("commandRoles"), pf.CommandRoles,
			"preflight.commandRoles requires preflight command or script"))
	}
	if len(pf.Script) > 32768 {
		errs = append(errs, field.TooLong(p.Child("script"), "", 32768))
	}
	errs = append(errs, validateExecutionSpec(p, pf.Command, pf.Args, pf.Script, false)...)

	for i := range spec.Roles {
		role := &spec.Roles[i]
		if !PreflightChecksApplyToRole(pf, role.Name) && !PreflightCommandAppliesToRole(pf, role.Name) {
			continue
		}
		cmd, _, script := effectiveRoleExec(spec, role)
		if script == "" && len(cmd) == 0 {
			errs = append(errs, field.Invalid(p, role.Name,
				fmt.Sprintf(
					"role %q uses implicit image ENTRYPOINT (args-only); preflight requires explicit command or script",
					role.Name,
				)))
		}
	}
	return errs
}

func validateRoleRefList(p *field.Path, refs []string, definedRoles map[string]bool) field.ErrorList {
	var errs field.ErrorList
	if len(refs) > 8 {
		errs = append(errs, field.TooMany(p, len(refs), 8))
	}
	seen := make(map[string]bool, len(refs))
	for i, rn := range refs {
		if !definedRoles[rn] {
			errs = append(errs, field.Invalid(p.Index(i), rn, "must reference a defined role in spec.roles[]"))
		} else if seen[rn] {
			errs = append(errs, field.Duplicate(p.Index(i), rn))
		}
		seen[rn] = true
	}
	return errs
}

func validatePorts(p *field.Path, ports []trainingv1alpha1.ContainerPortSpec, maxItems int) field.ErrorList {
	var errs field.ErrorList
	if len(ports) > maxItems {
		errs = append(errs, field.TooMany(p, len(ports), maxItems))
	}
	seenName := make(map[string]bool, len(ports))
	seenNum := make(map[string]bool, len(ports))
	for i, cp := range ports {
		ip := p.Index(i)
		if len(cp.Name) > 15 {
			errs = append(errs, field.TooLong(ip.Child("name"), cp.Name, 15))
		} else if nameErrs := k8svalidation.IsValidPortName(cp.Name); len(nameErrs) > 0 {
			errs = append(errs, field.Invalid(ip.Child("name"), cp.Name, strings.Join(nameErrs, "; ")))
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
	return auxContainerAppliesToRole(sc.Roles, sc.LeaderOnly, roleName, isLeader)
}

// InitContainerAppliesToRole reports whether initContainer ic should run on roleName (with isLeader flag).
func InitContainerAppliesToRole(ic trainingv1alpha1.InitContainerSpec, roleName string, isLeader bool) bool {
	return auxContainerAppliesToRole(ic.Roles, ic.LeaderOnly, roleName, isLeader)
}

func auxContainerAppliesToRole(roles []string, leaderOnly bool, roleName string, isLeader bool) bool {
	if len(roles) > 0 {
		return slices.Contains(roles, roleName)
	}
	if leaderOnly {
		return isLeader
	}
	return true
}

func validateCrossContainerExposedPorts(root *field.Path, spec *trainingv1alpha1.TrainTaskSpec) field.ErrorList {
	leaderName := spec.EffectiveLeaderRole()
	var errs field.ErrorList
	seenSvcSuffix := make(map[string]string, len(spec.Roles)*2)
	for i := range spec.Roles {
		role := &spec.Roles[i]
		isLeader := role.Name == leaderName
		seenPodPortName := make(map[string]bool, len(role.Ports)+len(spec.Sidecars))
		seenName := make(map[string]bool, len(role.Ports)+len(spec.Sidecars))
		seenNum := make(map[string]bool, len(role.Ports)+len(spec.Sidecars))
		var hasLeaderExpose, hasAllExpose bool
		for _, cp := range role.Ports {
			if cp.Name != "" {
				seenPodPortName[cp.Name] = true
			}
			if !cp.Expose {
				continue
			}
			target := cp.EffectiveExposeTarget()
			if target == trainingv1alpha1.PortExposeTargetAll {
				hasAllExpose = true
			} else {
				hasLeaderExpose = true
			}
			seenName[string(target)+"/"+cp.Name] = true
			seenNum[fmt.Sprintf("%s/%s/%d", target, normalizeProtocol(cp.Protocol), cp.ContainerPort)] = true
		}
		for si, sc := range spec.Sidecars {
			if !SidecarAppliesToRole(sc, role.Name, isLeader) {
				continue
			}
			for pi, cp := range sc.Ports {
				pp := root.Child("sidecars").Index(si).Child("ports").Index(pi)
				if cp.Name != "" {
					if seenPodPortName[cp.Name] {
						errs = append(errs, field.Duplicate(pp.Child("name"), cp.Name))
					}
					seenPodPortName[cp.Name] = true
				}
				if !cp.Expose {
					continue
				}
				target := cp.EffectiveExposeTarget()
				if target == trainingv1alpha1.PortExposeTargetAll {
					hasAllExpose = true
				} else {
					hasLeaderExpose = true
				}
				nameKey := string(target) + "/" + cp.Name
				if !seenPodPortName[cp.Name] && seenName[nameKey] {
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
		checkSuffix := func(suffix string) {
			if prev, exists := seenSvcSuffix[suffix]; exists {
				errs = append(errs, field.Invalid(root.Child("roles").Index(i).Child("name"), role.Name,
					fmt.Sprintf("exposed Service suffix %q collides with role %q", suffix, prev)))
			}
			seenSvcSuffix[suffix] = role.Name
		}
		if hasLeaderExpose {
			checkSuffix(role.Name + "-svc")
		}
		if hasAllExpose {
			checkSuffix(role.Name + "-all-svc")
		}
	}
	return errs
}

func validateSidecars(
	p *field.Path,
	sidecars []trainingv1alpha1.SidecarSpec,
	inits []trainingv1alpha1.InitContainerSpec,
	definedRoles map[string]bool,
	opts Options,
) field.ErrorList {
	errs := make(field.ErrorList, 0, len(sidecars))
	if len(sidecars) > 4 {
		errs = append(errs, field.TooMany(p, len(sidecars), 4))
	}
	seen := make(map[string]bool, len(sidecars)+len(inits))
	for _, ic := range inits {
		seen[ic.Name] = true
	}
	for i, sc := range sidecars {
		sp := p.Index(i)
		errs = append(errs, validateAuxContainerCommon(
			sp, sc.Name, sc.Image, sc.Command, sc.Args, sc.Script,
			sc.Resources, sc.Env, sc.EnvFrom, sc.LeaderOnly, sc.Roles,
			seen, definedRoles, opts, "sidecar",
		)...)
		errs = append(errs, validatePorts(sp.Child("ports"), sc.Ports, 8)...)
		errs = append(errs, validateReadyCheck(sp.Child("readyCheck"), sc.ReadyCheck)...)
	}
	return errs
}

func validateInitContainers(
	p *field.Path,
	inits []trainingv1alpha1.InitContainerSpec,
	definedRoles map[string]bool,
	opts Options,
) field.ErrorList {
	errs := make(field.ErrorList, 0, len(inits))
	if len(inits) > 4 {
		errs = append(errs, field.TooMany(p, len(inits), 4))
	}
	seen := make(map[string]bool, len(inits))
	for i, ic := range inits {
		ip := p.Index(i)
		errs = append(errs, validateAuxContainerCommon(
			ip, ic.Name, ic.Image, ic.Command, ic.Args, ic.Script,
			ic.Resources, ic.Env, ic.EnvFrom, ic.LeaderOnly, ic.Roles,
			seen, definedRoles, opts, "initContainer",
		)...)
	}
	return errs
}

func validateAuxContainerCommon(
	cp *field.Path,
	name, image string,
	cmd, args []string,
	script string,
	res corev1.ResourceList,
	env []corev1.EnvVar,
	envFrom []corev1.EnvFromSource,
	leaderOnly bool,
	roles []string,
	seen, definedRoles map[string]bool,
	opts Options,
	kind string,
) field.ErrorList {
	var errs field.ErrorList
	if len(name) > 63 {
		errs = append(errs, field.TooLong(cp.Child("name"), name, 63))
	} else if nameErrs := k8svalidation.IsDNS1123Label(name); len(nameErrs) > 0 {
		errs = append(errs, field.Invalid(cp.Child("name"), name, strings.Join(nameErrs, "; ")))
	} else if naming.IsReservedContainerName(name) {
		errs = append(errs, field.Forbidden(cp.Child("name"),
			kind+" name collides with reserved container name"))
	} else if seen[name] {
		errs = append(errs, field.Duplicate(cp.Child("name"), name))
	}
	seen[name] = true
	if err := validateImageRef(image, true); err != nil {
		errs = append(errs, field.Invalid(cp.Child("image"), image, err.Error()))
	}
	errs = append(errs, validateExecutionSpec(cp, cmd, args, script, true)...)
	errs = append(errs, validateAuxResources(cp.Child("resources"), res, opts)...)
	if leaderOnly && len(roles) > 0 {
		errs = append(errs, field.Invalid(cp.Child("roles"), roles,
			kind+".leaderOnly and "+kind+".roles are mutually exclusive"))
	}
	errs = append(errs, validateRoleRefList(cp.Child("roles"), roles, definedRoles)...)
	errs = append(errs, validateEnv(cp.Child("env"), env, false, 64)...)
	errs = append(errs, validateEnvFrom(cp.Child("envFrom"), envFrom, 16)...)
	return errs
}

func validateDebug(
	p *field.Path,
	d *trainingv1alpha1.DebugSpec,
	spec *trainingv1alpha1.TrainTaskSpec,
) field.ErrorList {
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
	if d.RetainOnFailureSeconds > 0 {
		for i := range spec.Roles {
			role := &spec.Roles[i]
			if role.EffectiveRestartPolicy() == trainingv1alpha1.RoleRestartPolicyPod {
				continue
			}
			cmd, args, script := effectiveRoleExec(spec, role)
			if script == "" && len(cmd) == 0 && len(args) > 0 {
				errs = append(errs, field.Invalid(
					field.NewPath("spec", "roles").Index(i).Child("args"), "",
					"debug.retainOnFailureSeconds requires explicit command or script (cannot wrap image ENTRYPOINT with args-only)",
				))
			}
		}
	}
	return errs
}

func effectiveRoleExec(
	spec *trainingv1alpha1.TrainTaskSpec,
	role *trainingv1alpha1.RoleSpec,
) ([]string, []string, string) {
	if role.HasExecutionSpec() {
		return role.Command, role.Args, role.Script
	}
	return spec.Command, spec.Args, spec.Script
}

func validateDNS1123SubdomainRef(p *field.Path, name string) field.ErrorList {
	if err := naming.ValidateResourceName(name); err != nil {
		return field.ErrorList{field.Invalid(p, name, err.Error())}
	}
	if len(name) > 253 {
		return field.ErrorList{field.TooLong(p, name, 253)}
	}
	if nameErrs := k8svalidation.IsDNS1123Subdomain(name); len(nameErrs) > 0 {
		return field.ErrorList{field.Invalid(p, name, strings.Join(nameErrs, "; "))}
	}
	return nil
}

func validateTolerations(p *field.Path, tols []corev1.Toleration) field.ErrorList {
	if len(tols) == 0 {
		return nil
	}
	var errs field.ErrorList
	if len(tols) > 32 {
		errs = append(errs, field.TooMany(p, len(tols), 32))
	}
	for i := range tols {
		t := &tols[i]
		tp := p.Index(i)
		switch t.Operator {
		case "", corev1.TolerationOpEqual, corev1.TolerationOpExists:
		default:
			errs = append(errs, field.Invalid(tp.Child("operator"), t.Operator, "must be Equal or Exists"))
		}
		if t.Key != "" {
			if keyErrs := k8svalidation.IsQualifiedName(t.Key); len(keyErrs) > 0 {
				errs = append(errs, field.Invalid(tp.Child("key"), t.Key, strings.Join(keyErrs, "; ")))
			}
		} else if t.Operator != corev1.TolerationOpExists {
			errs = append(errs, field.Invalid(tp.Child("operator"), t.Operator,
				"operator must be Exists when key is empty"))
		}
		if t.Operator == corev1.TolerationOpExists {
			if t.Value != "" {
				errs = append(errs, field.Invalid(tp.Child("value"), t.Value,
					"value must be empty when operator is Exists"))
			}
		} else if t.Value != "" {
			if valErrs := k8svalidation.IsValidLabelValue(t.Value); len(valErrs) > 0 {
				errs = append(errs, field.Invalid(tp.Child("value"), t.Value, strings.Join(valErrs, "; ")))
			}
		}
		switch t.Effect {
		case "", corev1.TaintEffectNoSchedule, corev1.TaintEffectPreferNoSchedule, corev1.TaintEffectNoExecute:
		default:
			errs = append(errs, field.Invalid(tp.Child("effect"), t.Effect,
				"must be NoSchedule, PreferNoSchedule, or NoExecute"))
		}
		if t.TolerationSeconds != nil && t.Effect != corev1.TaintEffectNoExecute {
			errs = append(errs, field.Invalid(tp.Child("tolerationSeconds"), *t.TolerationSeconds,
				"effect must be NoExecute when tolerationSeconds is specified"))
		}
	}
	return errs
}

func validateExcludedNodes(p *field.Path, nodes []string) field.ErrorList {
	var errs field.ErrorList
	if len(nodes) > 32 {
		errs = append(errs, field.TooMany(p, len(nodes), 32))
	}
	seen := make(map[string]bool, len(nodes))
	for i, n := range nodes {
		ip := p.Index(i)
		if err := naming.ValidateResourceName(n); err != nil {
			errs = append(errs, field.Invalid(ip, n, err.Error()))
			continue
		}
		if len(n) > 63 {
			errs = append(errs, field.TooLong(ip, n, 63))
			continue
		}
		if valErrs := k8svalidation.IsValidLabelValue(n); len(valErrs) > 0 {
			errs = append(errs, field.Invalid(ip, n, strings.Join(valErrs, "; ")))
			continue
		}
		if seen[n] {
			errs = append(errs, field.Duplicate(ip, n))
			continue
		}
		seen[n] = true
	}
	return errs
}

func validateEnv(envPath *field.Path, env []corev1.EnvVar, allowRendezvous bool, maxItems int) field.ErrorList {
	var errs field.ErrorList
	if len(env) > maxItems {
		errs = append(errs, field.TooMany(envPath, len(env), maxItems))
	}
	seen := make(map[string]bool, len(env))
	for i, e := range env {
		ep := envPath.Index(i)
		idx := ep.Child("name")
		if err := naming.ValidateEnvNameWithScope(e.Name, allowRendezvous); err != nil {
			switch {
			case len(e.Name) > 128:
				errs = append(errs, field.TooLong(idx, e.Name, 128))
			case naming.IsCoreReservedEnv(e.Name) || (!allowRendezvous && naming.IsRendezvousReservedEnv(e.Name)):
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
		if strings.ContainsRune(e.Value, '\x00') {
			errs = append(errs, field.Invalid(ep.Child("value"), "", "value must not contain NUL bytes"))
		}
		if e.ValueFrom != nil {
			if e.Value != "" {
				errs = append(errs, field.Invalid(ep.Child("valueFrom"), "",
					"may not specify both value and valueFrom"))
			}
			errs = append(errs, validateEnvVarSource(ep.Child("valueFrom"), e.ValueFrom)...)
		}
	}
	return errs
}

func validateEnvVarSource(vfPath *field.Path, vf *corev1.EnvVarSource) field.ErrorList {
	var errs field.ErrorList
	sources := 0
	if vf.FieldRef != nil {
		sources++
		if strings.TrimSpace(vf.FieldRef.FieldPath) == "" {
			errs = append(errs, field.Required(vfPath.Child("fieldRef", "fieldPath"), "fieldPath is required"))
		}
	}
	if vf.ResourceFieldRef != nil {
		sources++
		if strings.TrimSpace(vf.ResourceFieldRef.Resource) == "" {
			errs = append(errs, field.Required(vfPath.Child("resourceFieldRef", "resource"), "resource is required"))
		}
	}
	if ref := vf.SecretKeyRef; ref != nil {
		sources++
		errs = append(errs, validateDNS1123SubdomainRef(vfPath.Child("secretKeyRef", "name"), ref.Name)...)
		if strings.TrimSpace(ref.Key) == "" {
			errs = append(errs, field.Required(vfPath.Child("secretKeyRef", "key"), "key is required"))
		}
	}
	if ref := vf.ConfigMapKeyRef; ref != nil {
		sources++
		errs = append(errs, validateDNS1123SubdomainRef(vfPath.Child("configMapKeyRef", "name"), ref.Name)...)
		if strings.TrimSpace(ref.Key) == "" {
			errs = append(errs, field.Required(vfPath.Child("configMapKeyRef", "key"), "key is required"))
		}
	}
	if sources != 1 {
		errs = append(errs, field.Invalid(vfPath, "",
			"must specify exactly one of fieldRef, resourceFieldRef, configMapKeyRef, or secretKeyRef"))
	}
	return errs
}

func validateEnvFrom(efPath *field.Path, envFrom []corev1.EnvFromSource, maxItems int) field.ErrorList {
	var errs field.ErrorList
	if len(envFrom) > maxItems {
		errs = append(errs, field.TooMany(efPath, len(envFrom), maxItems))
	}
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
		case hasCM:
			errs = append(errs, validateDNS1123SubdomainRef(
				efPath.Index(i).Child("configMapRef", "name"), src.ConfigMapRef.Name,
			)...)
		case hasSec:
			errs = append(errs, validateDNS1123SubdomainRef(
				efPath.Index(i).Child("secretRef", "name"), src.SecretRef.Name,
			)...)
		}
		if src.Prefix != "" {
			if pErrs := k8svalidation.IsEnvVarName(src.Prefix); len(pErrs) > 0 {
				errs = append(errs, field.Invalid(efPath.Index(i).Child("prefix"), src.Prefix,
					strings.Join(pErrs, "; ")))
			}
		}
	}
	return errs
}

func validateImagePullSecrets(p *field.Path, secrets []corev1.LocalObjectReference) field.ErrorList {
	var errs field.ErrorList
	if len(secrets) > 16 {
		errs = append(errs, field.TooMany(p, len(secrets), 16))
	}
	for i, s := range secrets {
		errs = append(errs, validateDNS1123SubdomainRef(p.Index(i).Child("name"), s.Name)...)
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

func validatePodLabels(p *field.Path, labels map[string]string) field.ErrorList {
	if len(labels) == 0 {
		return nil
	}
	var errs field.ErrorList
	if len(labels) > 32 {
		errs = append(errs, field.TooMany(p, len(labels), 32))
	}
	for k, v := range labels {
		if IsReservedPodLabelKey(k) {
			errs = append(errs, field.Forbidden(p.Key(k),
				"reserved control label prefixes are forbidden in podLabels"))
			continue
		}
		if keyErrs := k8svalidation.IsQualifiedName(k); len(keyErrs) > 0 {
			errs = append(errs, field.Invalid(p.Key(k), k, strings.Join(keyErrs, "; ")))
		}
		if valErrs := k8svalidation.IsValidLabelValue(v); len(valErrs) > 0 {
			errs = append(errs, field.Invalid(p.Key(k), v, strings.Join(valErrs, "; ")))
		}
	}
	return errs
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
		if IsReservedPodAnnotationKey(k) {
			errs = append(errs, field.Forbidden(
				p.Key(k),
				"reserved kueue.x-k8s.io/, training.scclabs.dev/, and jobset.sigs.k8s.io/ "+
					"prefixes are forbidden in podAnnotations",
			))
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

func validateNodeSelector(p *field.Path, ns map[string]string) field.ErrorList {
	if len(ns) == 0 {
		return nil
	}
	var errs field.ErrorList
	if len(ns) > 32 {
		errs = append(errs, field.TooMany(p, len(ns), 32))
	}
	for k, v := range ns {
		if keyErrs := k8svalidation.IsQualifiedName(k); len(keyErrs) > 0 {
			errs = append(errs, field.Invalid(p.Key(k), k, strings.Join(keyErrs, "; ")))
		}
		if valErrs := k8svalidation.IsValidLabelValue(v); len(valErrs) > 0 {
			errs = append(errs, field.Invalid(p.Key(k), v, strings.Join(valErrs, "; ")))
		}
	}
	return errs
}

func validateTopology(p *field.Path, topo *trainingv1alpha1.TopologySpec) field.ErrorList {
	if topo == nil {
		return nil
	}
	var errs field.ErrorList
	setCount := 0
	if topo.Required != "" {
		setCount++
	}
	if topo.Preferred != "" {
		setCount++
	}
	if topo.Unconstrained {
		setCount++
	}
	if setCount > 1 {
		errs = append(errs, field.Invalid(p, "", "required, preferred, and unconstrained are mutually exclusive"))
	}
	if topo.Required != "" {
		if err := naming.ValidateTopologyKey(topo.Required); err != nil {
			errs = append(errs, field.Invalid(p.Child("required"), topo.Required, err.Error()))
		} else if keyErrs := k8svalidation.IsQualifiedName(topo.Required); len(keyErrs) > 0 {
			errs = append(errs, field.Invalid(p.Child("required"), topo.Required, strings.Join(keyErrs, "; ")))
		}
	}
	if topo.Preferred != "" {
		if err := naming.ValidateTopologyKey(topo.Preferred); err != nil {
			errs = append(errs, field.Invalid(p.Child("preferred"), topo.Preferred, err.Error()))
		} else if keyErrs := k8svalidation.IsQualifiedName(topo.Preferred); len(keyErrs) > 0 {
			errs = append(errs, field.Invalid(p.Child("preferred"), topo.Preferred, strings.Join(keyErrs, "; ")))
		}
	}
	return errs
}

func validatePreStop(p *field.Path, cmd string) field.ErrorList {
	if cmd == "" {
		return nil
	}
	var errs field.ErrorList
	if len(cmd) > 512 {
		errs = append(errs, field.TooLong(p, cmd, 512))
	}
	if strings.ContainsRune(cmd, '\x00') {
		errs = append(errs, field.Invalid(p, "", "must not contain NUL bytes"))
	}
	return errs
}

func validateSchedulingAndIdentity(
	p *field.Path,
	spec *trainingv1alpha1.TrainTaskSpec,
	opts Options,
) field.ErrorList {
	var errs field.ErrorList
	if spec.SchedulerName != "" {
		if nameErrs := k8svalidation.IsDNS1123Label(spec.SchedulerName); len(nameErrs) > 0 {
			errs = append(errs, field.Invalid(p.Child("schedulerName"), spec.SchedulerName,
				strings.Join(nameErrs, "; ")))
		} else if len(opts.AllowedSchedulers) > 0 && !slices.Contains(opts.AllowedSchedulers, spec.SchedulerName) {
			errs = append(errs, field.Forbidden(p.Child("schedulerName"),
				fmt.Sprintf("schedulerName %q is not in operator allowed list", spec.SchedulerName)))
		}
	}
	if spec.PriorityClassName != "" {
		if nameErrs := k8svalidation.IsDNS1123Subdomain(spec.PriorityClassName); len(nameErrs) > 0 {
			errs = append(errs, field.Invalid(p.Child("priorityClassName"), spec.PriorityClassName,
				strings.Join(nameErrs, "; ")))
		} else if slices.Contains(opts.DeniedPriorityClasses, spec.PriorityClassName) {
			errs = append(errs, field.Forbidden(p.Child("priorityClassName"),
				fmt.Sprintf("priorityClassName %q is forbidden by operator policy", spec.PriorityClassName)))
		}
	}
	if sc := spec.SecurityContext; sc != nil {
		scp := p.Child("securityContext")
		if sc.RunAsUser != nil && *sc.RunAsUser < 0 {
			errs = append(errs, field.Invalid(scp.Child("runAsUser"), *sc.RunAsUser, "must be >= 0"))
		}
		if sc.RunAsGroup != nil && *sc.RunAsGroup < 0 {
			errs = append(errs, field.Invalid(scp.Child("runAsGroup"), *sc.RunAsGroup, "must be >= 0"))
		}
		if sc.FSGroup != nil && *sc.FSGroup < 0 {
			errs = append(errs, field.Invalid(scp.Child("fsGroup"), *sc.FSGroup, "must be >= 0"))
		}
		if opts.RequireNonRoot {
			if sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot {
				errs = append(errs, field.Forbidden(scp.Child("runAsNonRoot"),
					"runAsNonRoot=true is required by operator policy"))
			}
			if sc.RunAsUser != nil && *sc.RunAsUser == 0 {
				errs = append(errs, field.Forbidden(scp.Child("runAsUser"),
					"runAsUser=0 is forbidden when non-root policy is enforced"))
			}
		}
	} else if opts.RequireNonRoot {
		errs = append(errs, field.Forbidden(p.Child("securityContext", "runAsNonRoot"),
			"securityContext.runAsNonRoot=true is required by operator policy"))
	}
	errs = append(errs, validateServiceAccount(p.Child("serviceAccountName"), spec.ServiceAccountName, opts)...)
	errs = append(errs, validateRuntimeClass(p.Child("runtimeClassName"), spec.RuntimeClassName, opts)...)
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
	return validateDNS1123SubdomainRef(p, sa)
}

func validateRuntimeClass(p *field.Path, rc string, opts Options) field.ErrorList {
	if rc == "" {
		return nil
	}
	if errs := validateDNS1123SubdomainRef(p, rc); len(errs) > 0 {
		return errs
	}
	if len(opts.AllowedRuntimeClasses) > 0 && !slices.Contains(opts.AllowedRuntimeClasses, rc) {
		return field.ErrorList{field.Forbidden(p,
			fmt.Sprintf("runtimeClassName %q is not in operator allowed list", rc))}
	}
	return nil
}
