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

// Package batch expands TrainTaskGroup member lists with pointer-based
// TrainTaskSpecOverride merging into deterministic child TrainTask specs.
package batch

import (
	"fmt"
	"maps"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

// MaxMembers caps the number of child TrainTasks created per group.
const MaxMembers = 256

// MemberSpec describes one child TrainTask emitted by ExpandGroup.
type MemberSpec struct {
	Name string
	Spec trainingv1alpha1.TrainTaskSpec
}

// ExpandGroup validates group and returns the ordered deterministic child tasks.
func ExpandGroup(group *trainingv1alpha1.TrainTaskGroup) ([]MemberSpec, error) {
	return ExpandGroupWithOptions(group, false, nil, validation.Options{})
}

// ExpandGroupFiltered validates group and returns ordered member entries,
// materializing full deep-copied specs only when includeSpec is nil or returns true.
func ExpandGroupFiltered(
	group *trainingv1alpha1.TrainTaskGroup,
	includeSpec func(name string) bool,
) ([]MemberSpec, error) {
	return ExpandGroupWithOptions(group, false, includeSpec, validation.Options{})
}

// ExpandGroupWithOptions expands members lazily: when skipExistingValidation is
// true (e.g. group spec Generation was already validated on an earlier reconcile)
// and includeSpec(name) returns false, it avoids MergeTemplate DeepCopies completely.
func ExpandGroupWithOptions(
	group *trainingv1alpha1.TrainTaskGroup,
	skipExistingValidation bool,
	includeSpec func(name string) bool,
	valOpts validation.Options,
) ([]MemberSpec, error) {
	if len(group.Spec.Members) == 0 {
		return nil, fmt.Errorf("spec.members must have at least one member")
	}
	if len(group.Spec.Members) > MaxMembers {
		return nil, fmt.Errorf("spec.members exceeds max %d", MaxMembers)
	}
	members := make([]MemberSpec, 0, len(group.Spec.Members))
	seen := make(map[string]bool, len(group.Spec.Members))
	for i, m := range group.Spec.Members {
		if err := naming.ValidateResourceName(m.Name); err != nil {
			return nil, fmt.Errorf("member %q: %w", m.Name, err)
		}
		name := MemberName(group.Name, m.Name)
		if seen[name] {
			return nil, fmt.Errorf("duplicate member task name %q", name)
		}
		seen[name] = true

		needSpec := includeSpec == nil || includeSpec(name)
		if !needSpec && skipExistingValidation {
			members = append(members, MemberSpec{Name: name})
			continue
		}

		spec := MergeTemplate(&group.Spec.Template, &m.Spec)
		if errs := validation.ValidateTrainTaskSpec(
			&spec,
			field.NewPath("spec", "members").Index(i).Child("spec"),
			valOpts,
		); len(errs) > 0 {
			return nil, fmt.Errorf("member %q: %w", m.Name, errs.ToAggregate())
		}
		var outSpec trainingv1alpha1.TrainTaskSpec
		if needSpec {
			outSpec = spec
		}
		members = append(members, MemberSpec{Name: name, Spec: outSpec})
	}
	return members, nil
}

// ValidateGroup validates a TrainTaskGroup's metadata, members, and every merged child spec.
func ValidateGroup(group *trainingv1alpha1.TrainTaskGroup, opts validation.Options) field.ErrorList {
	var errs field.ErrorList
	p := field.NewPath("spec", "members")
	if len(group.Spec.Members) == 0 {
		errs = append(errs, field.Required(p, "at least one member is required"))
		return errs
	}
	if len(group.Spec.Members) > MaxMembers {
		errs = append(errs, field.TooMany(p, len(group.Spec.Members), MaxMembers))
		return errs
	}
	seen := make(map[string]bool, len(group.Spec.Members))
	for i, m := range group.Spec.Members {
		mp := p.Index(i)
		if err := naming.ValidateResourceName(m.Name); err != nil {
			errs = append(errs, field.Invalid(mp.Child("name"), m.Name, err.Error()))
			continue
		}
		name := MemberName(group.Name, m.Name)
		if seen[name] {
			errs = append(errs, field.Duplicate(mp.Child("name"), m.Name))
			continue
		}
		seen[name] = true
		spec := MergeTemplate(&group.Spec.Template, &m.Spec)
		errs = append(errs, validation.ValidateTrainTaskSpec(&spec, mp.Child("spec"), opts)...)
	}
	return errs
}

// MergeTemplate applies only explicitly non-nil/non-empty override fields on top of tmpl.
func MergeTemplate(
	tmpl *trainingv1alpha1.TrainTaskSpec,
	override *trainingv1alpha1.TrainTaskSpecOverride,
) trainingv1alpha1.TrainTaskSpec {
	out := tmpl.DeepCopy()
	if override == nil {
		return *out
	}
	ov := override.DeepCopy()
	mergeShapeOverride(out, ov)
	mergeRuntimeOverride(out, ov)
	mergeMountsOverride(out, ov)
	mergeFaultTolerance(&out.FaultTolerance, ov.FaultTolerance)
	return *out
}

func mergeShapeOverride(out *trainingv1alpha1.TrainTaskSpec, ov *trainingv1alpha1.TrainTaskSpecOverride) {
	if ov.Description != nil {
		out.Description = *ov.Description
	}
	if ov.Framework != nil {
		out.Framework = *ov.Framework
	}
	if ov.CompletionPolicy != nil {
		out.CompletionPolicy = *ov.CompletionPolicy
	}
	if ov.CapacityType != nil {
		out.CapacityType = *ov.CapacityType
	}
	if ov.Image != nil {
		out.Image = *ov.Image
	}
	if len(ov.Command) > 0 {
		out.Command = ov.Command
	}
	if ov.Workers != nil {
		out.Workers = *ov.Workers
	}
	if ov.Elastic != nil {
		out.Elastic = ov.Elastic
	}
	if len(ov.Roles) > 0 {
		out.Roles = ov.Roles
	}
	if ov.Resources != nil {
		if ov.Resources.GPUsPerWorker != nil {
			out.Resources.GPUsPerWorker = *ov.Resources.GPUsPerWorker
		}
		if ov.Resources.CPU != nil {
			out.Resources.CPU = *ov.Resources.CPU
		}
		if ov.Resources.Memory != nil {
			out.Resources.Memory = *ov.Resources.Memory
		}
		if ov.Resources.EphemeralStorage != nil {
			out.Resources.EphemeralStorage = *ov.Resources.EphemeralStorage
		}
	}
	if ov.GPUType != nil {
		out.GPUType = *ov.GPUType
	}
	if ov.InstanceTypeRef != nil {
		out.InstanceTypeRef = *ov.InstanceTypeRef
	}
}

func mergeRuntimeOverride(out *trainingv1alpha1.TrainTaskSpec, ov *trainingv1alpha1.TrainTaskSpecOverride) {
	if ov.WorkingDir != nil {
		out.WorkingDir = *ov.WorkingDir
	}
	if len(ov.ImagePullSecrets) > 0 {
		out.ImagePullSecrets = ov.ImagePullSecrets
	}
	if ov.ImagePullPolicy != nil {
		out.ImagePullPolicy = *ov.ImagePullPolicy
	}
	if len(ov.PodAnnotations) > 0 {
		if out.PodAnnotations == nil {
			out.PodAnnotations = make(map[string]string, len(ov.PodAnnotations))
		}
		maps.Copy(out.PodAnnotations, ov.PodAnnotations)
	}
	if len(ov.NodeSelector) > 0 {
		out.NodeSelector = ov.NodeSelector
	}
	if len(ov.Tolerations) > 0 {
		out.Tolerations = ov.Tolerations
	}
	out.Env = mergeEnvVars(out.Env, ov.Env)
	if len(ov.EnvFrom) > 0 {
		out.EnvFrom = ov.EnvFrom
	}
	if len(ov.Ports) > 0 {
		out.Ports = ov.Ports
	}
	if ov.PreflightCheck != nil {
		out.PreflightCheck = ov.PreflightCheck
	}
	if ov.Debug != nil {
		out.Debug = ov.Debug
	}
	if ov.Topology != nil {
		out.Topology = ov.Topology
	}
	if ov.Checkpoint != nil {
		out.Checkpoint = ov.Checkpoint
	}
	if ov.ServiceAccountName != nil {
		out.ServiceAccountName = *ov.ServiceAccountName
	}
	if ov.RuntimeClassName != nil {
		out.RuntimeClassName = *ov.RuntimeClassName
	}
	if ov.RDMA != nil {
		out.RDMA = ov.RDMA
	}
	if ov.MasterPort != nil {
		out.MasterPort = ov.MasterPort
	}
	if ov.TerminationGracePeriodSeconds != nil {
		out.TerminationGracePeriodSeconds = ov.TerminationGracePeriodSeconds
	}
	if ov.TTLSecondsAfterFinished != nil {
		out.TTLSecondsAfterFinished = ov.TTLSecondsAfterFinished
	}
}

func mergeMountsOverride(out *trainingv1alpha1.TrainTaskSpec, ov *trainingv1alpha1.TrainTaskSpecOverride) {
	if len(ov.SharedStorage) > 0 {
		out.SharedStorage = ov.SharedStorage
	}
	if len(ov.DatasetMounts) > 0 {
		out.DatasetMounts = ov.DatasetMounts
	}
	if len(ov.ModelMounts) > 0 {
		out.ModelMounts = ov.ModelMounts
	}
	if len(ov.ConfigMounts) > 0 {
		out.ConfigMounts = ov.ConfigMounts
	}
	if len(ov.ScratchMounts) > 0 {
		out.ScratchMounts = ov.ScratchMounts
	}
	if len(ov.InitContainers) > 0 {
		out.InitContainers = ov.InitContainers
	}
	if len(ov.Sidecars) > 0 {
		out.Sidecars = ov.Sidecars
	}
}

func mergeFaultTolerance(dst *trainingv1alpha1.FaultTolerance, src *trainingv1alpha1.FaultToleranceOverride) {
	if src == nil {
		return
	}
	if src.AutoRestart != nil {
		dst.AutoRestart = *src.AutoRestart
	}
	if src.MaxRestarts != nil {
		dst.MaxRestarts = *src.MaxRestarts
	}
	if src.MaxPreemptions != nil {
		v := *src.MaxPreemptions
		dst.MaxPreemptions = &v
	}
	if src.MaxNodeFailures != nil {
		v := *src.MaxNodeFailures
		dst.MaxNodeFailures = &v
	}
	if src.QueueTimeoutSeconds != nil {
		dst.QueueTimeoutSeconds = *src.QueueTimeoutSeconds
	}
	if src.MaxRuntimeSeconds != nil {
		dst.MaxRuntimeSeconds = *src.MaxRuntimeSeconds
	}
	if src.StallDetection != nil {
		dst.StallDetection = src.StallDetection.DeepCopy()
	}
}

func mergeEnvVars(base, overrides []corev1.EnvVar) []corev1.EnvVar {
	out := make([]corev1.EnvVar, len(base), len(base)+len(overrides))
	copy(out, base)
	if len(overrides) == 0 {
		return out
	}
	idxByName := make(map[string]int, len(out))
	for i := range out {
		idxByName[out[i].Name] = i
	}
	for _, e := range overrides {
		if idx, exists := idxByName[e.Name]; exists {
			out[idx] = e
			continue
		}
		idxByName[e.Name] = len(out)
		out = append(out, e)
	}
	return out
}

// ValidateMemberSpec verifies all fields on a merged TrainTaskSpec using the
// single validation source of truth.
func ValidateMemberSpec(spec trainingv1alpha1.TrainTaskSpec) error {
	errs := validation.ValidateTrainTaskSpec(&spec, field.NewPath("spec"), validation.Options{})
	if len(errs) > 0 {
		return errs.ToAggregate()
	}
	return nil
}

// MemberName returns a deterministic <=63 char child TrainTask name for a named member.
func MemberName(groupName, memberName string) string {
	return naming.QualifiedName(groupName, memberName)
}
