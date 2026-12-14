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
	"path"
	"strings"

	corev1 "k8s.io/api/core/v1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/naming"
)

// MaxMembers caps the number of child TrainTasks created per group.
const MaxMembers = 256

// MemberSpec describes one child TrainTask emitted by ExpandGroup.
type MemberSpec struct {
	Name string
	Spec trainjobv1alpha1.TrainTaskSpec
}

// ExpandGroup validates group and returns the ordered deterministic child tasks.
func ExpandGroup(group *trainjobv1alpha1.TrainTaskGroup) ([]MemberSpec, error) {
	return ExpandGroupFiltered(group, nil)
}

// ExpandGroupFiltered validates group and returns ordered member entries,
// materializing full deep-copied specs only when includeSpec is nil or returns true.
func ExpandGroupFiltered(
	group *trainjobv1alpha1.TrainTaskGroup,
	includeSpec func(name string) bool,
) ([]MemberSpec, error) {
	if len(group.Spec.Members) == 0 {
		return nil, fmt.Errorf("spec.members must have at least one member")
	}
	if len(group.Spec.Members) > MaxMembers {
		return nil, fmt.Errorf("spec.members exceeds max %d", MaxMembers)
	}
	members := make([]MemberSpec, 0, len(group.Spec.Members))
	seen := make(map[string]bool, len(group.Spec.Members))
	for _, m := range group.Spec.Members {
		if err := naming.ValidateResourceName(m.Name); err != nil {
			return nil, fmt.Errorf("member %q: %w", m.Name, err)
		}
		name := MemberName(group.Name, m.Name)
		if seen[name] {
			return nil, fmt.Errorf("duplicate member task name %q", name)
		}
		seen[name] = true
		spec := MergeTemplate(&group.Spec.Template, &m.Spec)
		if err := ValidateMemberSpec(spec); err != nil {
			return nil, fmt.Errorf("member %q: %w", m.Name, err)
		}
		var outSpec trainjobv1alpha1.TrainTaskSpec
		if includeSpec == nil || includeSpec(name) {
			outSpec = spec
		}
		members = append(members, MemberSpec{Name: name, Spec: outSpec})
	}
	return members, nil
}

// MergeTemplate applies only explicitly non-nil/non-empty override fields on top of tmpl.
func MergeTemplate(
	tmpl *trainjobv1alpha1.TrainTaskSpec,
	override *trainjobv1alpha1.TrainTaskSpecOverride,
) trainjobv1alpha1.TrainTaskSpec {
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

func mergeShapeOverride(out *trainjobv1alpha1.TrainTaskSpec, ov *trainjobv1alpha1.TrainTaskSpecOverride) {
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
	}
	if ov.GPUType != nil {
		out.GPUType = *ov.GPUType
	}
	if ov.InstanceTypeRef != nil {
		out.InstanceTypeRef = *ov.InstanceTypeRef
	}
}

func mergeRuntimeOverride(out *trainjobv1alpha1.TrainTaskSpec, ov *trainjobv1alpha1.TrainTaskSpecOverride) {
	if ov.WorkingDir != nil {
		out.WorkingDir = *ov.WorkingDir
	}
	if len(ov.ImagePullSecrets) > 0 {
		out.ImagePullSecrets = ov.ImagePullSecrets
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

func mergeMountsOverride(out *trainjobv1alpha1.TrainTaskSpec, ov *trainjobv1alpha1.TrainTaskSpecOverride) {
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

func mergeFaultTolerance(dst *trainjobv1alpha1.FaultTolerance, src *trainjobv1alpha1.FaultToleranceOverride) {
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

// ValidateMemberSpec verifies required and security-sensitive fields on a merged
// TrainTaskSpec before creating child TrainTasks.
func ValidateMemberSpec(spec trainjobv1alpha1.TrainTaskSpec) error {
	if err := validateMemberEntrypoint(&spec); err != nil {
		return err
	}
	if err := naming.ValidateWorkingDir(spec.WorkingDir); err != nil {
		return err
	}
	if spec.InstanceTypeRef != "" {
		if err := naming.ValidateResourceName(spec.InstanceTypeRef); err != nil {
			return err
		}
	}
	if err := validateMemberEnv(spec.Env); err != nil {
		return err
	}
	return validateMemberMounts(&spec)
}

func validateMemberEntrypoint(spec *trainjobv1alpha1.TrainTaskSpec) error {
	if len(spec.Roles) == 0 {
		if strings.TrimSpace(spec.Image) == "" {
			return fmt.Errorf("image is required")
		}
		if len(spec.Command) == 0 || strings.TrimSpace(strings.Join(spec.Command, "")) == "" {
			return fmt.Errorf("command is required")
		}
		return nil
	}
	if spec.Elastic != nil {
		return fmt.Errorf("roles and elastic are mutually exclusive")
	}
	for _, role := range spec.Roles {
		img := strings.TrimSpace(role.Image)
		if img == "" {
			img = strings.TrimSpace(spec.Image)
		}
		if img == "" {
			return fmt.Errorf("role %q: image is required", role.Name)
		}
		cmd := role.Command
		if len(cmd) == 0 {
			cmd = spec.Command
		}
		if len(cmd) == 0 || strings.TrimSpace(strings.Join(cmd, "")) == "" {
			return fmt.Errorf("role %q: command is required", role.Name)
		}
	}
	return nil
}

func validateMemberEnv(env []corev1.EnvVar) error {
	seenEnv := make(map[string]bool, len(env))
	for _, e := range env {
		if err := naming.ValidateEnvName(e.Name); err != nil {
			return err
		}
		if seenEnv[e.Name] {
			return fmt.Errorf("duplicate env name %q", e.Name)
		}
		seenEnv[e.Name] = true
	}
	return nil
}

func validateMemberMounts(spec *trainjobv1alpha1.TrainTaskSpec) error {
	taken := make([]string, 0, len(spec.SharedStorage)+len(spec.ModelMounts)+len(spec.DatasetMounts))
	recordPath := func(kind, raw string) error {
		if err := naming.ValidateMountPath(raw); err != nil {
			return err
		}
		if naming.PathOverlaps(raw, naming.PlatformShmPath) {
			return fmt.Errorf("%s mountPath %q overlaps %s", kind, raw, naming.PlatformShmPath)
		}
		cleaned := path.Clean(raw)
		for _, prev := range taken {
			if naming.PathOverlaps(cleaned, prev) {
				return fmt.Errorf("%s mountPath %q overlaps %s", kind, raw, prev)
			}
		}
		taken = append(taken, cleaned)
		return nil
	}
	for _, m := range spec.SharedStorage {
		if strings.TrimSpace(m.ClaimName) == "" {
			return fmt.Errorf("sharedStorage claimName is required")
		}
		if err := naming.ValidateSubPath(m.SubPath); err != nil {
			return err
		}
		if err := recordPath("sharedStorage", m.MountPath); err != nil {
			return err
		}
	}
	for _, m := range spec.ModelMounts {
		if err := naming.ValidateResourceName(m.ModelCache); err != nil {
			return err
		}
		if m.Namespace != "" {
			if err := naming.ValidateResourceName(m.Namespace); err != nil {
				return err
			}
		}
		mp := strings.TrimSpace(m.MountPath)
		if mp == "" {
			mp = "/models/" + m.ModelCache
		}
		if err := recordPath("modelMounts", mp); err != nil {
			return err
		}
	}
	for _, m := range spec.DatasetMounts {
		if err := naming.ValidateResourceName(m.Name); err != nil {
			return err
		}
		mp := strings.TrimSpace(m.MountPath)
		if mp == "" {
			mp = "/datasets/" + m.Name
		}
		if err := recordPath("datasetMounts", mp); err != nil {
			return err
		}
	}
	return nil
}

// MemberName returns a deterministic <=63 char child TrainTask name for a named member.
func MemberName(groupName, memberName string) string {
	return naming.QualifiedName(groupName, memberName)
}
