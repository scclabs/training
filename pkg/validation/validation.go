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

// Package validation is the single source of truth for TrainTask and
// TrainTaskGroup validation shared across admission webhooks, controllers,
// batch expansion, and contract consistency tests.
package validation

import (
	"fmt"
	"path"
	"reflect"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/naming"
)

const (
	// ReservedContainerNode is the main training container name.
	ReservedContainerNode = "node"
	// ReservedContainerPreflight is the pre-start preflight init container name.
	ReservedContainerPreflight = "trainjob-preflight"

	// QueueNameLabel is the Kueue LocalQueue label key.
	QueueNameLabel = "kueue.x-k8s.io/queue-name"
	// KueuePrefix matches Kueue control labels and annotations.
	KueuePrefix = "kueue.x-k8s.io/"
	// NoQueue opts a task out of default queueing when allowed.
	NoQueue = "none"
	// LabelInstanceType stamps the selected flavor onto rendered objects.
	LabelInstanceType = "trainjob.scclabs.dev/instance-type"
)

var (
	allowedKueueLabels = map[string]bool{
		QueueNameLabel:                           true,
		"kueue.x-k8s.io/priority-class":          true,
		"kueue.x-k8s.io/priority":                true,
		"kueue.x-k8s.io/workload-priority-class": true,
	}
	allowedKueueAnnotations = map[string]bool{
		"kueue.x-k8s.io/priority":                      true,
		"kueue.x-k8s.io/workload-priority-class":       true,
		"kueue.x-k8s.io/max-exec-time-seconds":         true,
		"kueue.x-k8s.io/podset-required-topology":      true,
		"kueue.x-k8s.io/podset-preferred-topology":     true,
		"kueue.x-k8s.io/podset-unconstrained-topology": true,
	}
)

// IsAllowedKueueLabel reports whether label key k may be supplied by users.
func IsAllowedKueueLabel(k string) bool { return allowedKueueLabels[k] }

// IsAllowedKueueAnnotation reports whether annotation key k may be supplied by users.
func IsAllowedKueueAnnotation(k string) bool { return allowedKueueAnnotations[k] }

// Options carries operator policy knobs enforced during validation.
type Options struct {
	EnforceDefaultQueue       bool
	AllowCustomServiceAccount bool
	AllowedDatasetSchemes     []string
	RequireDatasetCSIDriver   bool
	DatasetCSIDriver          string
	SkipModelMountPaths       bool
}

// FrozenSpecFields lists every TrainTaskSpec JSON field frozen within a runID.
// Note: debug is partially frozen (debug.retainOnFailureSeconds frozen; debug.release mutable).
var FrozenSpecFields = map[string]bool{
	"image":                         true,
	"command":                       true,
	"workers":                       true,
	"resources":                     true,
	"gpuType":                       true,
	"instanceTypeRef":               true,
	"modelMounts":                   true,
	"datasetMounts":                 true,
	"workingDir":                    true,
	"imagePullSecrets":              true,
	"nodeSelector":                  true,
	"tolerations":                   true,
	"env":                           true,
	"envFrom":                       true,
	"sharedStorage":                 true,
	"rdma":                          true,
	"masterPort":                    true,
	"configMounts":                  true,
	"scratchMounts":                 true,
	"initContainers":                true,
	"sidecars":                      true,
	"topology":                      true,
	"checkpoint":                    true,
	"serviceAccountName":            true,
	"runtimeClassName":              true,
	"framework":                     true,
	"completionPolicy":              true,
	"capacityType":                  true,
	"elastic":                       true,
	"roles":                         true,
	"ports":                         true,
	"preflightCheck":                true,
	"terminationGracePeriodSeconds": true,
}

// MutableSpecFields lists TrainTaskSpec JSON fields allowed to change in place within a runID.
// debug is listed here because debug.release is mutable while debug.retainOnFailureSeconds is frozen.
var MutableSpecFields = map[string]bool{
	"description":             true,
	"faultTolerance":          true,
	"ttlSecondsAfterFinished": true,
	"excludedNodes":           true,
	"resumeToken":             true,
	"runID":                   true,
	"suspend":                 true,
	"debug":                   true,
}

// ValidateTrainTaskCreate validates a TrainTask on creation (and controller defense-in-depth).
func ValidateTrainTaskCreate(task *trainjobv1alpha1.TrainTask, opts Options) field.ErrorList {
	errs := validateMetadata(task, opts)
	return append(errs, ValidateTrainTaskSpec(&task.Spec, field.NewPath("spec"), opts)...)
}

// ValidateTrainTaskUpdate validates an update transition from oldTask to newTask.
func ValidateTrainTaskUpdate(oldTask, newTask *trainjobv1alpha1.TrainTask, opts Options) field.ErrorList {
	errs := ValidateTrainTaskCreate(newTask, opts)
	if newTask.Spec.RunID < oldTask.Spec.RunID {
		errs = append(errs, field.Invalid(field.NewPath("spec", "runID"), newTask.Spec.RunID,
			"runID cannot decrease"))
	}
	if newTask.Spec.RunID == oldTask.Spec.RunID {
		errs = append(errs, ValidateRunIDImmutability(&oldTask.Spec, &newTask.Spec)...)
	}
	return errs
}

// ValidateRunIDImmutability enforces that worker/runtime fields do not mutate within the same runID.
func ValidateRunIDImmutability(oldSpec, newSpec *trainjobv1alpha1.TrainTaskSpec) field.ErrorList {
	specPath := field.NewPath("spec")
	const msg = "can only change with a re-run (increment spec.runID)"
	checks := []struct {
		name    string
		changed bool
	}{
		{"image", oldSpec.Image != newSpec.Image},
		{"command", !slices.Equal(oldSpec.Command, newSpec.Command)},
		{"workers", oldSpec.Workers != newSpec.Workers},
		{"resources", !reflect.DeepEqual(oldSpec.Resources, newSpec.Resources)},
		{"gpuType", oldSpec.GPUType != newSpec.GPUType},
		{"instanceTypeRef", oldSpec.InstanceTypeRef != newSpec.InstanceTypeRef},
		{"modelMounts", !reflect.DeepEqual(oldSpec.ModelMounts, newSpec.ModelMounts)},
		{"datasetMounts", !reflect.DeepEqual(oldSpec.DatasetMounts, newSpec.DatasetMounts)},
		{"workingDir", oldSpec.WorkingDir != newSpec.WorkingDir},
		{"imagePullSecrets", !reflect.DeepEqual(oldSpec.ImagePullSecrets, newSpec.ImagePullSecrets)},
		{"nodeSelector", !reflect.DeepEqual(oldSpec.NodeSelector, newSpec.NodeSelector)},
		{"tolerations", !reflect.DeepEqual(oldSpec.Tolerations, newSpec.Tolerations)},
		{"env", !reflect.DeepEqual(oldSpec.Env, newSpec.Env)},
		{"envFrom", !reflect.DeepEqual(oldSpec.EnvFrom, newSpec.EnvFrom)},
		{"sharedStorage", !reflect.DeepEqual(oldSpec.SharedStorage, newSpec.SharedStorage)},
		{"rdma", !reflect.DeepEqual(oldSpec.RDMA, newSpec.RDMA)},
		{"masterPort", !reflect.DeepEqual(oldSpec.MasterPort, newSpec.MasterPort)},
		{"configMounts", !reflect.DeepEqual(oldSpec.ConfigMounts, newSpec.ConfigMounts)},
		{"scratchMounts", !reflect.DeepEqual(oldSpec.ScratchMounts, newSpec.ScratchMounts)},
		{"initContainers", !reflect.DeepEqual(oldSpec.InitContainers, newSpec.InitContainers)},
		{"sidecars", !reflect.DeepEqual(oldSpec.Sidecars, newSpec.Sidecars)},
		{"topology", !reflect.DeepEqual(oldSpec.Topology, newSpec.Topology)},
		{"checkpoint", !reflect.DeepEqual(oldSpec.Checkpoint, newSpec.Checkpoint)},
		{"serviceAccountName", oldSpec.ServiceAccountName != newSpec.ServiceAccountName},
		{"runtimeClassName", oldSpec.RuntimeClassName != newSpec.RuntimeClassName},
		{"framework", oldSpec.Framework != newSpec.Framework},
		{"completionPolicy", oldSpec.CompletionPolicy != newSpec.CompletionPolicy},
		{"capacityType", oldSpec.CapacityType != newSpec.CapacityType},
		{"elastic", !reflect.DeepEqual(oldSpec.Elastic, newSpec.Elastic)},
		{"roles", !reflect.DeepEqual(oldSpec.Roles, newSpec.Roles)},
		{"ports", !reflect.DeepEqual(oldSpec.Ports, newSpec.Ports)},
		{"preflightCheck", !reflect.DeepEqual(oldSpec.PreflightCheck, newSpec.PreflightCheck)},
		{
			"terminationGracePeriodSeconds",
			!reflect.DeepEqual(oldSpec.TerminationGracePeriodSeconds, newSpec.TerminationGracePeriodSeconds),
		},
	}
	var errs field.ErrorList
	for _, c := range checks {
		if c.changed {
			errs = append(errs, field.Forbidden(specPath.Child(c.name), c.name+" "+msg))
		}
	}
	oldRetain := int64(0)
	if oldSpec.Debug != nil {
		oldRetain = oldSpec.Debug.RetainOnFailureSeconds
	}
	newRetain := int64(0)
	if newSpec.Debug != nil {
		newRetain = newSpec.Debug.RetainOnFailureSeconds
	}
	if oldRetain != newRetain {
		errs = append(errs, field.Forbidden(
			specPath.Child("debug", "retainOnFailureSeconds"),
			"debug.retainOnFailureSeconds "+msg,
		))
	}
	return errs
}

// ValidateTrainTaskSpec validates a TrainTaskSpec at root path p.
func ValidateTrainTaskSpec(
	spec *trainjobv1alpha1.TrainTaskSpec,
	p *field.Path,
	opts Options,
) field.ErrorList {
	var errs field.ErrorList
	if len(spec.Roles) == 0 {
		if strings.TrimSpace(spec.Image) == "" {
			errs = append(errs, field.Required(p.Child("image"), "image is required"))
		}
		if len(spec.Command) == 0 || strings.TrimSpace(strings.Join(spec.Command, "")) == "" {
			errs = append(errs, field.Required(p.Child("command"), "startup command is required"))
		}
	} else {
		if spec.Elastic != nil {
			errs = append(errs, field.Invalid(p.Child("elastic"), spec.Elastic,
				"spec.roles and spec.elastic are mutually exclusive"))
		}
		errs = append(errs, validateRoles(p, spec)...)
	}

	if spec.Elastic != nil {
		if spec.Elastic.MinWorkers < 1 {
			errs = append(errs, field.Invalid(p.Child("elastic", "minWorkers"),
				spec.Elastic.MinWorkers, "minWorkers must be >= 1"))
		}
		if spec.Elastic.MaxWorkers < spec.Elastic.MinWorkers {
			errs = append(errs, field.Invalid(p.Child("elastic", "maxWorkers"),
				spec.Elastic.MaxWorkers, "maxWorkers must be >= minWorkers"))
		}
	}

	if err := naming.ValidateWorkingDir(spec.WorkingDir); err != nil {
		errs = append(errs, field.Invalid(p.Child("workingDir"), spec.WorkingDir, err.Error()))
	}
	if spec.InstanceTypeRef != "" {
		if err := naming.ValidateResourceName(spec.InstanceTypeRef); err != nil {
			errs = append(errs, field.Invalid(p.Child("instanceTypeRef"), spec.InstanceTypeRef, err.Error()))
		}
	}

	errs = append(errs, validateResources(p.Child("resources"), spec.Resources)...)
	errs = append(errs, validateEnv(p.Child("env"), spec.Env)...)
	errs = append(errs, validateEnvFrom(p.Child("envFrom"), spec.EnvFrom)...)
	errs = append(errs, validateImagePullSecrets(p.Child("imagePullSecrets"), spec.ImagePullSecrets)...)
	errs = append(errs, ValidateAllMounts(p, spec, opts)...)
	errs = append(errs, validatePorts(p.Child("ports"), spec.Ports)...)
	errs = append(errs, validateTopology(p.Child("topology"), spec.Topology)...)
	errs = append(errs, validateCheckpoint(p.Child("checkpoint"), spec.Checkpoint, spec.SharedStorage)...)
	errs = append(errs, validateInitContainers(p.Child("initContainers"), spec.InitContainers)...)
	errs = append(errs, validateSidecars(p.Child("sidecars"), spec.Sidecars, spec.InitContainers)...)
	errs = append(errs, validateCrossContainerExposedPorts(p, spec)...)
	errs = append(errs, validatePreflight(p.Child("preflightCheck"), spec.PreflightCheck)...)
	errs = append(errs, validateDebug(p.Child("debug"), spec.Debug)...)
	errs = append(errs, validateExcludedNodes(p.Child("excludedNodes"), spec.ExcludedNodes)...)
	errs = append(errs, validateServiceAccount(p.Child("serviceAccountName"), spec.ServiceAccountName, opts)...)
	errs = append(errs, validateRuntimeClass(p.Child("runtimeClassName"), spec.RuntimeClassName)...)
	return errs
}

func validateMetadata(task *trainjobv1alpha1.TrainTask, opts Options) field.ErrorList {
	var errs field.ErrorList
	labelsPath := field.NewPath("metadata", "labels")
	for k, v := range task.Labels {
		if strings.HasPrefix(k, KueuePrefix) && !IsAllowedKueueLabel(k) {
			errs = append(errs, field.Forbidden(labelsPath.Key(k),
				"internal Kueue control labels cannot be set by users"))
		}
		if k == QueueNameLabel && opts.EnforceDefaultQueue && strings.TrimSpace(v) == NoQueue {
			errs = append(errs, field.Forbidden(labelsPath.Key(k),
				"queue opt-out (none) is disabled when default queue enforcement is active"))
		}
		if k == LabelInstanceType && v != task.Spec.InstanceTypeRef {
			errs = append(errs, field.Forbidden(labelsPath.Key(k),
				"trainjob.scclabs.dev/instance-type label cannot be spoofed; use spec.instanceTypeRef"))
		}
	}
	annPath := field.NewPath("metadata", "annotations")
	for k := range task.Annotations {
		if strings.HasPrefix(k, KueuePrefix) && !IsAllowedKueueAnnotation(k) {
			errs = append(errs, field.Forbidden(annPath.Key(k),
				"internal Kueue control annotations cannot be set by users"))
		}
	}
	return errs
}

func validateRoles(root *field.Path, spec *trainjobv1alpha1.TrainTaskSpec) field.ErrorList {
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

func validatePorts(p *field.Path, ports []trainjobv1alpha1.ContainerPortSpec) field.ErrorList {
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
func validateCrossContainerExposedPorts(root *field.Path, spec *trainjobv1alpha1.TrainTaskSpec) field.ErrorList {
	if len(spec.Sidecars) == 0 {
		return nil
	}
	checkGroup := func(workerPorts []trainjobv1alpha1.ContainerPortSpec, isLeader bool) field.ErrorList {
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
	sidecars []trainjobv1alpha1.SidecarSpec,
	inits []trainjobv1alpha1.InitContainerSpec,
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

func validatePreflight(p *field.Path, pf *trainjobv1alpha1.PreflightCheckSpec) field.ErrorList {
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

func validateDebug(p *field.Path, d *trainjobv1alpha1.DebugSpec) field.ErrorList {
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

func validateResources(resPath *field.Path, res trainjobv1alpha1.WorkerResources) field.ErrorList {
	var errs field.ErrorList
	if res.CPU != "" {
		qty, err := resource.ParseQuantity(res.CPU)
		if err != nil {
			errs = append(errs, field.Invalid(resPath.Child("cpu"), res.CPU,
				fmt.Sprintf("invalid quantity: %v", err)))
		} else if qty.Sign() <= 0 {
			errs = append(errs, field.Invalid(resPath.Child("cpu"), res.CPU,
				"must be greater than zero"))
		}
	}
	if res.Memory != "" {
		qty, err := resource.ParseQuantity(res.Memory)
		if err != nil {
			errs = append(errs, field.Invalid(resPath.Child("memory"), res.Memory,
				fmt.Sprintf("invalid quantity: %v", err)))
		} else if qty.Sign() <= 0 {
			errs = append(errs, field.Invalid(resPath.Child("memory"), res.Memory,
				"must be greater than zero"))
		}
	}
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

type mountPathTracker struct {
	taken []string
	errs  field.ErrorList
}

func (m *mountPathTracker) check(idx *field.Path, rawPath string) {
	if err := naming.ValidateMountPath(rawPath); err != nil {
		m.errs = append(m.errs, field.Invalid(idx, rawPath, err.Error()))
		return
	}
	if naming.PathOverlaps(rawPath, naming.PlatformShmPath) {
		m.errs = append(m.errs, field.Invalid(idx, rawPath,
			"cannot mount over platform shared memory /dev/shm"))
		return
	}
	cleaned := path.Clean(rawPath)
	for _, prev := range m.taken {
		if naming.PathOverlaps(cleaned, prev) {
			m.errs = append(m.errs, field.Invalid(idx, rawPath, fmt.Sprintf("overlaps with %s", prev)))
		}
	}
	m.taken = append(m.taken, cleaned)
}

// ValidateAllMounts validates every mount kind on spec and checks cross-type path overlaps.
func ValidateAllMounts(
	root *field.Path,
	spec *trainjobv1alpha1.TrainTaskSpec,
	opts Options,
) field.ErrorList {
	total := len(spec.SharedStorage) + len(spec.DatasetMounts) + len(spec.ModelMounts) +
		len(spec.ConfigMounts) + len(spec.ScratchMounts)
	tracker := &mountPathTracker{taken: make([]string, 0, total)}
	validateSharedStorageMounts(root.Child("sharedStorage"), spec.SharedStorage, tracker)
	validateDatasetMounts(root.Child("datasetMounts"), spec.DatasetMounts, tracker, opts)
	if !opts.SkipModelMountPaths {
		validateModelMounts(root.Child("modelMounts"), spec.ModelMounts, tracker)
	}
	validateConfigMounts(root.Child("configMounts"), spec.ConfigMounts, tracker)
	validateScratchMounts(root.Child("scratchMounts"), spec.ScratchMounts, tracker)
	return tracker.errs
}

// CollectNonModelMountPaths returns cleaned mount paths for all mount types except modelMounts.
func CollectNonModelMountPaths(spec *trainjobv1alpha1.TrainTaskSpec) []string {
	total := len(spec.SharedStorage) + len(spec.DatasetMounts) + len(spec.ConfigMounts) + len(spec.ScratchMounts)
	paths := make([]string, 0, total)
	for _, m := range spec.SharedStorage {
		paths = append(paths, path.Clean(m.MountPath))
	}
	for _, m := range spec.DatasetMounts {
		mp := strings.TrimSpace(m.MountPath)
		if mp == "" {
			mp = "/datasets/" + m.Name
		}
		paths = append(paths, path.Clean(mp))
	}
	for _, m := range spec.ConfigMounts {
		paths = append(paths, path.Clean(m.MountPath))
	}
	for _, m := range spec.ScratchMounts {
		paths = append(paths, path.Clean(m.MountPath))
	}
	return paths
}

func validateSharedStorageMounts(
	storagePath *field.Path,
	storage []trainjobv1alpha1.StorageMount,
	t *mountPathTracker,
) {
	for i, m := range storage {
		if strings.TrimSpace(m.ClaimName) == "" {
			t.errs = append(t.errs, field.Required(storagePath.Index(i).Child("claimName"),
				"claimName is required"))
		}
		if err := naming.ValidateSubPath(m.SubPath); err != nil {
			t.errs = append(t.errs, field.Invalid(storagePath.Index(i).Child("subPath"), m.SubPath, err.Error()))
		}
		t.check(storagePath.Index(i).Child("mountPath"), m.MountPath)
	}
}

func validateDatasetMounts(
	datasetPath *field.Path,
	datasets []trainjobv1alpha1.DatasetMountSpec,
	t *mountPathTracker,
	opts Options,
) {
	seenDataset := make(map[string]bool, len(datasets))
	for i, ds := range datasets {
		dp := datasetPath.Index(i)
		if err := naming.ValidateResourceName(ds.Name); err != nil {
			t.errs = append(t.errs, field.Invalid(dp.Child("name"), ds.Name, err.Error()))
		} else if seenDataset[ds.Name] {
			t.errs = append(t.errs, field.Duplicate(dp.Child("name"), ds.Name))
		}
		seenDataset[ds.Name] = true
		hasURI := strings.TrimSpace(ds.URI) != ""
		hasClaim := strings.TrimSpace(ds.ClaimName) != ""
		switch {
		case !hasURI && !hasClaim:
			t.errs = append(t.errs, field.Required(dp, "must set either uri or claimName"))
		case hasURI && hasClaim:
			t.errs = append(t.errs, field.Invalid(dp, "", "cannot set both uri and claimName"))
		case hasURI:
			if opts.RequireDatasetCSIDriver && strings.TrimSpace(opts.DatasetCSIDriver) == "" {
				t.errs = append(t.errs, field.Forbidden(dp.Child("uri"),
					"CSI dataset URI mounts require operator --dataset-csi-driver configuration"))
			}
			if err := naming.ValidateDatasetURI(ds.URI, opts.AllowedDatasetSchemes); err != nil {
				t.errs = append(t.errs, field.Invalid(dp.Child("uri"), ds.URI, err.Error()))
			}
		case hasClaim:
			if err := naming.ValidateResourceName(ds.ClaimName); err != nil {
				t.errs = append(t.errs, field.Invalid(dp.Child("claimName"), ds.ClaimName, err.Error()))
			}
		}
		if ds.SecretRef != "" {
			if err := naming.ValidateResourceName(ds.SecretRef); err != nil {
				t.errs = append(t.errs, field.Invalid(dp.Child("secretRef"), ds.SecretRef, err.Error()))
			}
		}
		if err := naming.ValidateSubPath(ds.SubPath); err != nil {
			t.errs = append(t.errs, field.Invalid(dp.Child("subPath"), ds.SubPath, err.Error()))
		}
		mp := strings.TrimSpace(ds.MountPath)
		if mp == "" {
			mp = "/datasets/" + ds.Name
		}
		t.check(dp.Child("mountPath"), mp)
	}
}

func validateModelMounts(
	modelPath *field.Path,
	models []trainjobv1alpha1.ModelMountSpec,
	t *mountPathTracker,
) {
	for i, m := range models {
		if err := naming.ValidateResourceName(m.ModelCache); err != nil {
			t.errs = append(t.errs, field.Invalid(modelPath.Index(i).Child("modelCache"),
				m.ModelCache, err.Error()))
			continue
		}
		if m.Namespace != "" {
			if err := naming.ValidateResourceName(m.Namespace); err != nil {
				t.errs = append(t.errs, field.Invalid(modelPath.Index(i).Child("namespace"),
					m.Namespace, err.Error()))
			}
		}
		mp := strings.TrimSpace(m.MountPath)
		if mp == "" {
			mp = "/models/" + m.ModelCache
		}
		t.check(modelPath.Index(i).Child("mountPath"), mp)
	}
}

func validateConfigMounts(
	configPath *field.Path,
	configs []trainjobv1alpha1.ConfigMount,
	t *mountPathTracker,
) {
	for i, m := range configs {
		cp := configPath.Index(i)
		hasCM := strings.TrimSpace(m.ConfigMapName) != ""
		hasSec := strings.TrimSpace(m.SecretName) != ""
		switch {
		case !hasCM && !hasSec:
			t.errs = append(t.errs, field.Required(cp, "must set either configMapName or secretName"))
		case hasCM && hasSec:
			t.errs = append(t.errs, field.Invalid(cp, "", "cannot set both configMapName and secretName"))
		case hasCM:
			if err := naming.ValidateResourceName(m.ConfigMapName); err != nil {
				t.errs = append(t.errs, field.Invalid(cp.Child("configMapName"), m.ConfigMapName, err.Error()))
			}
		case hasSec:
			if err := naming.ValidateResourceName(m.SecretName); err != nil {
				t.errs = append(t.errs, field.Invalid(cp.Child("secretName"), m.SecretName, err.Error()))
			}
		}
		if m.DefaultMode != nil && (*m.DefaultMode < 0 || *m.DefaultMode > 0o777) {
			t.errs = append(t.errs, field.Invalid(cp.Child("defaultMode"), *m.DefaultMode,
				"defaultMode must be between 0 and 0777"))
		}
		for ji, item := range m.Items {
			if err := naming.ValidateRelativeKeyPath(item.Path); err != nil {
				t.errs = append(t.errs, field.Invalid(cp.Child("items").Index(ji).Child("path"),
					item.Path, err.Error()))
			}
		}
		t.check(cp.Child("mountPath"), m.MountPath)
	}
}

func validateScratchMounts(
	scratchPath *field.Path,
	scratches []trainjobv1alpha1.ScratchMount,
	t *mountPathTracker,
) {
	for i, m := range scratches {
		if m.Medium != "" && m.Medium != corev1.StorageMediumMemory {
			t.errs = append(t.errs, field.Invalid(scratchPath.Index(i).Child("medium"), m.Medium,
				"medium must be empty or Memory"))
		}
		if m.SizeLimit != nil && m.SizeLimit.Sign() <= 0 {
			t.errs = append(t.errs, field.Invalid(scratchPath.Index(i).Child("sizeLimit"), m.SizeLimit.String(),
				"sizeLimit must be greater than zero"))
		}
		t.check(scratchPath.Index(i).Child("mountPath"), m.MountPath)
	}
}

func validateTopology(p *field.Path, topo *trainjobv1alpha1.TopologySpec) field.ErrorList {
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

func validateCheckpoint(
	p *field.Path,
	ckpt *trainjobv1alpha1.CheckpointSpec,
	storage []trainjobv1alpha1.StorageMount,
) field.ErrorList {
	if ckpt == nil {
		return nil
	}
	var errs field.ErrorList
	dp := p.Child("dir")
	if err := naming.ValidateMountPath(ckpt.Dir); err != nil {
		return append(errs, field.Invalid(dp, ckpt.Dir, err.Error()))
	}
	if naming.PathOverlaps(ckpt.Dir, naming.PlatformShmPath) {
		return append(errs, field.Invalid(dp, ckpt.Dir, "checkpoint.dir cannot reside under /dev/shm"))
	}
	if strings.ContainsRune(ckpt.PreStopCommand, '\x00') {
		errs = append(errs, field.Invalid(p.Child("preStopCommand"), "", "must not contain NUL bytes"))
	}
	covered := false
	for _, s := range storage {
		if s.ReadOnly {
			continue
		}
		if naming.ValidateMountPath(s.MountPath) == nil && naming.IsSubPath(s.MountPath, ckpt.Dir) {
			covered = true
			break
		}
	}
	if !covered {
		errs = append(errs, field.Invalid(dp, ckpt.Dir,
			"checkpoint.dir must reside under a writable spec.sharedStorage mountPath"))
	}
	return errs
}

func validateInitContainers(
	p *field.Path,
	inits []trainjobv1alpha1.InitContainerSpec,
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
