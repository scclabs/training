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
	"reflect"
	"slices"
	"strings"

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
	// TrainJobPrefix matches platform-managed TrainJob labels and annotations.
	TrainJobPrefix = "trainjob.scclabs.dev/"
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
	"imagePullPolicy":               true,
	"podAnnotations":                true,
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
		{"imagePullPolicy", oldSpec.ImagePullPolicy != newSpec.ImagePullPolicy},
		{"podAnnotations", !reflect.DeepEqual(oldSpec.PodAnnotations, newSpec.PodAnnotations)},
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
	errs = append(errs, validateImagePullPolicy(p.Child("imagePullPolicy"), spec.ImagePullPolicy)...)
	errs = append(errs, validatePodAnnotations(p.Child("podAnnotations"), spec.PodAnnotations)...)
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
