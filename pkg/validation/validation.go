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

// Package validation is the single source of truth for TrainTask validation
// shared across admission webhooks, controllers, and contract consistency tests.
package validation

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
)

const (
	// ReservedContainerNode is the main training container name.
	ReservedContainerNode = naming.ReservedContainerNode

	// QueueNameLabel is the Kueue LocalQueue label key.
	QueueNameLabel = "kueue.x-k8s.io/queue-name"
	// KueuePrefix matches Kueue control labels and annotations.
	KueuePrefix = "kueue.x-k8s.io/"
	// TrainingPrefix matches platform-managed Training labels and annotations.
	TrainingPrefix = "training.scclabs.dev/"
	// AppKubernetesPrefix matches standard app.kubernetes.io/* control labels.
	AppKubernetesPrefix = "app.kubernetes.io/"
	// JobSetPrefix matches JobSet internal control labels.
	JobSetPrefix = "jobset.sigs.k8s.io/"
	// NoQueue opts a task out of default queueing when allowed.
	NoQueue = "none"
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

// IsReservedPodLabelKey reports whether key k uses a control-plane prefix forbidden in podLabels.
func IsReservedPodLabelKey(k string) bool {
	return strings.HasPrefix(k, KueuePrefix) || strings.HasPrefix(k, TrainingPrefix) ||
		strings.HasPrefix(k, AppKubernetesPrefix) || strings.HasPrefix(k, JobSetPrefix)
}

// IsReservedPodAnnotationKey reports whether key k uses a control-plane prefix forbidden in podAnnotations.
func IsReservedPodAnnotationKey(k string) bool {
	return strings.HasPrefix(k, KueuePrefix) || strings.HasPrefix(k, TrainingPrefix) ||
		strings.HasPrefix(k, JobSetPrefix)
}

// IsAllowedPassthroughLabel reports whether label or annotation key k may be forwarded to child objects.
func IsAllowedPassthroughLabel(k string, prefixes []string) bool {
	if strings.HasPrefix(k, KueuePrefix) {
		return IsAllowedKueueLabel(k)
	}
	if strings.HasPrefix(k, TrainingPrefix) {
		return false
	}
	for _, p := range prefixes {
		if p != "" && strings.HasPrefix(k, p) {
			return true
		}
	}
	return false
}

// FilteredPassthroughKeys returns sorted, deduplicated non-reserved podLabels and podAnnotations
// keys (across spec and roles[]) that do not match prefixes and will be dropped when rendering pods.
func FilteredPassthroughKeys(
	task *trainingv1alpha1.TrainTask,
	prefixes []string,
) (droppedLabels, droppedAnnotations []string) {
	if task == nil {
		return nil, nil
	}
	var lblSet, annSet map[string]struct{}
	collectDropped := func(
		src map[string]string,
		isReserved func(string) bool,
		dst *map[string]struct{},
	) {
		for k := range src {
			if isReserved(k) || IsAllowedPassthroughLabel(k, prefixes) {
				continue
			}
			if *dst == nil {
				*dst = make(map[string]struct{})
			}
			(*dst)[k] = struct{}{}
		}
	}
	collectDropped(task.Spec.PodLabels, IsReservedPodLabelKey, &lblSet)
	collectDropped(task.Spec.PodAnnotations, IsReservedPodAnnotationKey, &annSet)
	for i := range task.Spec.Roles {
		collectDropped(task.Spec.Roles[i].PodLabels, IsReservedPodLabelKey, &lblSet)
		collectDropped(task.Spec.Roles[i].PodAnnotations, IsReservedPodAnnotationKey, &annSet)
	}
	if len(lblSet) > 0 {
		droppedLabels = slices.Sorted(maps.Keys(lblSet))
	}
	if len(annSet) > 0 {
		droppedAnnotations = slices.Sorted(maps.Keys(annSet))
	}
	return droppedLabels, droppedAnnotations
}

// FormatFilteredPassthroughWarning formats an actionable warning when user-supplied podLabels
// or podAnnotations will be dropped because they do not match --passthrough-label-prefixes.
// Returns an empty string when all non-reserved keys are allowlisted (or none are specified).
func FormatFilteredPassthroughWarning(task *trainingv1alpha1.TrainTask, prefixes []string) string {
	droppedLabels, droppedAnns := FilteredPassthroughKeys(task, prefixes)
	if len(droppedLabels) == 0 && len(droppedAnns) == 0 {
		return ""
	}
	parts := make([]string, 0, 2)
	if len(droppedLabels) > 0 {
		parts = append(parts, fmt.Sprintf("podLabels [%s]", strings.Join(droppedLabels, ", ")))
	}
	if len(droppedAnns) > 0 {
		parts = append(parts, fmt.Sprintf("podAnnotations [%s]", strings.Join(droppedAnns, ", ")))
	}
	return fmt.Sprintf(
		"%s do not match --passthrough-label-prefixes and will be omitted from rendered pods",
		strings.Join(parts, " and "),
	)
}

// Options carries operator policy knobs enforced during validation.
type Options struct {
	DefaultQueueName            string
	EnforceDefaultQueue         bool
	AllowCustomServiceAccount   bool
	AllowHostNetwork            bool
	RequireNonRoot              bool
	DisableAutoSSHSecret        bool
	RuntimeImageDisabled        bool
	DefaultPreflightMinReplicas int32
	DeniedPriorityClasses       []string
	AllowedRuntimeClasses       []string
	AllowedSchedulers           []string
	PassthroughLabelPrefixes    []string
	GPUResourceNames            []string
	RDMAResourceName            string
}

// FrozenSpecFields lists every TrainTaskSpec JSON field frozen within a runID.
// Note: debug is partially frozen (debug.retainOnFailureSeconds frozen; debug.releaseToken mutable).
var FrozenSpecFields = map[string]bool{
	"image":                         true,
	"command":                       true,
	"args":                          true,
	"script":                        true,
	"roles":                         true,
	"leaderRole":                    true,
	"successPolicy":                 true,
	"resources":                     true,
	"workingDir":                    true,
	"imagePullSecrets":              true,
	"imagePullPolicy":               true,
	"podLabels":                     true,
	"podAnnotations":                true,
	"nodeSelector":                  true,
	"tolerations":                   true,
	"env":                           true,
	"envFrom":                       true,
	"volumes":                       true,
	"initContainers":                true,
	"sidecars":                      true,
	"topology":                      true,
	"spreadPolicy":                  true,
	"checkpoint":                    true,
	"preStopCommand":                true,
	"schedulerName":                 true,
	"priorityClassName":             true,
	"securityContext":               true,
	"serviceAccountName":            true,
	"runtimeClassName":              true,
	"rdma":                          true,
	"masterPort":                    true,
	"hostfile":                      true,
	"ssh":                           true,
	"preflight":                     true,
	"terminationGracePeriodSeconds": true,
}

// MutableSpecFields lists TrainTaskSpec JSON fields allowed to change in place within a runID.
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

// ResourceListSemanticEqual compares two ResourceLists using Kubernetes Quantity semantics
// (e.g. "1000m" == "1" and "1024Mi" == "1Gi"), treating nil and empty maps as equal.
func ResourceListSemanticEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, qa := range a {
		qb, ok := b[k]
		if !ok || qa.Cmp(qb) != 0 {
			return false
		}
	}
	return true
}

// ValidateTrainTaskMetadata validates TrainTask metadata (name, labels, annotations)
// without re-validating spec fields.
func ValidateTrainTaskMetadata(task *trainingv1alpha1.TrainTask, opts Options) field.ErrorList {
	return validateMetadata(task, opts)
}

// ValidateTrainTaskCreate validates a TrainTask on creation (and controller defense-in-depth).
func ValidateTrainTaskCreate(task *trainingv1alpha1.TrainTask, opts Options) field.ErrorList {
	errs := validateMetadata(task, opts)
	return append(errs, ValidateTrainTaskSpec(&task.Spec, field.NewPath("spec"), opts)...)
}

// ValidateTrainTaskUpdate validates an update transition from oldTask to newTask.
func ValidateTrainTaskUpdate(oldTask, newTask *trainingv1alpha1.TrainTask, opts Options) field.ErrorList {
	// Always allow deletion/finalizer updates so terminating tasks are never stuck after policy tightening.
	if !newTask.DeletionTimestamp.IsZero() {
		return nil
	}
	var errs field.ErrorList
	if newTask.Spec.RunID < oldTask.Spec.RunID {
		errs = append(errs, field.Invalid(field.NewPath("spec", "runID"), newTask.Spec.RunID,
			"runID cannot decrease"))
	}
	if newTask.Spec.RunID == oldTask.Spec.RunID {
		immutErrs := ValidateRunIDImmutability(&oldTask.Spec, &newTask.Spec)
		errs = append(errs, immutErrs...)
		// Allow suspending a running task within the same runID even if operator security guardrails
		// were tightened after creation, as long as no frozen fields changed and metadata/mutable fields are valid.
		if newTask.Spec.Suspend && !oldTask.Spec.Suspend && len(immutErrs) == 0 {
			specPath := field.NewPath("spec")
			errs = append(errs, validateMetadata(newTask, opts)...)
			errs = append(errs, validateCoreEnumsAndLimits(specPath, &newTask.Spec)...)
			errs = append(errs, validateFaultTolerance(specPath.Child("faultTolerance"), newTask.Spec.FaultTolerance)...)
			errs = append(errs, validateExcludedNodes(specPath.Child("excludedNodes"), newTask.Spec.ExcludedNodes)...)
			if newTask.Spec.Debug != nil && len(newTask.Spec.Debug.ReleaseToken) > 64 {
				errs = append(errs, field.TooLong(
					specPath.Child("debug", "releaseToken"), newTask.Spec.Debug.ReleaseToken, 64,
				))
			}
			return errs
		}
	}
	return append(ValidateTrainTaskCreate(newTask, opts), errs...)
}

// ValidateRunIDImmutability enforces that runtime fields do not mutate within the same runID.
func ValidateRunIDImmutability(oldSpec, newSpec *trainingv1alpha1.TrainTaskSpec) field.ErrorList {
	specPath := field.NewPath("spec")
	const msg = "can only change with a re-run (increment spec.runID)"
	checks := []struct {
		name    string
		changed bool
	}{
		{"image", oldSpec.Image != newSpec.Image},
		{"command", !slices.Equal(oldSpec.Command, newSpec.Command)},
		{"args", !slices.Equal(oldSpec.Args, newSpec.Args)},
		{"script", oldSpec.Script != newSpec.Script},
		{"roles", !rolesEqual(oldSpec.Roles, newSpec.Roles)},
		{"leaderRole", oldSpec.LeaderRole != newSpec.LeaderRole},
		{"successPolicy", !reflect.DeepEqual(oldSpec.SuccessPolicy, newSpec.SuccessPolicy)},
		{"resources", !ResourceListSemanticEqual(oldSpec.Resources, newSpec.Resources)},
		{"workingDir", oldSpec.WorkingDir != newSpec.WorkingDir},
		{"imagePullSecrets", !reflect.DeepEqual(oldSpec.ImagePullSecrets, newSpec.ImagePullSecrets)},
		{"imagePullPolicy", oldSpec.ImagePullPolicy != newSpec.ImagePullPolicy},
		{"podLabels", !maps.Equal(oldSpec.PodLabels, newSpec.PodLabels)},
		{"podAnnotations", !maps.Equal(oldSpec.PodAnnotations, newSpec.PodAnnotations)},
		{"nodeSelector", !maps.Equal(oldSpec.NodeSelector, newSpec.NodeSelector)},
		{"tolerations", !reflect.DeepEqual(oldSpec.Tolerations, newSpec.Tolerations)},
		{"env", !reflect.DeepEqual(oldSpec.Env, newSpec.Env)},
		{"envFrom", !reflect.DeepEqual(oldSpec.EnvFrom, newSpec.EnvFrom)},
		{"volumes", !volumesEqual(oldSpec.Volumes, newSpec.Volumes)},
		{"initContainers", !initContainersEqual(oldSpec.InitContainers, newSpec.InitContainers)},
		{"sidecars", !sidecarsEqual(oldSpec.Sidecars, newSpec.Sidecars)},
		{"topology", !reflect.DeepEqual(oldSpec.Topology, newSpec.Topology)},
		{"spreadPolicy", oldSpec.SpreadPolicy != newSpec.SpreadPolicy},
		{"checkpoint", !reflect.DeepEqual(oldSpec.Checkpoint, newSpec.Checkpoint)},
		{"preStopCommand", oldSpec.PreStopCommand != newSpec.PreStopCommand},
		{"schedulerName", oldSpec.SchedulerName != newSpec.SchedulerName},
		{"priorityClassName", oldSpec.PriorityClassName != newSpec.PriorityClassName},
		{"securityContext", !reflect.DeepEqual(oldSpec.SecurityContext, newSpec.SecurityContext)},
		{"serviceAccountName", oldSpec.ServiceAccountName != newSpec.ServiceAccountName},
		{"runtimeClassName", oldSpec.RuntimeClassName != newSpec.RuntimeClassName},
		{"rdma", !reflect.DeepEqual(oldSpec.RDMA, newSpec.RDMA)},
		{"masterPort", !reflect.DeepEqual(oldSpec.MasterPort, newSpec.MasterPort)},
		{"hostfile", !reflect.DeepEqual(oldSpec.Hostfile, newSpec.Hostfile)},
		{"ssh", !reflect.DeepEqual(oldSpec.SSH, newSpec.SSH)},
		{"preflight", !reflect.DeepEqual(oldSpec.Preflight, newSpec.Preflight)},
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

func rolesEqual(a, b []trainingv1alpha1.RoleSpec) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		ra, rb := a[i], b[i]
		if !ResourceListSemanticEqual(ra.Resources, rb.Resources) ||
			!maps.Equal(ra.PodLabels, rb.PodLabels) ||
			!maps.Equal(ra.PodAnnotations, rb.PodAnnotations) ||
			!maps.Equal(ra.NodeSelector, rb.NodeSelector) {
			return false
		}
		ra.Resources, rb.Resources = nil, nil
		ra.PodLabels, rb.PodLabels = nil, nil
		ra.PodAnnotations, rb.PodAnnotations = nil, nil
		ra.NodeSelector, rb.NodeSelector = nil, nil
		if !reflect.DeepEqual(ra, rb) {
			return false
		}
	}
	return true
}

func initContainersEqual(a, b []trainingv1alpha1.InitContainerSpec) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		ia, ib := a[i], b[i]
		if !ResourceListSemanticEqual(ia.Resources, ib.Resources) {
			return false
		}
		ia.Resources, ib.Resources = nil, nil
		if !reflect.DeepEqual(ia, ib) {
			return false
		}
	}
	return true
}

func sidecarsEqual(a, b []trainingv1alpha1.SidecarSpec) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		sa, sb := a[i], b[i]
		if !ResourceListSemanticEqual(sa.Resources, sb.Resources) {
			return false
		}
		sa.Resources, sb.Resources = nil, nil
		if !reflect.DeepEqual(sa, sb) {
			return false
		}
	}
	return true
}

func volumesEqual(a, b []trainingv1alpha1.TrainTaskVolume) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		va, vb := a[i], b[i]
		if va.EmptyDir != nil && vb.EmptyDir != nil {
			if (va.EmptyDir.SizeLimit == nil) != (vb.EmptyDir.SizeLimit == nil) {
				return false
			}
			if va.EmptyDir.SizeLimit != nil && va.EmptyDir.SizeLimit.Cmp(*vb.EmptyDir.SizeLimit) != 0 {
				return false
			}
			edA, edB := *va.EmptyDir, *vb.EmptyDir
			edA.SizeLimit, edB.SizeLimit = nil, nil
			va.EmptyDir, vb.EmptyDir = &edA, &edB
		}
		if !reflect.DeepEqual(va, vb) {
			return false
		}
	}
	return true
}

// ValidateTrainTaskSpec validates a TrainTaskSpec at root path p.
func ValidateTrainTaskSpec(
	spec *trainingv1alpha1.TrainTaskSpec,
	p *field.Path,
	opts Options,
) field.ErrorList {
	var errs field.ErrorList
	errs = append(errs, validateCoreEnumsAndLimits(p, spec)...)
	if spec.Image != "" {
		if err := validateImageRef(spec.Image, false); err != nil {
			errs = append(errs, field.Invalid(p.Child("image"), spec.Image, err.Error()))
		}
	}
	errs = append(errs, validateExecutionSpec(p, spec.Command, spec.Args, spec.Script, false)...)
	errs = append(errs, validateRoles(p, spec, opts)...)

	definedRoles := collectRoleNames(spec.Roles)
	errs = append(errs, validateLeaderAndSuccessPolicy(p, spec, definedRoles)...)
	errs = append(errs, validateDependsOnDAG(p.Child("roles"), spec.Roles, definedRoles)...)

	if err := naming.ValidateWorkingDir(spec.WorkingDir); err != nil {
		errs = append(errs, field.Invalid(p.Child("workingDir"), spec.WorkingDir, err.Error()))
	} else if len(spec.WorkingDir) > 512 {
		errs = append(errs, field.TooLong(p.Child("workingDir"), spec.WorkingDir, 512))
	}
	errs = append(errs, validateMainResources(p.Child("resources"), spec.Resources, 12, spec.RDMA, opts)...)
	errs = append(errs, validateFaultTolerance(p.Child("faultTolerance"), spec.FaultTolerance)...)
	errs = append(errs, validateEnv(p.Child("env"), spec.Env, allRolesDisableRendezvous(spec.Roles), 256)...)
	errs = append(errs, validateEnvFrom(p.Child("envFrom"), spec.EnvFrom, 64)...)
	errs = append(errs, validateImagePullSecrets(p.Child("imagePullSecrets"), spec.ImagePullSecrets)...)
	errs = append(errs, validateImagePullPolicy(p.Child("imagePullPolicy"), spec.ImagePullPolicy)...)
	errs = append(errs, validatePodLabels(p.Child("podLabels"), spec.PodLabels)...)
	errs = append(errs, validatePodAnnotations(p.Child("podAnnotations"), spec.PodAnnotations)...)
	errs = append(errs, validateNodeSelector(p.Child("nodeSelector"), spec.NodeSelector)...)
	errs = append(errs, validateTolerations(p.Child("tolerations"), spec.Tolerations)...)
	errs = append(errs, ValidateAllMounts(p, spec, definedRoles)...)
	errs = append(errs, validateTopology(p.Child("topology"), spec.Topology)...)
	errs = append(errs, validateCheckpoint(p.Child("checkpoint"), spec.Checkpoint)...)
	errs = append(errs, validatePreStop(p.Child("preStopCommand"), spec.PreStopCommand)...)
	errs = append(errs, validateSchedulingAndIdentity(p, spec, opts)...)
	errs = append(errs, validateInitContainers(p.Child("initContainers"), spec.InitContainers, definedRoles, opts)...)
	errs = append(errs, validateSidecars(
		p.Child("sidecars"), spec.Sidecars, spec.InitContainers, definedRoles, opts,
	)...)
	errs = append(errs, validateCrossContainerExposedPorts(p, spec)...)
	errs = append(errs, validateHostfile(p.Child("hostfile"), spec.Hostfile, definedRoles)...)
	errs = append(errs, validateSSH(p.Child("ssh"), spec.SSH, spec, definedRoles, opts)...)
	errs = append(errs, validatePreflight(p.Child("preflight"), spec, definedRoles, opts)...)
	errs = append(errs, validateDebug(p.Child("debug"), spec.Debug, spec)...)
	errs = append(errs, validateExcludedNodes(p.Child("excludedNodes"), spec.ExcludedNodes)...)
	return errs
}

// CollectWarnings returns non-fatal admission warnings highlighting local checkpoint paths
// not backed by a writable PVC, external-webhook command roles without runtime accelerator probing,
// Kueue-queued multi-replica roles using spreadPolicy=Required (which can deadlock under Kueue TAS),
// implicit-entrypoint roles skipped by cluster default preflight, or podLabels/podAnnotations that
// do not match --passthrough-label-prefixes.
func CollectWarnings(task *trainingv1alpha1.TrainTask, opts ...Options) []string {
	if task == nil {
		return nil
	}
	var opt Options
	if len(opts) > 0 {
		opt = opts[0]
	}
	spec := &task.Spec
	var warnings []string

	if spec.Checkpoint != nil && strings.HasPrefix(spec.Checkpoint.Dir, "/") &&
		!checkpointCoveredByWritablePVC(spec.Checkpoint.Dir, spec.Volumes, spec.Roles) {
		warnings = append(warnings, fmt.Sprintf(
			"spec.checkpoint.dir %q is a local path not covered by a writable PVC on all roles in spec.volumes; "+
				"checkpoints will be lost across pod restarts unless persisted externally",
			spec.Checkpoint.Dir,
		))
	}

	if w := externalWebhookCommandWarning(spec); w != "" {
		warnings = append(warnings, w)
	}
	warnings = append(warnings, collectTASSpreadWarnings(task, opt.DefaultQueueName)...)
	warnings = append(warnings, collectDefaultPreflightWarnings(spec, opt)...)
	if msg := FormatFilteredPassthroughWarning(task, opt.PassthroughLabelPrefixes); msg != "" {
		warnings = append(warnings, msg)
	}

	return warnings
}

func externalWebhookCommandWarning(spec *trainingv1alpha1.TrainTaskSpec) string {
	if len(spec.Resources) > 0 {
		return ""
	}
	for i := range spec.Roles {
		role := &spec.Roles[i]
		if len(role.Resources) > 0 || role.EffectiveRendezvousScope() == trainingv1alpha1.RendezvousScopeNone {
			continue
		}
		_, _, script := effectiveRoleExec(spec, role)
		if script == "" {
			return fmt.Sprintf(
				"role %q omits resources and uses native command/args with rendezvousScope=%s; "+
					"PET_NPROC_PER_NODE and operator defaultEnvByResource will not be auto-injected "+
					"(pass --nproc_per_node=gpu or inject via external webhook)",
				role.Name, role.EffectiveRendezvousScope(),
			)
		}
	}
	return ""
}

func collectTASSpreadWarnings(task *trainingv1alpha1.TrainTask, defaultQueue string) []string {
	defaultQueue = strings.TrimSpace(defaultQueue)
	queueLabel := strings.TrimSpace(task.Labels[QueueNameLabel])
	queueActive := (queueLabel != "" && queueLabel != NoQueue) ||
		(queueLabel == "" && defaultQueue != "" && defaultQueue != NoQueue)
	if !queueActive {
		return nil
	}
	var warnings []string
	spec := &task.Spec
	for i := range spec.Roles {
		role := &spec.Roles[i]
		if role.Replicas <= 1 {
			continue
		}
		spread := role.SpreadPolicy
		if spread == "" {
			spread = spec.SpreadPolicy
		}
		if spread == trainingv1alpha1.SpreadPolicyRequired {
			warnings = append(warnings, fmt.Sprintf(
				"role %q sets spreadPolicy=Required with replicas=%d on a Kueue-queued task; "+
					"under Kueue Topology-Aware Scheduling (TAS), sub-node replicas bin-packed onto the same host "+
					"will deadlock against hard PodAntiAffinity "+
					"(prefer default spreadPolicy=Preferred unless each replica consumes a full node)",
				role.Name, role.Replicas,
			))
		}
	}
	return warnings
}

func collectDefaultPreflightWarnings(spec *trainingv1alpha1.TrainTaskSpec, opt Options) []string {
	if spec.Preflight != nil || opt.DefaultPreflightMinReplicas <= 0 || opt.RuntimeImageDisabled {
		return nil
	}
	var warnings []string
	for i := range spec.Roles {
		role := &spec.Roles[i]
		if role.Replicas < opt.DefaultPreflightMinReplicas || !roleUsesAcceleratorOrRDMA(spec, role, opt) {
			continue
		}
		cmd, _, script := effectiveRoleExec(spec, role)
		if script == "" && len(cmd) == 0 {
			warnings = append(warnings, fmt.Sprintf(
				"role %q uses implicit image ENTRYPOINT (args-only); cluster default preflight "+
					"(minReplicas=%d) will be skipped for this role (specify explicit command or script to enable)",
				role.Name, opt.DefaultPreflightMinReplicas,
			))
		}
	}
	return warnings
}

func roleUsesAcceleratorOrRDMA(
	spec *trainingv1alpha1.TrainTaskSpec,
	role *trainingv1alpha1.RoleSpec,
	opts Options,
) bool {
	merged := MergeResourceLists(spec.Resources, role.Resources)
	for k, qty := range merged {
		if qty.Sign() > 0 &&
			(IsAcceleratorResourceName(k, opts.GPUResourceNames) || IsRDMAResourceName(k, opts.RDMAResourceName)) {
			return true
		}
	}
	if role.RDMA != nil {
		return *role.RDMA
	}
	return spec.RDMA != nil && *spec.RDMA
}

func validateMetadata(task *trainingv1alpha1.TrainTask, opts Options) field.ErrorList {
	var errs field.ErrorList
	if task.Name != "" {
		if len(task.Name) > naming.MaxDNSLabelLen {
			errs = append(errs, field.TooLong(field.NewPath("metadata", "name"), task.Name, naming.MaxDNSLabelLen))
		}
		if task.Name[0] < 'a' || task.Name[0] > 'z' {
			errs = append(errs, field.Invalid(field.NewPath("metadata", "name"), task.Name,
				"metadata.name must start with a lowercase letter [a-z] for JobSet DNS-1035 compatibility"))
		}
	}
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
