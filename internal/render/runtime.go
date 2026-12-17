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

package render

import (
	"maps"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

type resolvedRole struct {
	name               string
	replicas           int32
	completionRequired *bool
	image              string
	command            []string
	script             string
	workingDir         string
	resources          trainingv1alpha1.WorkerResources
	gpuType            string
	instanceTypeRef    string
	rdma               *bool
	ports              []trainingv1alpha1.ContainerPortSpec
	env                []corev1.EnvVar
	envFrom            []corev1.EnvFromSource
	nodeSelector       map[string]string
	tolerations        []corev1.Toleration
	flavor             *FlavorShape
	isLeader           bool
}

func resolveRoles(task *trainingv1alpha1.TrainTask, r Round) []resolvedRole {
	if len(task.Spec.Roles) == 0 {
		effWorkers := EffectiveWorkers(task, r)
		return []resolvedRole{{
			name:            DefaultRoleName,
			replicas:        effWorkers,
			image:           task.Spec.Image,
			command:         task.Spec.Command,
			script:          task.Spec.Script,
			workingDir:      task.Spec.WorkingDir,
			resources:       task.Spec.Resources,
			gpuType:         task.Spec.GPUType,
			instanceTypeRef: task.Spec.InstanceTypeRef,
			rdma:            task.Spec.RDMA,
			ports:           task.Spec.Ports,
			env:             task.Spec.Env,
			envFrom:         task.Spec.EnvFrom,
			nodeSelector:    task.Spec.NodeSelector,
			tolerations:     task.Spec.Tolerations,
			flavor:          r.Flavor,
			isLeader:        true,
		}}
	}

	out := make([]resolvedRole, 0, len(task.Spec.Roles))
	for i := range task.Spec.Roles {
		src := &task.Spec.Roles[i]
		rr := resolvedRole{
			name:               src.Name,
			replicas:           max(src.Replicas, 1),
			completionRequired: src.CompletionRequired,
			image:              src.Image,
			command:            src.Command,
			script:             src.Script,
			workingDir:         src.WorkingDir,
			resources:          MergeWorkerResources(task.Spec.Resources, src.Resources),
			gpuType:            src.GPUType,
			instanceTypeRef:    src.InstanceTypeRef,
			rdma:               src.RDMA,
			ports:              src.Ports,
			env:                mergeEnv(task.Spec.Env, src.Env),
			envFrom:            mergeEnvFrom(task.Spec.EnvFrom, src.EnvFrom),
			nodeSelector:       mergeNodeSelectors(task.Spec.NodeSelector, src.NodeSelector),
			tolerations:        mergeTolerations(task.Spec.Tolerations, src.Tolerations),
			flavor:             r.Flavor,
			isLeader:           i == 0,
		}
		if rr.image == "" {
			rr.image = task.Spec.Image
		}
		if len(rr.command) == 0 && rr.script == "" {
			rr.command = task.Spec.Command
			rr.script = task.Spec.Script
		}
		if rr.workingDir == "" {
			rr.workingDir = task.Spec.WorkingDir
		}
		if rr.gpuType == "" {
			rr.gpuType = task.Spec.GPUType
		}
		if rr.instanceTypeRef == "" {
			rr.instanceTypeRef = task.Spec.InstanceTypeRef
		}
		if rr.rdma == nil {
			rr.rdma = task.Spec.RDMA
		}
		if r.RoleFlavors != nil {
			if f, ok := r.RoleFlavors[src.Name]; ok && f != nil {
				rr.flavor = f
			}
		}
		out = append(out, rr)
	}
	return out
}

func mergeEnvFrom(base, extra []corev1.EnvFromSource) []corev1.EnvFromSource {
	if len(extra) == 0 {
		return base
	}
	if len(base) == 0 {
		return extra
	}
	out := make([]corev1.EnvFromSource, 0, len(base)+len(extra))
	out = append(out, base...)
	out = append(out, extra...)
	return out
}

// RoleResourceSummaries returns the bounded per-role effective compute shapes for multi-role tasks.
func RoleResourceSummaries(task *trainingv1alpha1.TrainTask, r Round) []trainingv1alpha1.RoleResourceSummary {
	if len(task.Spec.Roles) == 0 {
		return nil
	}
	roles := resolveRoles(task, r)
	out := make([]trainingv1alpha1.RoleResourceSummary, 0, len(roles))
	for _, rr := range roles {
		out = append(out, trainingv1alpha1.RoleResourceSummary{
			Name:         rr.name,
			Replicas:     rr.replicas,
			InstanceType: rr.instanceTypeRef,
			GPUType:      rr.gpuType,
			Resources:    EffectiveWorkerResources(rr.resources, rr.flavor),
		})
	}
	return out
}

// TotalGPUsForRound sums exact GPUs across all roles for metering.
func TotalGPUsForRound(task *trainingv1alpha1.TrainTask, r Round) int32 {
	var total int32
	for _, rr := range resolveRoles(task, r) {
		gpus := rr.resources.EffectiveGPUsPerWorker()
		if rr.flavor != nil {
			gpus = rr.flavor.GPUs
		}
		total += rr.replicas * gpus
	}
	return total
}

// TotalWorkersForRound sums exact worker pods across all roles.
func TotalWorkersForRound(task *trainingv1alpha1.TrainTask, r Round) int32 {
	var total int32
	for _, rr := range resolveRoles(task, r) {
		total += rr.replicas
	}
	return total
}

// JobSet renders the native JobSet that executes a TrainTask round.
func JobSet(task *trainingv1alpha1.TrainTask, r Round, opts Options) *jobsetv1alpha2.JobSet {
	name := Names(task.Name, r)
	baseLabels := propagatedLabels(task, ObjectLabels(task.Name, r), opts)
	labels := maps.Clone(baseLabels)
	annotations := propagatedAnnotations(task)
	spec := buildJobSetSpec(task, r, opts, baseLabels, annotations)

	applyQueueMetadata(task, opts, labels, annotations, func(suspend bool) {
		spec.Suspend = new(suspend)
	})

	return &jobsetv1alpha2.JobSet{
		Name:        name,
		Namespace:   task.Namespace,
		Labels:      labels,
		Annotations: annotations,
		Spec:        spec,
	}
}

func buildJobSetSpec(
	task *trainingv1alpha1.TrainTask,
	r Round,
	opts Options,
	baseLabels map[string]string,
	basePodAnnotations map[string]string,
) jobsetv1alpha2.JobSetSpec {
	roles := resolveRoles(task, r)
	var totalWorkers int32
	for _, rr := range roles {
		totalWorkers += rr.replicas
	}

	queueEnabled := QueueName(task, opts) != ""

	replicatedJobs := make([]jobsetv1alpha2.ReplicatedJob, 0, len(roles))
	targetSuccessJobs := make([]string, 0, len(roles))
	debugHoldEnabled := task.Spec.Debug != nil && task.Spec.Debug.RetainOnFailureSeconds > 0 && !task.Spec.Debug.Release
	hasExplicitCompletionRoles := false
	for _, rr := range roles {
		if rr.completionRequired != nil {
			hasExplicitCompletionRoles = true
			break
		}
	}

	for _, rr := range roles {
		podLabels := maps.Clone(baseLabels)
		podLabels[RoleLabel] = rr.name
		if rr.instanceTypeRef != "" {
			podLabels[LabelInstanceType] = rr.instanceTypeRef
		}

		completions := rr.replicas
		parallelism := rr.replicas
		mode := batchv1.IndexedCompletion
		podAnnotations := rolePodAnnotations(task, rr, totalWorkers, queueEnabled, debugHoldEnabled, basePodAnnotations)
		jobSpec := batchv1.JobSpec{
			Completions:    &completions,
			Parallelism:    &parallelism,
			CompletionMode: &mode,
			BackoffLimit:   new(int32(0)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      podLabels,
					Annotations: podAnnotations,
				},
				Spec: rolePodSpec(task, r, rr, roles, totalWorkers, opts),
			},
		}

		replicatedJobs = append(replicatedJobs, jobsetv1alpha2.ReplicatedJob{
			Name:      rr.name,
			GroupName: "default",
			Replicas:  1,
			Template: batchv1.JobTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
				Spec:       jobSpec,
			},
		})
		switch {
		case hasExplicitCompletionRoles:
			if rr.completionRequired != nil && *rr.completionRequired {
				targetSuccessJobs = append(targetSuccessJobs, rr.name)
			}
		case task.Spec.CompletionPolicy == trainingv1alpha1.CompletionPolicyLeader:
			if rr.isLeader {
				targetSuccessJobs = append(targetSuccessJobs, rr.name)
			}
		default:
			targetSuccessJobs = append(targetSuccessJobs, rr.name)
		}
	}

	return jobsetv1alpha2.JobSetSpec{
		Network: &jobsetv1alpha2.Network{
			EnableDNSHostnames:       new(true),
			PublishNotReadyAddresses: new(true),
		},
		FailurePolicy: &jobsetv1alpha2.FailurePolicy{MaxRestarts: 0},
		SuccessPolicy: &jobsetv1alpha2.SuccessPolicy{
			Operator:             jobsetv1alpha2.OperatorAll,
			TargetReplicatedJobs: targetSuccessJobs,
		},
		ReplicatedJobs: replicatedJobs,
	}
}

func rolePodAnnotations(
	task *trainingv1alpha1.TrainTask,
	rr resolvedRole,
	totalWorkers int32,
	queueEnabled, debugHoldEnabled bool,
	base map[string]string,
) map[string]string {
	podAnnotations := maps.Clone(base)
	ensureMap := func() {
		if podAnnotations == nil {
			podAnnotations = map[string]string{}
		}
	}
	if len(task.Spec.PodAnnotations) > 0 {
		ensureMap()
		for k, v := range task.Spec.PodAnnotations {
			if strings.HasPrefix(k, KueuePrefix) || strings.HasPrefix(k, "training.scclabs.dev/") {
				continue
			}
			podAnnotations[k] = v
		}
	}
	if debugHoldEnabled {
		ensureMap()
		podAnnotations[DebugHoldAnnotation] = "true"
	}
	rdmaOn := rdmaEnabledFor(rr.rdma, rr.flavor, totalWorkers, rr.resources.EffectiveGPUsPerWorker())
	if rdmaOn && rr.flavor != nil && rr.flavor.RDMA != nil &&
		rr.flavor.RDMA.Mode == RDMAModeMultus && len(rr.flavor.RDMA.Annotations) > 0 {
		ensureMap()
		for k, v := range rr.flavor.RDMA.Annotations {
			if _, exists := podAnnotations[k]; !exists {
				podAnnotations[k] = v
			}
		}
	}
	if queueEnabled {
		if topoKey, required := effectiveTopology(task, rr.flavor); topoKey != "" {
			ensureMap()
			annKey := KueuePreferredTopologyAnnotation
			if required {
				annKey = KueueRequiredTopologyAnnotation
			}
			if _, exists := podAnnotations[annKey]; !exists {
				podAnnotations[annKey] = topoKey
			}
		}
	}
	return podAnnotations
}

// WorkerPodSpec builds the pod template for a single-role TrainTask (or first role).
func WorkerPodSpec(task *trainingv1alpha1.TrainTask, r Round, opts Options) corev1.PodSpec {
	roles := resolveRoles(task, r)
	var total int32
	for _, rr := range roles {
		total += rr.replicas
	}
	return rolePodSpec(task, r, roles[0], roles, total, opts)
}

func applyQueueMetadata(
	task *trainingv1alpha1.TrainTask,
	opts Options,
	labels, annotations map[string]string,
	setSuspend func(bool),
) {
	if queue := QueueName(task, opts); queue != "" {
		labels[QueueNameLabel] = queue
		setSuspend(true)
		hasPC := labels[KueueWorkloadPriorityClassLabel] != "" ||
			labels[LegacyKueueWorkloadPriorityClassLabel] != "" ||
			annotations[KueueWorkloadPriorityClassLabel] != "" ||
			annotations[LegacyKueueWorkloadPriorityClassLabel] != ""
		if !opts.SkipDefaultPriorityClass && !hasPC {
			switch task.Spec.EffectiveCapacityType() {
			case trainingv1alpha1.CapacitySpot:
				if opts.SpotPriorityClass != "" {
					labels[KueueWorkloadPriorityClassLabel] = opts.SpotPriorityClass
				}
			case trainingv1alpha1.CapacityGuaranteed:
				if opts.GuaranteedPriorityClass != "" {
					labels[KueueWorkloadPriorityClassLabel] = opts.GuaranteedPriorityClass
				}
			}
		}
	} else {
		delete(labels, QueueNameLabel)
	}
}

func propagatedLabels(task *trainingv1alpha1.TrainTask, owned map[string]string, opts Options) map[string]string {
	out := make(map[string]string, len(owned)+6)
	if task != nil {
		for k, v := range task.Labels {
			if k == QueueNameLabel && strings.TrimSpace(v) == NoQueue {
				continue
			}
			if IsAllowedPassthroughLabel(k, opts.PassthroughLabelPrefixes) {
				out[k] = v
			}
		}
		if task.Spec.InstanceTypeRef != "" {
			out[LabelInstanceType] = task.Spec.InstanceTypeRef
		}
		out[LabelCapacityType] = string(task.Spec.EffectiveCapacityType())
	}
	maps.Copy(out, owned)
	return out
}

func propagatedAnnotations(task *trainingv1alpha1.TrainTask) map[string]string {
	if task == nil || len(task.Annotations) == 0 {
		return nil
	}
	var out map[string]string
	for k, v := range task.Annotations {
		if IsAllowedKueueAnnotation(k) {
			if out == nil {
				out = map[string]string{}
			}
			out[k] = v
		}
	}
	return out
}
