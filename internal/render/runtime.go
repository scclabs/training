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

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

type resolvedRole struct {
	name            string
	replicas        int32
	image           string
	command         []string
	resources       trainingv1alpha1.WorkerResources
	gpuType         string
	instanceTypeRef string
	rdma            *bool
	ports           []trainingv1alpha1.ContainerPortSpec
	env             []corev1.EnvVar
	nodeSelector    map[string]string
	tolerations     []corev1.Toleration
	flavor          *FlavorShape
	isLeader        bool
}

func resolveRoles(task *trainingv1alpha1.TrainTask, r Round) []resolvedRole {
	if len(task.Spec.Roles) == 0 {
		effWorkers := EffectiveWorkers(task, r)
		return []resolvedRole{{
			name:            DefaultRoleName,
			replicas:        effWorkers,
			image:           task.Spec.Image,
			command:         task.Spec.Command,
			resources:       task.Spec.Resources,
			gpuType:         task.Spec.GPUType,
			instanceTypeRef: task.Spec.InstanceTypeRef,
			rdma:            task.Spec.RDMA,
			ports:           task.Spec.Ports,
			env:             task.Spec.Env,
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
			name:            src.Name,
			replicas:        max(src.Replicas, 1),
			image:           src.Image,
			command:         src.Command,
			resources:       task.Spec.Resources,
			gpuType:         src.GPUType,
			instanceTypeRef: src.InstanceTypeRef,
			rdma:            src.RDMA,
			ports:           src.Ports,
			env:             mergeEnv(task.Spec.Env, src.Env),
			nodeSelector:    mergeNodeSelectors(task.Spec.NodeSelector, src.NodeSelector),
			tolerations:     mergeTolerations(task.Spec.Tolerations, src.Tolerations),
			flavor:          r.Flavor,
			isLeader:        i == 0,
		}
		if rr.image == "" {
			rr.image = task.Spec.Image
		}
		if len(rr.command) == 0 {
			rr.command = task.Spec.Command
		}
		if src.Resources != nil {
			rr.resources = *src.Resources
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

func useTorchMLPolicy(task *trainingv1alpha1.TrainTask) bool {
	return len(task.Spec.Roles) == 0 && task.Spec.EffectiveFramework() == trainingv1alpha1.FrameworkPyTorch
}

// TotalGPUsForRound sums exact GPUs across all roles for metering.
func TotalGPUsForRound(task *trainingv1alpha1.TrainTask, r Round) int32 {
	var total int32
	for _, rr := range resolveRoles(task, r) {
		gpus := rr.resources.GPUsPerWorker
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

// TrainingRuntime renders the per-round runtime that fully describes all workers/roles.
func TrainingRuntime(task *trainingv1alpha1.TrainTask, r Round, opts Options) *trainerv1alpha1.TrainingRuntime {
	name := Names(task.Name, r)
	runtimeLabels := propagatedLabels(task, ObjectLabels(task.Name, r), opts)
	torchSingle := useTorchMLPolicy(task)
	jsSpec := buildJobSetSpec(task, r, opts, torchSingle)

	var mlPolicy *trainerv1alpha1.MLPolicy
	if torchSingle {
		eff := EffectiveWorkers(task, r)
		mlPolicy = &trainerv1alpha1.MLPolicy{
			NumNodes: &eff,
			Torch:    &trainerv1alpha1.TorchMLPolicySource{},
		}
	}

	return &trainerv1alpha1.TrainingRuntime{
		Name:      name,
		Namespace: task.Namespace,
		Labels:    runtimeLabels,
		Spec: trainerv1alpha1.TrainingRuntimeSpec{
			MLPolicy: mlPolicy,
			Template: trainerv1alpha1.JobSetTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: runtimeLabels},
				Spec:       jsSpec,
			},
		},
	}
}

// JobSet renders a standalone native JobSet for clusters running with the
// optional jobset execution backend (no Kubeflow Trainer v2 dependency).
func JobSet(task *trainingv1alpha1.TrainTask, r Round, opts Options) *jobsetv1alpha2.JobSet {
	name := Names(task.Name, r)
	labels := propagatedLabels(task, ObjectLabels(task.Name, r), opts)
	annotations := propagatedAnnotations(task)
	spec := buildJobSetSpec(task, r, opts, false)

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
	torchSingle bool,
) jobsetv1alpha2.JobSetSpec {
	roles := resolveRoles(task, r)
	var totalWorkers int32
	for _, rr := range roles {
		totalWorkers += rr.replicas
	}

	basePodAnnotations := propagatedAnnotations(task)
	queueEnabled := QueueName(task, opts) != ""

	replicatedJobs := make([]jobsetv1alpha2.ReplicatedJob, 0, len(roles))
	targetSuccessJobs := make([]string, 0, len(roles))
	debugHoldEnabled := task.Spec.Debug != nil && task.Spec.Debug.RetainOnFailureSeconds > 0

	for _, rr := range roles {
		podLabels := propagatedLabels(task, ObjectLabels(task.Name, r), opts)
		podLabels[RoleLabel] = rr.name
		if torchSingle {
			podLabels[TrainerNodeLabel] = TrainerNodeValue
		}
		if rr.instanceTypeRef != "" {
			podLabels[LabelInstanceType] = rr.instanceTypeRef
		}

		podAnnotations := rolePodAnnotations(task, rr, totalWorkers, queueEnabled, debugHoldEnabled, basePodAnnotations)
		jobSpec := batchv1.JobSpec{
			BackoffLimit: new(int32(0)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      podLabels,
					Annotations: podAnnotations,
				},
				Spec: rolePodSpec(task, r, rr, roles, totalWorkers, opts),
			},
		}
		if !torchSingle {
			completions := rr.replicas
			parallelism := rr.replicas
			mode := batchv1.IndexedCompletion
			jobSpec.Completions = &completions
			jobSpec.Parallelism = &parallelism
			jobSpec.CompletionMode = &mode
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
		if task.Spec.CompletionPolicy == trainingv1alpha1.CompletionPolicyLeader {
			if rr.isLeader {
				targetSuccessJobs = append(targetSuccessJobs, rr.name)
			}
		} else {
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
	rdmaOn := rdmaEnabledFor(rr.rdma, rr.flavor, totalWorkers, rr.resources.GPUsPerWorker)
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

// TrainJob renders the TrainJob that hands the round to the Trainer controller.
func TrainJob(task *trainingv1alpha1.TrainTask, r Round, opts Options) *trainerv1alpha1.TrainJob {
	name := Names(task.Name, r)
	labels := propagatedLabels(task, ObjectLabels(task.Name, r), opts)
	annotations := propagatedAnnotations(task)

	var trainerSpec *trainerv1alpha1.Trainer
	if useTorchMLPolicy(task) {
		numNodes := EffectiveWorkers(task, r)
		trainerSpec = &trainerv1alpha1.Trainer{
			Image:    new(task.Spec.Image),
			NumNodes: &numNodes,
		}
	}

	tj := &trainerv1alpha1.TrainJob{
		Name:        name,
		Namespace:   task.Namespace,
		Labels:      labels,
		Annotations: annotations,
		Spec: trainerv1alpha1.TrainJobSpec{
			RuntimeRef: trainerv1alpha1.RuntimeRef{
				Name:     name,
				APIGroup: new(trainerv1alpha1.GroupVersion.Group),
				Kind:     new(trainerv1alpha1.TrainingRuntimeKind),
			},
			Trainer: trainerSpec,
		},
	}

	applyQueueMetadata(task, opts, labels, annotations, func(suspend bool) {
		tj.Spec.Suspend = new(suspend)
	})
	return tj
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
