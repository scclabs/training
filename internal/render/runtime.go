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
	"github.com/scclabs/training/pkg/validation"
)

type resolvedRole struct {
	name            string
	replicas        int32
	image           string
	command         []string
	args            []string
	script          string
	workingDir      string
	resources       corev1.ResourceList
	rdma            *bool
	ports           []trainingv1alpha1.ContainerPortSpec
	env             []corev1.EnvVar
	envFrom         []corev1.EnvFromSource
	podLabels       map[string]string
	podAnnotations  map[string]string
	nodeSelector    map[string]string
	tolerations     []corev1.Toleration
	topology        *trainingv1alpha1.TopologySpec
	spreadPolicy    trainingv1alpha1.SpreadPolicy
	dependsOn       []trainingv1alpha1.RoleDependencySpec
	readyCheck      *trainingv1alpha1.ReadyCheckSpec
	rendezvousScope trainingv1alpha1.RendezvousScope
	restartPolicy   trainingv1alpha1.RoleRestartPolicy
	maxPodFailures  int32
	preStopCommand  string
	slots           *int32
	isLeader        bool
}

func resolveRoles(task *trainingv1alpha1.TrainTask) []resolvedRole {
	leaderName := EffectiveLeaderRole(task)
	out := make([]resolvedRole, 0, len(task.Spec.Roles))
	for i := range task.Spec.Roles {
		src := &task.Spec.Roles[i]
		allowRendezvous := src.RendezvousScope == trainingv1alpha1.RendezvousScopeNone
		rr := resolvedRole{
			name:            src.Name,
			replicas:        max(src.Replicas, 1),
			image:           src.Image,
			workingDir:      src.WorkingDir,
			resources:       validation.MergeResourceLists(task.Spec.Resources, src.Resources),
			rdma:            src.RDMA,
			ports:           src.Ports,
			env:             mergeEnv(task.Spec.Env, src.Env, allowRendezvous),
			envFrom:         mergeEnvFrom(task.Spec.EnvFrom, src.EnvFrom),
			podLabels:       validation.MergeStringMaps(task.Spec.PodLabels, src.PodLabels),
			podAnnotations:  validation.MergeStringMaps(task.Spec.PodAnnotations, src.PodAnnotations),
			nodeSelector:    validation.MergeStringMaps(task.Spec.NodeSelector, src.NodeSelector),
			tolerations:     mergeTolerations(task.Spec.Tolerations, src.Tolerations),
			topology:        src.Topology,
			spreadPolicy:    src.SpreadPolicy,
			dependsOn:       src.DependsOn,
			readyCheck:      src.ReadyCheck,
			rendezvousScope: src.EffectiveRendezvousScope(),
			restartPolicy:   src.EffectiveRestartPolicy(),
			maxPodFailures:  src.EffectiveMaxPodFailures(),
			preStopCommand:  src.PreStopCommand,
			slots:           src.Slots,
			isLeader:        src.Name == leaderName,
		}
		if src.HasExecutionSpec() {
			rr.command = src.Command
			rr.args = src.Args
			rr.script = src.Script
		} else {
			rr.command = task.Spec.Command
			rr.args = task.Spec.Args
			rr.script = task.Spec.Script
		}
		if rr.image == "" {
			rr.image = task.Spec.Image
		}
		if rr.workingDir == "" {
			rr.workingDir = task.Spec.WorkingDir
		}
		if rr.rdma == nil {
			rr.rdma = task.Spec.RDMA
		}
		if rr.preStopCommand == "" {
			rr.preStopCommand = task.Spec.PreStopCommand
		}
		out = append(out, rr)
	}
	return out
}

// topoSortRoles orders roles with stable Kahn topological sorting (lowest original index
// first among ready nodes) so upstream JobSet v0.13.0 webhook's forward-reference rule for
// ReplicatedJob.dependsOn is always satisfied while preserving declaration order when acyclic.
func topoSortRoles(roles []resolvedRole) []resolvedRole {
	n := len(roles)
	if n <= 1 {
		return roles
	}
	idxByName := make(map[string]int, n)
	for i := range roles {
		idxByName[roles[i].name] = i
	}
	inDeg := make([]int, n)
	adj := make([][]int, n)
	for i := range roles {
		for _, dep := range roles[i].dependsOn {
			if u, ok := idxByName[dep.Role]; ok && u != i {
				adj[u] = append(adj[u], i)
				inDeg[i]++
			}
		}
	}
	out := make([]resolvedRole, 0, n)
	emitted := make([]bool, n)
	for len(out) < n {
		pick := -1
		for i := range n {
			if !emitted[i] && inDeg[i] == 0 {
				pick = i
				break
			}
		}
		if pick < 0 {
			// Cycle fallback (rejected earlier by validation): append remaining in declaration order.
			for i := range n {
				if !emitted[i] {
					out = append(out, roles[i])
				}
			}
			break
		}
		emitted[pick] = true
		out = append(out, roles[pick])
		for _, v := range adj[pick] {
			inDeg[v]--
		}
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

// JobSet renders the native JobSet that executes a TrainTask round.
func JobSet(task *trainingv1alpha1.TrainTask, r Round, opts Options) *jobsetv1alpha2.JobSet {
	name := JobSetName(task, r)
	baseLabels := propagatedLabels(task, ObjectLabels(task.Name, r), opts)
	labels := maps.Clone(baseLabels)
	annotations := propagatedAnnotations(task)
	spec := buildJobSetSpec(task, r, name, opts, baseLabels, annotations)

	applyQueueMetadata(task, r, opts, labels, annotations, func(suspend bool) {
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
	roundName string,
	opts Options,
	baseLabels map[string]string,
	basePodAnnotations map[string]string,
) jobsetv1alpha2.JobSetSpec {
	declaredRoles := resolveRoles(task)
	orderedRoles := topoSortRoles(declaredRoles)
	var totalWorkers int32
	for _, rr := range declaredRoles {
		totalWorkers += rr.replicas
	}

	compiled := opts.getCompiled()
	queueEnabled := QueueName(task, opts) != ""
	debugHoldEnabled := task.Spec.Debug != nil && task.Spec.Debug.RetainOnFailureSeconds > 0

	replicatedJobs := make([]jobsetv1alpha2.ReplicatedJob, 0, len(orderedRoles))
	for _, rr := range orderedRoles {
		podLabels := rolePodLabels(baseLabels, rr, task, queueEnabled, opts)
		roleDebugHold := debugHoldEnabled && rr.restartPolicy != trainingv1alpha1.RoleRestartPolicyPod
		podAnnotations := rolePodAnnotations(task, rr, queueEnabled, roleDebugHold, basePodAnnotations, opts)

		completions := rr.replicas
		parallelism := rr.replicas
		mode := batchv1.IndexedCompletion
		backoffLimit := int32(0)
		if rr.restartPolicy == trainingv1alpha1.RoleRestartPolicyPod {
			backoffLimit = rr.maxPodFailures
		}

		jobSpec := batchv1.JobSpec{
			Completions:    &completions,
			Parallelism:    &parallelism,
			CompletionMode: &mode,
			BackoffLimit:   &backoffLimit,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      podLabels,
					Annotations: podAnnotations,
				},
				Spec: rolePodSpec(task, r, roundName, rr, declaredRoles, totalWorkers, opts, compiled),
			},
		}

		var deps []jobsetv1alpha2.DependsOn
		if len(rr.dependsOn) > 0 {
			deps = make([]jobsetv1alpha2.DependsOn, 0, len(rr.dependsOn))
			for _, d := range rr.dependsOn {
				status := jobsetv1alpha2.DependencyReady
				if d.Status == trainingv1alpha1.RoleDependencyComplete {
					status = jobsetv1alpha2.DependencyComplete
				}
				deps = append(deps, jobsetv1alpha2.DependsOn{
					Name:   d.Role,
					Status: status,
				})
			}
		}

		replicatedJobs = append(replicatedJobs, jobsetv1alpha2.ReplicatedJob{
			Name:      rr.name,
			GroupName: "default",
			Replicas:  1,
			DependsOn: deps,
			Template: batchv1.JobTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
				Spec:       jobSpec,
			},
		})
	}

	return jobsetv1alpha2.JobSetSpec{
		Network: &jobsetv1alpha2.Network{
			EnableDNSHostnames:       new(true),
			PublishNotReadyAddresses: new(true),
		},
		FailurePolicy:  &jobsetv1alpha2.FailurePolicy{MaxRestarts: 0},
		SuccessPolicy:  buildSuccessPolicy(task, declaredRoles),
		ReplicatedJobs: replicatedJobs,
	}
}

func buildSuccessPolicy(task *trainingv1alpha1.TrainTask, roles []resolvedRole) *jobsetv1alpha2.SuccessPolicy {
	op := jobsetv1alpha2.OperatorAll
	var targets []string
	if sp := task.Spec.SuccessPolicy; sp != nil {
		if sp.Operator == trainingv1alpha1.SuccessPolicyOperatorAny {
			op = jobsetv1alpha2.OperatorAny
		}
		if len(sp.TargetRoles) > 0 {
			targets = append([]string(nil), sp.TargetRoles...)
		}
	}
	if len(targets) == 0 {
		targets = make([]string, 0, len(roles))
		for _, rr := range roles {
			targets = append(targets, rr.name)
		}
	}
	return &jobsetv1alpha2.SuccessPolicy{
		Operator:             op,
		TargetReplicatedJobs: targets,
	}
}

func rolePodLabels(
	baseLabels map[string]string,
	rr resolvedRole,
	task *trainingv1alpha1.TrainTask,
	queueEnabled bool,
	opts Options,
) map[string]string {
	out := make(map[string]string, len(baseLabels)+len(rr.podLabels)+2)
	// User podLabels first (only allowlisted passthrough prefixes), then baseLabels
	// (passthrough + operator control labels) so user podLabels can never overwrite
	// platform identity.
	for k, v := range rr.podLabels {
		if strings.HasPrefix(k, KueuePrefix) || strings.HasPrefix(k, validation.TrainingPrefix) ||
			strings.HasPrefix(k, validation.AppKubernetesPrefix) || strings.HasPrefix(k, validation.JobSetPrefix) {
			continue
		}
		if !IsAllowedPassthroughLabel(k, opts.PassthroughLabelPrefixes) {
			continue
		}
		out[k] = v
	}
	maps.Copy(out, baseLabels)
	out[RoleLabel] = rr.name
	if !queueEnabled {
		if topoKey, _, unconstrained := effectiveTopology(task, rr); topoKey != "" && !unconstrained {
			out[TopologyGroupLabel] = topologyGroupHash(topoKey)
		}
	}
	return out
}

func rolePodAnnotations(
	task *trainingv1alpha1.TrainTask,
	rr resolvedRole,
	queueEnabled, debugHoldEnabled bool,
	base map[string]string,
	opts Options,
) map[string]string {
	podAnnotations := maps.Clone(base)
	ensureMap := func() {
		if podAnnotations == nil {
			podAnnotations = map[string]string{}
		}
	}
	if len(rr.podAnnotations) > 0 {
		ensureMap()
		for k, v := range rr.podAnnotations {
			if strings.HasPrefix(k, KueuePrefix) || strings.HasPrefix(k, validation.TrainingPrefix) ||
				strings.HasPrefix(k, validation.JobSetPrefix) {
				continue
			}
			if !IsAllowedPassthroughLabel(k, opts.PassthroughLabelPrefixes) {
				continue
			}
			podAnnotations[k] = v
		}
	}
	if debugHoldEnabled {
		ensureMap()
		podAnnotations[DebugHoldAnnotation] = "true"
	}
	if queueEnabled {
		topoKey, required, unconstrained := effectiveTopology(task, rr)
		hasRoleOverride := rr.topology != nil
		clearTAS := func() {
			delete(podAnnotations, KueueRequiredTopologyAnnotation)
			delete(podAnnotations, KueuePreferredTopologyAnnotation)
			delete(podAnnotations, KueueUnconstrainedTopologyAnnotation)
		}
		switch {
		case unconstrained:
			ensureMap()
			clearTAS()
			podAnnotations[KueueUnconstrainedTopologyAnnotation] = "true"
		case topoKey != "":
			ensureMap()
			annKey := KueuePreferredTopologyAnnotation
			if required {
				annKey = KueueRequiredTopologyAnnotation
			}
			// Preserve an explicit matching task-level annotation unless the role declares its own override,
			// while always clearing mutually exclusive Kueue TAS topology annotations.
			existingVal, hadSame := podAnnotations[annKey]
			clearTAS()
			if hadSame && !hasRoleOverride {
				podAnnotations[annKey] = existingVal
			} else {
				podAnnotations[annKey] = topoKey
			}
		}
	}
	return podAnnotations
}

func applyQueueMetadata(
	task *trainingv1alpha1.TrainTask,
	r Round,
	opts Options,
	labels map[string]string,
	annotations map[string]string,
	setSuspend func(bool),
) {
	if queue := QueueName(task, opts); queue != "" {
		labels[QueueNameLabel] = queue
		if r.RecoveringFromNodeFailure && strings.TrimSpace(opts.RecoveryPriorityClass) != "" {
			labels[KueueWorkloadPriorityClassLabel] = strings.TrimSpace(opts.RecoveryPriorityClass)
			delete(labels, "kueue.x-k8s.io/workload-priority-class")
			delete(annotations, "kueue.x-k8s.io/workload-priority-class")
		}
		setSuspend(true)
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
		if validation.IsAllowedKueueAnnotation(k) {
			if out == nil {
				out = map[string]string{}
			}
			out[k] = v
		}
	}
	return out
}
