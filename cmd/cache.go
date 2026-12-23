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

package main

import (
	"slices"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	"github.com/scclabs/training/internal/enhancer"
	"github.com/scclabs/training/internal/render"
)

const lastAppliedConfigAnnotation = "kubectl.kubernetes.io/last-applied-configuration"

var keptPodLabels = []string{
	render.TaskLabel,
	render.RunIDLabel,
	render.RoundLabel,
	render.RoleLabel,
	jobsetv1alpha2.JobSetUIDKey,
	jobsetv1alpha2.JobIndexKey,
	batchv1.JobCompletionIndexAnnotation,
}

var keptEnhancerPodLabels = []string{
	render.ManagedByLabel,
	jobsetv1alpha2.JobSetNameKey,
	jobsetv1alpha2.ReplicatedJobNameKey,
	jobsetv1alpha2.JobIndexKey,
	"ray.io/cluster",
	"volcano.sh/job-name",
	"training.kubeflow.org/job-name",
	"job-name",
	enhancer.AnnWorkloadGroup,
}

var keptEnhancerPodAnnotations = []string{
	enhancer.TargetContainerAnnotation,
	enhancer.PreflightEnabledAnnotation,
	enhancer.AnnWorkloadGroup,
}

func buildManagerCacheOptions(watchNamespaces, gpuLabels []string) cache.Options {
	return buildManagerCacheOptionsWithModes(watchNamespaces, gpuLabels, true, false)
}

func buildManagerCacheOptionsWithModes(
	watchNamespaces, gpuLabels []string,
	enableTrainTask, enableEnhancer bool,
) cache.Options {
	controllerSel := labels.SelectorFromSet(labels.Set{render.ManagedByLabel: render.ManagedByValue})
	sharedSel := controllerSel
	switch {
	case enableTrainTask && enableEnhancer:
		req, err := labels.NewRequirement(
			render.ManagedByLabel,
			selection.In,
			[]string{render.ManagedByValue, enhancer.ManagedByValue},
		)
		if err == nil {
			sharedSel = labels.NewSelector().Add(*req)
		}
	case !enableTrainTask && enableEnhancer:
		sharedSel = labels.SelectorFromSet(labels.Set{render.ManagedByLabel: enhancer.ManagedByValue})
	}

	if len(gpuLabels) == 0 {
		gpuLabels = []string{render.GPULabel}
	}

	podTransform := transformPod
	jobSetTransform := makeTransformJobSet(gpuLabels, false)
	if enableEnhancer {
		podTransform = transformPodWithEnhancer
		jobSetTransform = makeTransformJobSet(gpuLabels, true)
	}

	byObj := map[client.Object]cache.ByObject{
		&corev1.Pod{}: {
			Label:                 sharedSel,
			Transform:             podTransform,
			UnsafeDisableDeepCopy: new(true),
		},
		&corev1.Service{}: {
			Label:     sharedSel,
			Transform: transformService,
		},
		&corev1.Node{}: {
			Transform:             transformNode,
			UnsafeDisableDeepCopy: new(true),
		},
		&jobsetv1alpha2.JobSet{}: {
			Label:                 sharedSel,
			Transform:             jobSetTransform,
			UnsafeDisableDeepCopy: new(true),
		},
	}
	if enableTrainTask {
		byObj[&batchv1.Job{}] = cache.ByObject{
			Label:                 controllerSel,
			Transform:             transformJob,
			UnsafeDisableDeepCopy: new(true),
		}
	}
	if enableEnhancer {
		byObj[&corev1.Namespace{}] = cache.ByObject{
			Transform:             transformNamespace,
			UnsafeDisableDeepCopy: new(true),
		}
	}

	opts := cache.Options{
		// Controller only patches TrainTask /status (never calls Update on spec/metadata),
		// so stripping ManagedFields and kubectl last-applied-configuration safely cuts cache RAM.
		DefaultTransform: stripReadOnlyMetadata,
		ByObject:         byObj,
	}
	if len(watchNamespaces) > 0 {
		nsMap := make(map[string]cache.Config, len(watchNamespaces))
		for _, ns := range watchNamespaces {
			nsMap[ns] = cache.Config{}
		}
		opts.DefaultNamespaces = nsMap
	}
	return opts
}

func stripReadOnlyMetadata(obj any) (any, error) {
	if acc, err := meta.Accessor(obj); err == nil {
		acc.SetManagedFields(nil)
		if anns := acc.GetAnnotations(); len(anns) > 0 {
			delete(anns, lastAppliedConfigAnnotation)
			if len(anns) == 0 {
				acc.SetAnnotations(nil)
			}
		}
	}
	return obj, nil
}

func transformNamespace(obj any) (any, error) {
	ns, ok := obj.(*corev1.Namespace)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	ns.ManagedFields = nil
	ns.Annotations = nil
	if len(ns.Labels) > 0 {
		var kept map[string]string
		for k, v := range ns.Labels {
			if strings.HasPrefix(k, enhancer.Prefix) {
				if kept == nil {
					kept = make(map[string]string, 4)
				}
				kept[k] = v
			}
		}
		ns.Labels = kept
	}
	ns.Spec = corev1.NamespaceSpec{}
	ns.Status = corev1.NamespaceStatus{}
	return ns, nil
}

func transformNode(obj any) (any, error) {
	n, ok := obj.(*corev1.Node)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	n.ManagedFields = nil
	n.Annotations = nil
	n.Labels = nil
	for i := range n.Status.Conditions {
		n.Status.Conditions[i].Message = ""
		n.Status.Conditions[i].Reason = ""
	}
	n.Spec = corev1.NodeSpec{Taints: n.Spec.Taints}
	n.Status = corev1.NodeStatus{Conditions: n.Status.Conditions}
	return n, nil
}

func transformPod(obj any) (any, error) {
	return transformPodCore(obj, false)
}

func transformPodWithEnhancer(obj any) (any, error) {
	return transformPodCore(obj, true)
}

func transformPodCore(obj any, keepEnhancer bool) (any, error) {
	p, ok := obj.(*corev1.Pod)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	p.ManagedFields = nil

	if len(p.Labels) > 0 {
		var keepLabels map[string]string
		keepKey := func(k string) {
			if v, exists := p.Labels[k]; exists {
				if keepLabels == nil {
					keepLabels = make(map[string]string, len(keptPodLabels)+len(keptEnhancerPodLabels))
				}
				keepLabels[k] = v
			}
		}
		for _, k := range keptPodLabels {
			keepKey(k)
		}
		if keepEnhancer {
			for _, k := range keptEnhancerPodLabels {
				keepKey(k)
			}
		}
		p.Labels = keepLabels
	}

	var keepAnns map[string]string
	keepAnn := func(k string) {
		if v, exists := p.Annotations[k]; exists {
			if keepAnns == nil {
				keepAnns = make(map[string]string, 4)
			}
			keepAnns[k] = v
		}
	}
	keepAnn(batchv1.JobCompletionIndexAnnotation)
	keepAnn(render.DebugHoldAnnotation)
	if keepEnhancer {
		for _, k := range keptEnhancerPodAnnotations {
			keepAnn(k)
		}
	}
	p.Annotations = keepAnns
	p.Spec = corev1.PodSpec{NodeName: p.Spec.NodeName}
	conds := p.Status.Conditions[:0]
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady || c.Type == corev1.PodScheduled {
			conds = append(conds, c)
		}
	}
	trimContainerStatuses(p.Status.ContainerStatuses)
	trimContainerStatuses(p.Status.InitContainerStatuses)
	p.Status = corev1.PodStatus{
		Phase:                 p.Status.Phase,
		Reason:                p.Status.Reason,
		StartTime:             p.Status.StartTime,
		Conditions:            conds,
		ContainerStatuses:     p.Status.ContainerStatuses,
		InitContainerStatuses: p.Status.InitContainerStatuses,
	}
	return p, nil
}

func trimContainerStatuses(statuses []corev1.ContainerStatus) {
	for i := range statuses {
		s := &statuses[i]
		statuses[i] = corev1.ContainerStatus{
			Name:                 s.Name,
			Ready:                s.Ready,
			Started:              s.Started,
			RestartCount:         s.RestartCount,
			State:                s.State,
			LastTerminationState: s.LastTerminationState,
		}
	}
}

func transformService(obj any) (any, error) {
	s, ok := obj.(*corev1.Service)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	s.ManagedFields = nil
	s.Annotations = nil
	s.Spec = corev1.ServiceSpec{
		Type:     s.Spec.Type,
		Selector: s.Spec.Selector,
		Ports:    s.Spec.Ports,
	}
	s.Status = corev1.ServiceStatus{}
	return s, nil
}

func transformJob(obj any) (any, error) {
	j, ok := obj.(*batchv1.Job)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	j.ManagedFields = nil
	j.Annotations = nil
	if len(j.Labels) > 0 {
		var keep map[string]string
		for _, k := range []string{jobsetv1alpha2.JobSetNameKey, jobsetv1alpha2.ReplicatedJobNameKey} {
			if v, ok := j.Labels[k]; ok {
				if keep == nil {
					keep = make(map[string]string, 2)
				}
				keep[k] = v
			}
		}
		j.Labels = keep
	}
	j.Spec = batchv1.JobSpec{}
	j.Status = batchv1.JobStatus{
		Active:     j.Status.Active,
		Succeeded:  j.Status.Succeeded,
		Failed:     j.Status.Failed,
		Conditions: j.Status.Conditions,
	}
	return j, nil
}

func makeTransformJobSet(gpuLabels []string, keepEnhancer bool) func(any) (any, error) {
	keepGPULabels := slices.Clone(gpuLabels)
	return func(obj any) (any, error) {
		js, ok := obj.(*jobsetv1alpha2.JobSet)
		if !ok {
			return stripReadOnlyMetadata(obj)
		}
		js.ManagedFields = nil

		if keepEnhancer && len(js.Annotations) > 0 {
			var keptAnns map[string]string
			for _, k := range []string{
				enhancer.EnhancerAppliedAnnotation,
				enhancer.AutoSSHSecretAnnotation,
				enhancer.AnnExposePorts,
			} {
				if v, ok := js.Annotations[k]; ok {
					if keptAnns == nil {
						keptAnns = make(map[string]string, 3)
					}
					keptAnns[k] = v
				}
			}
			js.Annotations = keptAnns
		} else {
			js.Annotations = nil
		}

		if len(js.Labels) > 0 {
			var keptLabels map[string]string
			for _, k := range []string{render.TaskLabel, render.ManagedByLabel} {
				if v, ok := js.Labels[k]; ok {
					if keptLabels == nil {
						keptLabels = make(map[string]string, 2)
					}
					keptLabels[k] = v
				}
			}
			js.Labels = keptLabels
		}

		var trimmedJobs []jobsetv1alpha2.ReplicatedJob
		if len(js.Spec.ReplicatedJobs) > 0 {
			trimmedJobs = make([]jobsetv1alpha2.ReplicatedJob, 0, len(js.Spec.ReplicatedJobs))
			for i := range js.Spec.ReplicatedJobs {
				src := &js.Spec.ReplicatedJobs[i]
				var mainContainers []corev1.Container
				srcContainers := src.Template.Spec.Template.Spec.Containers
				var mainSrc *corev1.Container
				for j := range srcContainers {
					if srcContainers[j].Name == render.NodeContainerName {
						mainSrc = &srcContainers[j]
						break
					}
				}
				if mainSrc == nil && len(srcContainers) > 0 {
					mainSrc = &srcContainers[0]
				}
				if mainSrc != nil {
					var res corev1.ResourceRequirements
					if len(mainSrc.Resources.Limits) > 0 {
						res.Limits = mainSrc.Resources.Limits
					} else if len(mainSrc.Resources.Requests) > 0 {
						res.Requests = mainSrc.Resources.Requests
					}
					mainContainers = []corev1.Container{{
						Name:      mainSrc.Name,
						Resources: res,
					}}
				}

				var keptNS map[string]string
				if srcNS := src.Template.Spec.Template.Spec.NodeSelector; len(srcNS) > 0 {
					for _, key := range keepGPULabels {
						if v, ok := srcNS[key]; ok {
							if keptNS == nil {
								keptNS = make(map[string]string, 1)
							}
							keptNS[key] = v
						}
					}
				}

				var keptPodAnns map[string]string
				if keepEnhancer {
					if pf := src.Template.Spec.Template.Annotations[enhancer.PreflightEnabledAnnotation]; pf != "" {
						keptPodAnns = map[string]string{enhancer.PreflightEnabledAnnotation: pf}
					}
				}

				trimmedJobs = append(trimmedJobs, jobsetv1alpha2.ReplicatedJob{
					Name:     src.Name,
					Replicas: src.Replicas,
					Template: batchv1.JobTemplateSpec{
						Spec: batchv1.JobSpec{
							CompletionMode: src.Template.Spec.CompletionMode,
							Completions:    src.Template.Spec.Completions,
							Parallelism:    src.Template.Spec.Parallelism,
							Template: corev1.PodTemplateSpec{
								ObjectMeta: corev1.PodTemplateSpec{}.ObjectMeta,
								Spec: corev1.PodSpec{
									NodeSelector: keptNS,
									Containers:   mainContainers,
								},
							},
						},
					},
				})
				if keptPodAnns != nil {
					trimmedJobs[len(trimmedJobs)-1].Template.Spec.Template.Annotations = keptPodAnns
				}
			}
		}
		var keptNetwork *jobsetv1alpha2.Network
		if keepEnhancer && js.Spec.Network != nil {
			keptNetwork = &jobsetv1alpha2.Network{
				Subdomain: js.Spec.Network.Subdomain,
			}
		}
		js.Spec = jobsetv1alpha2.JobSetSpec{
			Suspend:        js.Spec.Suspend,
			Network:        keptNetwork,
			ReplicatedJobs: trimmedJobs,
		}
		js.Status = jobsetv1alpha2.JobSetStatus{
			Conditions:           js.Status.Conditions,
			ReplicatedJobsStatus: js.Status.ReplicatedJobsStatus,
		}
		return js, nil
	}
}
