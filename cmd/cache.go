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
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const lastAppliedConfigAnnotation = "kubectl.kubernetes.io/last-applied-configuration"

func managerCacheOptions() cache.Options {
	opts, _ := buildManagerCacheOptions(nil, "")
	return opts
}

func buildManagerCacheOptions(watchNamespaces []string, shardSelectorRaw string) (cache.Options, error) {
	managedSel := labels.SelectorFromSet(labels.Set{render.ManagedByLabel: render.ManagedByValue})
	byObj := map[client.Object]cache.ByObject{
		&corev1.Pod{}: {
			Label:     managedSel,
			Transform: transformPod,
		},
		&corev1.Service{}: {
			Label:     managedSel,
			Transform: transformService,
		},
		&networkingv1.NetworkPolicy{}: {
			Label:     managedSel,
			Transform: transformNetworkPolicy,
		},
		&corev1.Node{}: {
			Transform: transformNode,
		},
		&batchv1.Job{}: {
			Label:     managedSel,
			Transform: transformJob,
		},
		&jobsetv1alpha2.JobSet{}: {
			// Do not restrict JobSet cache by managed-by label: Kubeflow Trainer v2 may create
			// backing JobSets without copying runtime labels (and rolling upgrades have existing
			// unlabeled JobSets), which would hide them from ResolveJobSetUID and RoundNameAvailable.
			Transform: transformJobSet,
		},
		&trainerv1alpha1.TrainingRuntime{}: {
			Label:     managedSel,
			Transform: transformTrainingRuntime,
		},
		&trainerv1alpha1.TrainJob{}: {
			Label:     managedSel,
			Transform: transformTrainJob,
		},
	}

	if shardSelectorRaw != "" {
		sel, err := labels.Parse(shardSelectorRaw)
		if err != nil {
			return cache.Options{}, fmt.Errorf("parse --shard-label-selector: %w", err)
		}
		byObj[&trainingv1alpha1.TrainTask{}] = cache.ByObject{Label: sel}
	}

	opts := cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject:         byObj,
	}
	if len(watchNamespaces) > 0 {
		nsMap := make(map[string]cache.Config, len(watchNamespaces))
		for _, ns := range watchNamespaces {
			nsMap[ns] = cache.Config{}
		}
		opts.DefaultNamespaces = nsMap
	}
	return opts, nil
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

func transformNode(obj any) (any, error) {
	n, ok := obj.(*corev1.Node)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	n.ManagedFields = nil
	n.Annotations = nil
	n.Labels = nil
	n.Spec = corev1.NodeSpec{Taints: n.Spec.Taints}
	n.Status = corev1.NodeStatus{Conditions: n.Status.Conditions}
	return n, nil
}

func transformPod(obj any) (any, error) {
	p, ok := obj.(*corev1.Pod)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	p.ManagedFields = nil
	keepAnns := make(map[string]string, 2)
	if idx, exists := p.Annotations["batch.kubernetes.io/job-completion-index"]; exists {
		keepAnns["batch.kubernetes.io/job-completion-index"] = idx
	}
	if dh, exists := p.Annotations[render.DebugHoldAnnotation]; exists {
		keepAnns[render.DebugHoldAnnotation] = dh
	}
	if len(keepAnns) > 0 {
		p.Annotations = keepAnns
	} else {
		p.Annotations = nil
	}
	p.Spec = corev1.PodSpec{NodeName: p.Spec.NodeName}
	for i := range p.Status.ContainerStatuses {
		p.Status.ContainerStatuses[i].LastTerminationState = corev1.ContainerState{}
	}
	for i := range p.Status.InitContainerStatuses {
		p.Status.InitContainerStatuses[i].LastTerminationState = corev1.ContainerState{}
	}
	p.Status = corev1.PodStatus{
		Phase:                 p.Status.Phase,
		Reason:                p.Status.Reason,
		StartTime:             p.Status.StartTime,
		Conditions:            p.Status.Conditions,
		ContainerStatuses:     p.Status.ContainerStatuses,
		InitContainerStatuses: p.Status.InitContainerStatuses,
	}
	return p, nil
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

func transformNetworkPolicy(obj any) (any, error) {
	np, ok := obj.(*networkingv1.NetworkPolicy)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	np.ManagedFields = nil
	np.Annotations = nil
	return np, nil
}

func transformJob(obj any) (any, error) {
	j, ok := obj.(*batchv1.Job)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	j.ManagedFields = nil
	j.Annotations = nil
	j.Spec = batchv1.JobSpec{}
	j.Status = batchv1.JobStatus{}
	return j, nil
}

func transformJobSet(obj any) (any, error) {
	js, ok := obj.(*jobsetv1alpha2.JobSet)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	js.ManagedFields = nil
	js.Annotations = nil
	js.Spec = jobsetv1alpha2.JobSetSpec{Suspend: js.Spec.Suspend}
	js.Status = jobsetv1alpha2.JobSetStatus{Conditions: js.Status.Conditions}
	return js, nil
}

func transformTrainingRuntime(obj any) (any, error) {
	rt, ok := obj.(*trainerv1alpha1.TrainingRuntime)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	rt.ManagedFields = nil
	rt.Annotations = nil
	rt.Spec = trainerv1alpha1.TrainingRuntimeSpec{}
	return rt, nil
}

func transformTrainJob(obj any) (any, error) {
	tj, ok := obj.(*trainerv1alpha1.TrainJob)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	tj.ManagedFields = nil
	tj.Annotations = nil
	tj.Spec = trainerv1alpha1.TrainJobSpec{Suspend: tj.Spec.Suspend}
	tj.Status = trainerv1alpha1.TrainJobStatus{Conditions: tj.Status.Conditions}
	return tj, nil
}
