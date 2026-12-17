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

package controller

import (
	"context"
	"slices"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

func indexedListOpts(namespace, field, fieldVal string) []client.ListOption {
	opts := make([]client.ListOption, 0, 2)
	if namespace != "" {
		opts = append(opts, client.InNamespace(namespace))
	}
	opts = append(opts, client.MatchingFields{field: fieldVal})
	return opts
}

func (r *TrainTaskReconciler) listTaskTrainJobs(ctx context.Context, task *trainingv1alpha1.TrainTask) ([]trainerv1alpha1.TrainJob, error) {
	var list trainerv1alpha1.TrainJobList
	if err := r.List(ctx, &list, indexedListOpts(task.Namespace, TaskLabelIndexField, task.Name)...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *TrainTaskReconciler) listTaskTrainingRuntimes(ctx context.Context, task *trainingv1alpha1.TrainTask) ([]trainerv1alpha1.TrainingRuntime, error) {
	var list trainerv1alpha1.TrainingRuntimeList
	if err := r.List(ctx, &list, indexedListOpts(task.Namespace, TaskLabelIndexField, task.Name)...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *TrainTaskReconciler) listTaskJobSets(ctx context.Context, task *trainingv1alpha1.TrainTask) ([]jobsetv1alpha2.JobSet, error) {
	var list jobsetv1alpha2.JobSetList
	if err := r.List(ctx, &list, indexedListOpts(task.Namespace, TaskLabelIndexField, task.Name)...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *TrainTaskReconciler) listTaskServices(ctx context.Context, task *trainingv1alpha1.TrainTask) ([]corev1.Service, error) {
	var list corev1.ServiceList
	if err := r.List(ctx, &list, indexedListOpts(task.Namespace, TaskLabelIndexField, task.Name)...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *TrainTaskReconciler) listJobSetJobs(ctx context.Context, namespace, jobSetName string) ([]batchv1.Job, error) {
	var list batchv1.JobList
	if err := r.List(ctx, &list, indexedListOpts(namespace, JobSetNameIndexField, jobSetName)...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *TrainTaskReconciler) roundPods(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	currentJobSet types.UID,
	round render.Round,
) ([]corev1.Pod, error) {
	roundStr := strconv.Itoa(int(round.Round))
	var pods corev1.PodList
	if err := r.List(ctx, &pods, indexedListOpts(task.Namespace, PodTaskRoundIndexField, task.Name+"/"+roundStr)...); err != nil {
		return nil, err
	}
	wantRun := strconv.Itoa(int(round.RunID))
	out := make([]corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		p := &pods.Items[i]
		if v, ok := p.Labels[render.RunIDLabel]; ok && v != wantRun {
			continue
		}
		if v, ok := p.Labels[jobsetv1alpha2.JobSetUIDKey]; ok && v != "" {
			if currentJobSet == "" || v != string(currentJobSet) {
				continue
			}
		}
		if p.Labels[render.TrainerNodeLabel] == render.TrainerNodeValue || p.Labels[render.RoleLabel] != "" {
			out = append(out, *p)
		}
	}
	slices.SortFunc(out, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func (r *TrainTaskReconciler) listTasksOnNode(ctx context.Context, nodeName string) []reconcile.Request {
	if nodeName == "" {
		return nil
	}
	var list trainingv1alpha1.TrainTaskList
	if err := r.List(ctx, &list, indexedListOpts("", WorkerNodeIndexField, nodeName)...); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		tk := &list.Items[i]
		if tk.Status.Phase.IsTerminal() || !OwnsShard(tk.Namespace, tk.Name, r.ShardCount, r.ShardID) {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(tk)})
	}
	return out
}

func (r *TrainTaskReconciler) listActiveTasksByFlavor(ctx context.Context, flavorName string) []reconcile.Request {
	if flavorName == "" {
		return nil
	}
	var list trainingv1alpha1.TrainTaskList
	if err := r.List(ctx, &list, indexedListOpts("", InstanceTypeIndexField, flavorName)...); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		tk := &list.Items[i]
		if tk.Status.Phase.IsTerminal() || !OwnsShard(tk.Namespace, tk.Name, r.ShardCount, r.ShardID) {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(tk)})
	}
	return out
}

func (r *TrainTaskReconciler) listActiveTasksInNamespace(ctx context.Context, namespace string) []reconcile.Request {
	if namespace == "" {
		return nil
	}
	var list trainingv1alpha1.TrainTaskList
	if err := r.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		tk := &list.Items[i]
		if tk.Status.Phase.IsTerminal() || !OwnsShard(tk.Namespace, tk.Name, r.ShardCount, r.ShardID) {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(tk)})
	}
	return out
}

func (r *TrainTaskReconciler) listActiveTasksByModelCache(ctx context.Context, namespace, name string) []reconcile.Request {
	if name == "" {
		return nil
	}
	key := namespace + "/" + name
	var list trainingv1alpha1.TrainTaskList
	if err := r.List(ctx, &list, indexedListOpts("", ModelCacheIndexField, key)...); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		tk := &list.Items[i]
		if tk.Status.Phase.IsTerminal() || !OwnsShard(tk.Namespace, tk.Name, r.ShardCount, r.ShardID) {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(tk)})
	}
	return out
}
