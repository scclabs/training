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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

func (r *TrainTaskReconciler) taskListOpts(namespace, field, fieldVal string, fallback client.MatchingLabels) []client.ListOption {
	opts := make([]client.ListOption, 0, 2)
	if namespace != "" {
		opts = append(opts, client.InNamespace(namespace))
	}
	if r.UseFieldIndex {
		opts = append(opts, client.MatchingFields{field: fieldVal})
	} else if len(fallback) > 0 {
		opts = append(opts, fallback)
	}
	return opts
}

func (r *TrainTaskReconciler) listTaskTrainJobs(ctx context.Context, task *trainjobv1alpha1.TrainTask) ([]trainerv1alpha1.TrainJob, error) {
	var list trainerv1alpha1.TrainJobList
	opts := r.taskListOpts(task.Namespace, TaskLabelIndexField, task.Name, client.MatchingLabels{taskLabel: task.Name})
	if err := r.List(ctx, &list, opts...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *TrainTaskReconciler) listTaskTrainingRuntimes(ctx context.Context, task *trainjobv1alpha1.TrainTask) ([]trainerv1alpha1.TrainingRuntime, error) {
	var list trainerv1alpha1.TrainingRuntimeList
	opts := r.taskListOpts(task.Namespace, TaskLabelIndexField, task.Name, client.MatchingLabels{taskLabel: task.Name})
	if err := r.List(ctx, &list, opts...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *TrainTaskReconciler) listTaskServices(ctx context.Context, task *trainjobv1alpha1.TrainTask) ([]corev1.Service, error) {
	var list corev1.ServiceList
	opts := r.taskListOpts(task.Namespace, TaskLabelIndexField, task.Name, client.MatchingLabels{
		taskLabel:             task.Name,
		render.ManagedByLabel: render.ManagedByValue,
	})
	if err := r.List(ctx, &list, opts...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *TrainTaskReconciler) listJobSetJobs(ctx context.Context, namespace, jobSetName string) ([]batchv1.Job, error) {
	var list batchv1.JobList
	opts := r.taskListOpts(namespace, JobSetNameIndexField, jobSetName,
		client.MatchingLabels{"jobset.sigs.k8s.io/jobset-name": jobSetName})
	if err := r.List(ctx, &list, opts...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *TrainTaskReconciler) roundPods(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob,
	round render.Round,
) ([]corev1.Pod, error) {
	var currentJobSet types.UID
	var js jobsetv1alpha2.JobSet
	switch err := r.Get(ctx, types.NamespacedName{
		Namespace: task.Namespace, Name: render.Names(task.Name, round),
	}, &js); {
	case err == nil:
		if owner := metav1.GetControllerOf(&js); owner != nil && owner.UID == tj.UID {
			currentJobSet = js.UID
		}
	case !apierrors.IsNotFound(err):
		return nil, err
	}

	roundStr := strconv.Itoa(int(round.Round))
	var pods corev1.PodList
	opts := r.taskListOpts(task.Namespace, PodTaskRoundIndexField, task.Name+"/"+roundStr, client.MatchingLabels{
		taskLabel:  task.Name,
		roundLabel: roundStr,
	})
	if err := r.List(ctx, &pods, opts...); err != nil {
		return nil, err
	}
	wantRun := strconv.Itoa(int(round.RunID))
	out := make([]corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		p := &pods.Items[i]
		if v, ok := p.Labels[render.RunIDLabel]; ok && v != wantRun {
			continue
		}
		if currentJobSet != "" {
			if v, ok := p.Labels[jobsetv1alpha2.JobSetUIDKey]; ok && v != string(currentJobSet) {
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
	var list trainjobv1alpha1.TrainTaskList
	if err := r.List(ctx, &list, r.taskListOpts("", WorkerNodeIndexField, nodeName, nil)...); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		tk := &list.Items[i]
		if tk.Status.Phase.IsTerminal() || !OwnsShard(tk.Namespace, tk.Name, r.ShardCount, r.ShardID) {
			continue
		}
		if !r.UseFieldIndex && !taskHasWorkerOnNode(tk, nodeName) {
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
	var list trainjobv1alpha1.TrainTaskList
	if err := r.List(ctx, &list, r.taskListOpts("", InstanceTypeIndexField, flavorName, nil)...); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		tk := &list.Items[i]
		if tk.Status.Phase.IsTerminal() || !OwnsShard(tk.Namespace, tk.Name, r.ShardCount, r.ShardID) {
			continue
		}
		if !r.UseFieldIndex && !slices.Contains(ExtractInstanceTypeRef(tk), flavorName) {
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
	var list trainjobv1alpha1.TrainTaskList
	if err := r.List(ctx, &list, r.taskListOpts("", ModelCacheIndexField, key, nil)...); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		tk := &list.Items[i]
		if tk.Status.Phase.IsTerminal() || !OwnsShard(tk.Namespace, tk.Name, r.ShardCount, r.ShardID) {
			continue
		}
		if !r.UseFieldIndex && !slices.Contains(ExtractModelCacheRefs(tk), key) {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(tk)})
	}
	return out
}
