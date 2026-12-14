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
	"maps"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

const (
	// ModelCacheIndexField indexes TrainTask objects by "<namespace>/<modelCache>".
	ModelCacheIndexField = "spec.modelMounts.key"

	// WorkerNodeIndexField indexes active (non-terminal) TrainTask objects by worker node name.
	WorkerNodeIndexField = "status.workers.node"

	// PodTaskRoundIndexField indexes Pods by "<task>/<round>".
	PodTaskRoundIndexField = "metadata.labels.task-round"

	// TaskLabelIndexField indexes TrainJobs and TrainingRuntimes by task label.
	TaskLabelIndexField = "metadata.labels.task"

	// JobSetNameIndexField indexes batch Jobs by jobset-name label.
	JobSetNameIndexField = "metadata.labels.jobset-name"

	// GroupIndexField indexes child TrainTasks by TrainTaskGroup label.
	GroupIndexField = "metadata.labels.group"
)

// ExtractModelCacheRefs returns "<namespace>/<modelCache>" keys for every modelMount.
func ExtractModelCacheRefs(rawObj client.Object) []string {
	task, ok := rawObj.(*trainjobv1alpha1.TrainTask)
	if !ok || len(task.Spec.ModelMounts) == 0 {
		return nil
	}
	keys := make([]string, 0, len(task.Spec.ModelMounts))
	for _, m := range task.Spec.ModelMounts {
		if m.ModelCache == "" {
			continue
		}
		ns := m.Namespace
		if ns == "" {
			ns = task.Namespace
		}
		keys = append(keys, ns+"/"+m.ModelCache)
	}
	return keys
}

// ExtractActiveWorkerNodes returns placed worker node names for non-terminal TrainTasks.
func ExtractActiveWorkerNodes(rawObj client.Object) []string {
	task, ok := rawObj.(*trainjobv1alpha1.TrainTask)
	if !ok || task.Status.Phase.IsTerminal() || len(task.Status.Workers) == 0 {
		return nil
	}
	nodes := make([]string, 0, len(task.Status.Workers))
	for _, w := range task.Status.Workers {
		if w.Node != "" {
			nodes = append(nodes, w.Node)
		}
	}
	return nodes
}

// ExtractPodTaskRound indexes a Pod by "<task>/<round>".
func ExtractPodTaskRound(rawObj client.Object) []string {
	labels := rawObj.GetLabels()
	taskName := labels[taskLabel]
	roundStr := labels[roundLabel]
	if taskName == "" || roundStr == "" {
		return nil
	}
	return []string{taskName + "/" + roundStr}
}

// ExtractTaskLabel indexes an object by its trainjob.scclabs.dev/task label.
func ExtractTaskLabel(rawObj client.Object) []string {
	if taskName := rawObj.GetLabels()[taskLabel]; taskName != "" {
		return []string{taskName}
	}
	return nil
}

// ExtractJobSetName indexes a batch Job by its jobset.sigs.k8s.io/jobset-name label.
func ExtractJobSetName(rawObj client.Object) []string {
	if name := rawObj.GetLabels()["jobset.sigs.k8s.io/jobset-name"]; name != "" {
		return []string{name}
	}
	return nil
}

// ExtractGroupLabel indexes a TrainTask by its owning TrainTaskGroup label.
func ExtractGroupLabel(rawObj client.Object) []string {
	if grp := rawObj.GetLabels()[GroupLabel]; grp != "" {
		return []string{grp}
	}
	return nil
}

// RegisterTrainTaskFieldIndexes registers all O(1) field indexes used by TrainTaskReconciler.
func RegisterTrainTaskFieldIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	entries := []struct {
		obj   client.Object
		field string
		fn    client.IndexerFunc
	}{
		{&trainjobv1alpha1.TrainTask{}, InstanceTypeIndexField, ExtractInstanceTypeRef},
		{&trainjobv1alpha1.TrainTask{}, ModelCacheIndexField, ExtractModelCacheRefs},
		{&trainjobv1alpha1.TrainTask{}, WorkerNodeIndexField, ExtractActiveWorkerNodes},
		{&corev1.Pod{}, PodTaskRoundIndexField, ExtractPodTaskRound},
		{&trainerv1alpha1.TrainJob{}, TaskLabelIndexField, ExtractTaskLabel},
		{&trainerv1alpha1.TrainingRuntime{}, TaskLabelIndexField, ExtractTaskLabel},
		{&batchv1.Job{}, JobSetNameIndexField, ExtractJobSetName},
	}
	for _, e := range entries {
		if err := indexer.IndexField(ctx, e.obj, e.field, e.fn); err != nil {
			return err
		}
	}
	return nil
}

// trainTaskEventPredicate triggers TrainTask reconciliation on spec/label/deletion changes,
// suppressing self-induced status-update reconcile storms.
func trainTaskEventPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return true
			}
			if e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() {
				return true
			}
			if e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() {
				return true
			}
			return !maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels())
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

// trainJobEventPredicate triggers only when Suspend, Conditions, or DeletionTimestamp change.
func trainJobEventPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldTJ, ok1 := e.ObjectOld.(*trainerv1alpha1.TrainJob)
			newTJ, ok2 := e.ObjectNew.(*trainerv1alpha1.TrainJob)
			if !ok1 || !ok2 {
				return true
			}
			if oldTJ.DeletionTimestamp.IsZero() != newTJ.DeletionTimestamp.IsZero() {
				return true
			}
			if suspended(oldTJ) != suspended(newTJ) {
				return true
			}
			return !equalConditions(oldTJ.Status.Conditions, newTJ.Status.Conditions)
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

// podEventPredicate filters Pod updates down to lifecycle/readiness/node-placement changes.
func podEventPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, ok1 := e.ObjectOld.(*corev1.Pod)
			newPod, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 {
				return true
			}
			if oldPod.DeletionTimestamp.IsZero() != newPod.DeletionTimestamp.IsZero() {
				return true
			}
			if oldPod.Status.Phase != newPod.Status.Phase ||
				oldPod.Status.Reason != newPod.Status.Reason ||
				oldPod.Spec.NodeName != newPod.Spec.NodeName ||
				podReady(oldPod) != podReady(newPod) {
				return true
			}
			return containerWaitOrTermChanged(oldPod.Status.ContainerStatuses, newPod.Status.ContainerStatuses) ||
				containerWaitOrTermChanged(oldPod.Status.InitContainerStatuses, newPod.Status.InitContainerStatuses)
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

func containerWaitOrTermChanged(a, b []corev1.ContainerStatus) bool {
	if len(a) != len(b) {
		return true
	}
	for i := range a {
		aw, bw := a[i].State.Waiting, b[i].State.Waiting
		if (aw == nil) != (bw == nil) {
			return true
		}
		if aw != nil && aw.Reason != bw.Reason {
			return true
		}
		at, bt := a[i].State.Terminated, b[i].State.Terminated
		if (at == nil) != (bt == nil) {
			return true
		}
		if at != nil && (at.ExitCode != bt.ExitCode || at.Reason != bt.Reason) {
			return true
		}
	}
	return false
}

// deleteOrDeletingPredicate ignores Create/Update noise for immutable owned resources
// like TrainingRuntime, firing only on deletion.
func deleteOrDeletingPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return false },
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld != nil && e.ObjectNew != nil &&
				e.ObjectOld.GetDeletionTimestamp().IsZero() && !e.ObjectNew.GetDeletionTimestamp().IsZero()
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

// deleteOrCreateOrDeletingPredicate ignores status-only updates on JobSet.
func deleteOrCreateOrDeletingPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld != nil && e.ObjectNew != nil &&
				(e.ObjectOld.GetUID() != e.ObjectNew.GetUID() ||
					e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero())
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

// modelCacheEventPredicate wakes TrainTasks only when a ModelCache's mountSpec,
// sharedFilesystem PVC, phase, or deletion changes.
func modelCacheEventPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldU, ok1 := e.ObjectOld.(*unstructured.Unstructured)
			newU, ok2 := e.ObjectNew.(*unstructured.Unstructured)
			if !ok1 || !ok2 {
				return true
			}
			if oldU.GetDeletionTimestamp().IsZero() != newU.GetDeletionTimestamp().IsZero() {
				return true
			}
			return modelCacheFingerprint(oldU) != modelCacheFingerprint(newU)
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

func modelCacheFingerprint(u *unstructured.Unstructured) string {
	phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
	claim, _, _ := unstructured.NestedString(u.Object, "status", "mountSpec", "claimName")
	subPath, _, _ := unstructured.NestedString(u.Object, "status", "mountSpec", "subPath")
	pvc, _, _ := unstructured.NestedString(u.Object, "spec", "sharedFilesystem", "pvcName")
	return strings.Join([]string{phase, claim, subPath, pvc}, "\x00")
}

// specOrDeletionPredicate fires on Create, Delete, Generation change, or DeletionTimestamp change,
// eliminating status-update self-triggers for TrainTaskGroup.
func specOrDeletionPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return true
			}
			return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
				e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero()
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

// groupChildEventPredicate wakes TrainTaskGroup only when a child TrainTask's
// classified phase, suspend/running state, or deletion changes.
func groupChildEventPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldTK, ok1 := e.ObjectOld.(*trainjobv1alpha1.TrainTask)
			newTK, ok2 := e.ObjectNew.(*trainjobv1alpha1.TrainTask)
			if !ok1 || !ok2 {
				return true
			}
			return classifyPhase(oldTK) != classifyPhase(newTK) ||
				oldTK.Status.Phase != newTK.Status.Phase && (oldTK.Status.Phase == trainjobv1alpha1.PhaseStopped || newTK.Status.Phase == trainjobv1alpha1.PhaseStopped) ||
				oldTK.Spec.WantsRunning() != newTK.Spec.WantsRunning() ||
				oldTK.DeletionTimestamp.IsZero() != newTK.DeletionTimestamp.IsZero()
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

var _ = render.TaskLabel
