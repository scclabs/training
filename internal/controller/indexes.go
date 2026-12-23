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
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	"github.com/scclabs/training/pkg/validation"
)

const (
	// PodNodeNameIndexField indexes non-terminal managed Pods by spec.nodeName for O(1) node-failure fan-out.
	PodNodeNameIndexField = "spec.nodeName"

	// PodTaskRoundIndexField indexes Pods by "<namespace>/<task>/<round>".
	PodTaskRoundIndexField = "metadata.labels.task-round"

	// TaskLabelIndexField indexes JobSets and Services by "<namespace>/<task>".
	TaskLabelIndexField = "metadata.labels.task"

	// JobSetNameIndexField indexes batch Jobs by "<namespace>/<jobset-name>".
	JobSetNameIndexField = "metadata.labels.jobset-name"
)

// PodTaskRoundIndexKey builds the namespace-isolated field index key for Pods of a round.
func PodTaskRoundIndexKey(namespace, taskName string, round int32) string {
	return namespace + "/" + taskName + "/" + strconv.Itoa(int(round))
}

// TaskLabelIndexKey builds the namespace-isolated field index key for objects belonging to a task.
func TaskLabelIndexKey(namespace, taskName string) string {
	return namespace + "/" + taskName
}

// JobSetNameIndexKey builds the namespace-isolated field index key for child Jobs of a JobSet.
func JobSetNameIndexKey(namespace, jobSetName string) string {
	return namespace + "/" + jobSetName
}

// ExtractPodNodeName returns the scheduled node name of an active (non-terminal) managed Pod.
func ExtractPodNodeName(rawObj client.Object) []string {
	pod, ok := rawObj.(*corev1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return nil
	}
	return []string{pod.Spec.NodeName}
}

// ExtractPodTaskRound indexes a Pod by "<namespace>/<task>/<round>".
func ExtractPodTaskRound(rawObj client.Object) []string {
	labels := rawObj.GetLabels()
	taskName := labels[taskLabel]
	roundStr := labels[roundLabel]
	if taskName == "" || roundStr == "" {
		return nil
	}
	return []string{rawObj.GetNamespace() + "/" + taskName + "/" + roundStr}
}

// ExtractTaskLabel indexes an object by "<namespace>/<task>".
func ExtractTaskLabel(rawObj client.Object) []string {
	if taskName := rawObj.GetLabels()[taskLabel]; taskName != "" {
		return []string{rawObj.GetNamespace() + "/" + taskName}
	}
	return nil
}

// ExtractJobSetName indexes a batch Job by "<namespace>/<jobset-name>".
func ExtractJobSetName(rawObj client.Object) []string {
	if name := rawObj.GetLabels()[jobsetv1alpha2.JobSetNameKey]; name != "" {
		return []string{rawObj.GetNamespace() + "/" + name}
	}
	return nil
}

// RegisterTrainTaskFieldIndexes registers O(1) field indexes used by TrainTaskReconciler.
func RegisterTrainTaskFieldIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	entries := []struct {
		obj   client.Object
		field string
		fn    client.IndexerFunc
	}{
		{&corev1.Pod{}, PodNodeNameIndexField, ExtractPodNodeName},
		{&corev1.Pod{}, PodTaskRoundIndexField, ExtractPodTaskRound},
		{&corev1.Service{}, TaskLabelIndexField, ExtractTaskLabel},
		{&jobsetv1alpha2.JobSet{}, TaskLabelIndexField, ExtractTaskLabel},
		{&batchv1.Job{}, JobSetNameIndexField, ExtractJobSetName},
	}
	for _, e := range entries {
		if err := indexer.IndexField(ctx, e.obj, e.field, e.fn); err != nil {
			return err
		}
	}
	return nil
}

// trainTaskEventPredicate triggers TrainTask reconciliation on spec, label,
// allowlisted Kueue annotation, or deletion changes, suppressing status churn.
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
			if !maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) {
				return true
			}
			return kueueAnnotationsChanged(e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations())
		},
		GenericFunc: func(_ event.GenericEvent) bool { return true },
	}
}

func kueueAnnotationsChanged(oldAnn, newAnn map[string]string) bool {
	for k, v := range oldAnn {
		if strings.HasPrefix(k, validation.KueuePrefix) && newAnn[k] != v {
			return true
		}
	}
	for k, v := range newAnn {
		if strings.HasPrefix(k, validation.KueuePrefix) && oldAnn[k] != v {
			return true
		}
	}
	return false
}

// jobSetEventPredicate triggers when Suspend, Conditions, ReplicatedJobsStatus, or DeletionTimestamp change.
func jobSetEventPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldJS, ok1 := e.ObjectOld.(*jobsetv1alpha2.JobSet)
			newJS, ok2 := e.ObjectNew.(*jobsetv1alpha2.JobSet)
			if !ok1 || !ok2 {
				return true
			}
			if oldJS.DeletionTimestamp.IsZero() != newJS.DeletionTimestamp.IsZero() {
				return true
			}
			if jobSetSuspended(oldJS) != jobSetSuspended(newJS) {
				return true
			}
			if !equalConditions(oldJS.Status.Conditions, newJS.Status.Conditions) {
				return true
			}
			return !equalReplicatedJobsStatus(oldJS.Status.ReplicatedJobsStatus, newJS.Status.ReplicatedJobsStatus)
		},
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

func equalReplicatedJobsStatus(a, b []jobsetv1alpha2.ReplicatedJobStatus) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name ||
			a[i].Ready != b[i].Ready ||
			a[i].Succeeded != b[i].Succeeded ||
			a[i].Failed != b[i].Failed ||
			a[i].Active != b[i].Active {
			return false
		}
	}
	return true
}

func equalConditions(a, b []metav1.Condition) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		ca, cb := &a[i], &b[i]
		if ca.Type != cb.Type ||
			ca.Status != cb.Status ||
			ca.Reason != cb.Reason ||
			ca.Message != cb.Message ||
			ca.ObservedGeneration != cb.ObservedGeneration {
			return false
		}
	}
	return true
}

// podEventPredicate filters Pod updates down to lifecycle/readiness/started/node-placement changes.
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
		if !boolPtrEqual(a[i].Started, b[i].Started) || a[i].Ready != b[i].Ready {
			return true
		}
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

func boolPtrEqual(a, b *bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
