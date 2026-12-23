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
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

func (r *TrainTaskReconciler) maybeCleanupTTL(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	now time.Time,
	delta *roundMetricDelta,
) ctrl.Result {
	// Suspended (PhaseStopped) tasks are paused/resumable and must never be garbage-collected
	// by DeleteFinishedTasksAfterSeconds, while still sweeping any leftover round orphans.
	if task.Status.Phase == trainingv1alpha1.PhaseStopped {
		r.sweepTerminalOrphans(ctx, task, delta)
		return ctrl.Result{}
	}
	if task.Status.CompletionTime == nil {
		return ctrl.Result{}
	}

	var requeue time.Duration
	if task.Status.StartedRound != 0 {
		var ttl *int32
		if task.Spec.TTLSecondsAfterFinished != nil {
			ttl = task.Spec.TTLSecondsAfterFinished
		} else if r.DefaultTTLSecondsAfterFinished != nil {
			ttl = r.DefaultTTLSecondsAfterFinished
		}
		if ttl != nil {
			expireAt := task.Status.CompletionTime.Add(time.Duration(*ttl) * time.Second)
			if remaining := expireAt.Sub(now); remaining > 0 {
				requeue = remaining
			} else {
				round := render.Round{RunID: task.Status.RunID, Round: task.Status.StartedRound}
				task.Status.StartedRound = 0
				task.Status.Endpoints = nil
				delta.deferDelete(round)
				delta.deferNetworkCleanup()
				delta.deferEvent("Normal", "TTLCleanup", fmt.Sprintf("cleaned up round %d resources after TTL", round.Round))
			}
		}
	}

	// Self-heal any leftover Services or JobSets whose earlier delete hit a transient API error.
	// Both lookups read exclusively from O(1) TaskLabelIndexField in-memory informer caches.
	r.sweepTerminalOrphans(ctx, task, delta)

	if r.DeleteFinishedTasksAfterSeconds != nil && *r.DeleteFinishedTasksAfterSeconds >= 0 {
		gcAt := task.Status.CompletionTime.Add(time.Duration(*r.DeleteFinishedTasksAfterSeconds) * time.Second)
		if remaining := gcAt.Sub(now); remaining > 0 {
			if requeue == 0 || remaining < requeue {
				requeue = remaining
			}
		} else {
			delta.deferDeleteTask()
			return ctrl.Result{}
		}
	}

	if requeue > 0 {
		return ctrl.Result{RequeueAfter: requeue}
	}
	return ctrl.Result{}
}

func (r *TrainTaskReconciler) sweepTerminalOrphans(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	delta *roundMetricDelta,
) {
	if !delta.cleanupNetwork {
		if svcs, err := r.listTaskServices(ctx, task); err == nil && hasOwnedServices(svcs, task) {
			delta.deferNetworkCleanup()
		}
	}
	// Preserve only the active Succeeded round JobSet until TTL clears StartedRound;
	// sweep any other lingering owned JobSets (e.g. from prior runs or failed deferred deletes).
	if !delta.deleteStaleJobSets && len(delta.deletions) == 0 {
		keepName := ""
		if task.Status.StartedRound != 0 && task.Status.Phase == trainingv1alpha1.PhaseSucceeded {
			keepName = render.JobSetName(task, render.Round{RunID: task.Status.RunID, Round: task.Status.StartedRound})
		}
		if jss, err := r.listTaskJobSets(ctx, task); err == nil {
			for i := range jss {
				if keepName != "" && jss[i].Name == keepName {
					continue
				}
				if metav1.IsControlledBy(&jss[i], task) && jss[i].DeletionTimestamp.IsZero() {
					if keepName != "" {
						delta.deferDeleteStaleJobSets(keepName)
					} else {
						delta.deferDeleteAllJobSets()
					}
					break
				}
			}
		}
	}
}

func hasOwnedServices(items []corev1.Service, owner metav1.Object) bool {
	for i := range items {
		if metav1.IsControlledBy(&items[i], owner) && items[i].DeletionTimestamp.IsZero() {
			return true
		}
	}
	return false
}

func (r *TrainTaskReconciler) deleteRound(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) error {
	task.Status.StartedRound = 0
	return r.deleteRoundJobSet(ctx, task, round)
}

func (r *TrainTaskReconciler) cleanupTaskNetworkResources(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
) error {
	svcs, err := r.listTaskServices(ctx, task)
	if err != nil {
		return err
	}
	var firstErr error
	for i := range svcs {
		if !metav1.IsControlledBy(&svcs[i], task) {
			continue
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, &svcs[i])); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
