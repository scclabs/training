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

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/naming"
)

func (r *TrainTaskReconciler) maybeCleanupTTL(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	now time.Time,
) ctrl.Result {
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
				r.deleteRound(ctx, task, round)
				r.cleanupTaskNetworkResources(ctx, task)
				task.Status.Endpoints = nil
				r.event(task, "Normal", "TTLCleanup", fmt.Sprintf("cleaned up round %d resources after TTL", round.Round))
			}
		}
	}

	if r.DeleteFinishedTasksAfterSeconds != nil && *r.DeleteFinishedTasksAfterSeconds >= 0 {
		gcAt := task.Status.CompletionTime.Add(time.Duration(*r.DeleteFinishedTasksAfterSeconds) * time.Second)
		if remaining := gcAt.Sub(now); remaining > 0 {
			if requeue == 0 || remaining < requeue {
				requeue = remaining
			}
		} else {
			if err := r.Delete(ctx, task); err == nil {
				return ctrl.Result{}
			}
		}
	}

	if requeue > 0 {
		return ctrl.Result{RequeueAfter: requeue}
	}
	return ctrl.Result{}
}

func (r *TrainTaskReconciler) deleteRound(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
	round render.Round,
) {
	task.Status.StartedRound = 0
	r.roundBackend().DeleteRound(ctx, task, round)
}

func (r *TrainTaskReconciler) cleanupTaskNetworkResources(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
) {
	if svcs, err := r.listTaskServices(ctx, task); err == nil {
		for i := range svcs {
			if metav1.IsControlledBy(&svcs[i], task) {
				_ = r.Delete(ctx, &svcs[i])
			}
		}
	}
	if r.EnableTaskNetworkPolicy {
		np := &networkingv1.NetworkPolicy{
			Name:      naming.QualifiedName(task.Name, "netpol"),
			Namespace: task.Namespace,
		}
		_ = r.Delete(ctx, np)
	}
}
