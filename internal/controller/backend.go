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
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

type roundJobSet struct {
	name             string
	uid              types.UID
	controlledByTask bool
	deleting         bool
	suspended        bool
	done             bool
	outcomeReason    string
	obj              *jobsetv1alpha2.JobSet
}

func (r *TrainTaskReconciler) getRoundJobSet(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) (roundJobSet, bool, error) {
	var js jobsetv1alpha2.JobSet
	err := r.Get(ctx, types.NamespacedName{Namespace: task.Namespace, Name: render.JobSetName(task, round)}, &js)
	if apierrors.IsNotFound(err) {
		return roundJobSet{}, false, nil
	}
	if err != nil {
		return roundJobSet{}, false, err
	}
	done, reason := jobSetOutcome(&js)
	return roundJobSet{
		name:             js.Name,
		uid:              js.UID,
		controlledByTask: metav1.IsControlledBy(&js, task),
		deleting:         !js.DeletionTimestamp.IsZero(),
		suspended:        jobSetSuspended(&js),
		done:             done,
		outcomeReason:    reason,
		obj:              &js,
	}, true, nil
}

func (r *TrainTaskReconciler) roundJobSetExistsDirect(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) (bool, error) {
	if r.APIReader == nil {
		return false, nil
	}
	var js jobsetv1alpha2.JobSet
	err := r.APIReader.Get(ctx, types.NamespacedName{
		Namespace: task.Namespace,
		Name:      render.JobSetName(task, round),
	}, &js)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return metav1.IsControlledBy(&js, task), nil
}

func (r *TrainTaskReconciler) roundNameAvailable(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) (bool, error) {
	name := render.JobSetName(task, round)
	jobs, err := r.listJobSetJobs(ctx, task.Namespace, name)
	if err != nil {
		return false, err
	}
	return len(jobs) == 0, nil
}

var errWorkloadNameCollision = errors.New("workload name collision")

func isWorkloadNameCollision(err error) bool {
	return errors.Is(err, errWorkloadNameCollision)
}

func (r *TrainTaskReconciler) createRoundJobSet(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
	opts render.Options,
) (roundJobSet, error) {
	if err := r.ensureAutoSSHSecret(ctx, task); err != nil {
		return roundJobSet{}, err
	}
	js := render.JobSet(task, round, opts)
	if err := controllerutil.SetControllerReference(task, js, r.Scheme); err != nil {
		return roundJobSet{}, err
	}
	if err := r.Create(ctx, js); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return roundJobSet{}, fmt.Errorf("create jobset: %w", err)
		}
		var existing jobsetv1alpha2.JobSet
		getErr := r.Get(ctx, client.ObjectKeyFromObject(js), &existing)
		if apierrors.IsNotFound(getErr) && r.APIReader != nil {
			// Unmanaged foreign JobSets are excluded from the label-filtered informer cache;
			// fall back to a direct point read so name collisions are reported cleanly instead
			// of spinning in a Create(409) -> Cache Get(404) loop.
			getErr = r.APIReader.Get(ctx, client.ObjectKeyFromObject(js), &existing)
		}
		if getErr != nil {
			if apierrors.IsNotFound(getErr) {
				return roundJobSet{}, fmt.Errorf("%w: existing JobSet %s is not owned by TrainTask %s",
					errWorkloadNameCollision, js.Name, task.Name)
			}
			return roundJobSet{}, fmt.Errorf("get existing jobset: %w", getErr)
		}
		if !metav1.IsControlledBy(&existing, task) {
			return roundJobSet{}, fmt.Errorf("%w: existing JobSet %s is not owned by TrainTask %s",
				errWorkloadNameCollision, js.Name, task.Name)
		}
		js = &existing
	}
	done, reason := jobSetOutcome(js)
	return roundJobSet{
		name:             js.Name,
		uid:              js.UID,
		controlledByTask: true,
		suspended:        jobSetSuspended(js),
		done:             done,
		outcomeReason:    reason,
		obj:              js,
	}, nil
}

func (r *TrainTaskReconciler) deleteRoundJobSet(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) error {
	name := render.JobSetName(task, round)
	return client.IgnoreNotFound(r.Delete(ctx, &jobsetv1alpha2.JobSet{
		Name: name, Namespace: task.Namespace,
	}))
}

func (r *TrainTaskReconciler) deleteOwnedJobSetsExcept(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	keepName string,
) error {
	jss, err := r.listTaskJobSets(ctx, task)
	if err != nil {
		return err
	}
	for i := range jss {
		if keepName != "" && jss[i].Name == keepName {
			continue
		}
		if ref := metav1.GetControllerOf(&jss[i]); ref == nil || ref.UID != task.UID {
			continue
		}
		if !jss[i].DeletionTimestamp.IsZero() {
			continue
		}
		if err := r.Delete(ctx, &jss[i]); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

func isAdmissionRejection(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) ||
		apierrors.IsBadRequest(err) || apierrors.IsUnauthorized(err)
}

func admissionErrorReason(err error) string {
	switch {
	case apierrors.IsForbidden(err):
		return "Forbidden"
	case apierrors.IsInvalid(err):
		return "Invalid"
	case apierrors.IsBadRequest(err):
		return "BadRequest"
	case apierrors.IsUnauthorized(err):
		return "Unauthorized"
	default:
		return "Other"
	}
}

func jobSetSuspended(js *jobsetv1alpha2.JobSet) bool {
	return js.Spec.Suspend != nil && *js.Spec.Suspend
}

func jobSetOutcome(js *jobsetv1alpha2.JobSet) (bool, string) {
	for _, c := range js.Status.Conditions {
		if c.Status != metav1.ConditionTrue {
			continue
		}
		switch c.Type {
		case string(jobsetv1alpha2.JobSetCompleted):
			return true, trainingv1alpha1.ReasonSucceeded
		case string(jobsetv1alpha2.JobSetFailed):
			if c.Reason == "DeadlineExceeded" {
				return true, trainingv1alpha1.ReasonMaxRuntimeExceeded
			}
			return true, trainingv1alpha1.ReasonExitCode
		}
	}
	return false, ""
}
