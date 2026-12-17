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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const kindJobSet = "JobSet"

type roundHandle struct {
	name             string
	kind             string
	uid              types.UID
	controlledByTask bool
	deleting         bool
	suspended        bool
	done             bool
	outcomeReason    string
	raw              client.Object
}

// roundBackend executes TrainTask rounds via native JobSet.
type roundBackend struct {
	r *TrainTaskReconciler
}

func (r *TrainTaskReconciler) roundBackend() roundBackend {
	return roundBackend{r: r}
}

func (b roundBackend) GetRound(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) (roundHandle, bool, error) {
	var js jobsetv1alpha2.JobSet
	err := b.r.Get(ctx, types.NamespacedName{Namespace: task.Namespace, Name: render.Names(task.Name, round)}, &js)
	if apierrors.IsNotFound(err) {
		return roundHandle{}, false, nil
	}
	if err != nil {
		return roundHandle{}, false, err
	}
	done, reason := jobSetOutcome(&js)
	return roundHandle{
		name:             js.Name,
		kind:             kindJobSet,
		uid:              js.UID,
		controlledByTask: metav1.IsControlledBy(&js, task),
		deleting:         !js.DeletionTimestamp.IsZero(),
		suspended:        jobSetSuspended(&js),
		done:             done,
		outcomeReason:    reason,
		raw:              &js,
	}, true, nil
}

func (b roundBackend) RoundExistsDirect(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) (bool, error) {
	if b.r.APIReader == nil {
		return false, nil
	}
	var js jobsetv1alpha2.JobSet
	err := b.r.APIReader.Get(ctx, types.NamespacedName{
		Namespace: task.Namespace,
		Name:      render.Names(task.Name, round),
	}, &js)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return metav1.IsControlledBy(&js, task), nil
}

func (b roundBackend) DeleteForeign(ctx context.Context, h roundHandle) error {
	return b.r.Delete(ctx, h.raw)
}

func (b roundBackend) RoundNameAvailable(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) (bool, error) {
	name := render.Names(task.Name, round)
	jobs, err := b.r.listJobSetJobs(ctx, task.Namespace, name)
	if err != nil {
		return false, err
	}
	return len(jobs) == 0, nil
}

func (b roundBackend) CreateRound(
	ctx context.Context,
	task, effective *trainingv1alpha1.TrainTask,
	round render.Round,
	opts render.Options,
) (roundHandle, error) {
	js := render.JobSet(effective, round, opts)
	if err := controllerutil.SetControllerReference(task, js, b.r.Scheme); err != nil {
		return roundHandle{}, err
	}
	if err := b.r.Create(ctx, js); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return roundHandle{}, fmt.Errorf("create jobset: %w", err)
		}
		var existing jobsetv1alpha2.JobSet
		if getErr := b.r.Get(ctx, client.ObjectKeyFromObject(js), &existing); getErr != nil {
			return roundHandle{}, fmt.Errorf("get existing jobset: %w", getErr)
		}
		if !metav1.IsControlledBy(&existing, task) {
			return roundHandle{}, fmt.Errorf("jobset %s already exists and is not owned by TrainTask %s",
				js.Name, task.Name)
		}
		js = &existing
	}
	done, reason := jobSetOutcome(js)
	return roundHandle{
		name:             js.Name,
		kind:             kindJobSet,
		uid:              js.UID,
		controlledByTask: true,
		suspended:        jobSetSuspended(js),
		done:             done,
		outcomeReason:    reason,
		raw:              js,
	}, nil
}

func (b roundBackend) DeleteRound(ctx context.Context, task *trainingv1alpha1.TrainTask, round render.Round) {
	name := render.Names(task.Name, round)
	_ = b.r.Delete(ctx, &jobsetv1alpha2.JobSet{Name: name, Namespace: task.Namespace})
}

func (b roundBackend) DeleteAllOwnedRounds(ctx context.Context, task *trainingv1alpha1.TrainTask) error {
	jss, err := b.r.listTaskJobSets(ctx, task)
	if err != nil {
		return err
	}
	for i := range jss {
		if ref := metav1.GetControllerOf(&jss[i]); ref == nil || ref.UID != task.UID {
			continue
		}
		if err := b.r.Delete(ctx, &jss[i]); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

func (b roundBackend) ResolveJobSetUID(
	_ context.Context,
	_ *trainingv1alpha1.TrainTask,
	h roundHandle,
	_ render.Round,
) (types.UID, error) {
	return h.uid, nil
}

func (b roundBackend) RegisterWatches(bld *builder.Builder) *builder.Builder {
	return bld.Owns(&jobsetv1alpha2.JobSet{}, builder.WithPredicates(jobSetEventPredicate()))
}

func isAdmissionRejection(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) ||
		apierrors.IsBadRequest(err) || apierrors.IsUnauthorized(err)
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
