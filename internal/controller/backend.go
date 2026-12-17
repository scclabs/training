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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const (
	// ExecutionBackendTrainer executes rounds via Kubeflow Trainer v2 (TrainingRuntime + TrainJob).
	ExecutionBackendTrainer = "trainer"
	// ExecutionBackendJobSet executes rounds directly via JobSet (zero Trainer v2 dependency).
	ExecutionBackendJobSet = "jobset"

	kindTrainJob = "TrainJob"
	kindJobSet   = "JobSet"

	runtimeSpecHashAnnotation = "training.scclabs.dev/runtime-hash"
)

// ValidateExecutionBackend ensures the configured execution backend name is supported.
func ValidateExecutionBackend(backend string) error {
	switch strings.TrimSpace(strings.ToLower(backend)) {
	case "", ExecutionBackendTrainer, ExecutionBackendJobSet:
		return nil
	default:
		return fmt.Errorf("execution backend %q must be %q or %q",
			backend, ExecutionBackendTrainer, ExecutionBackendJobSet)
	}
}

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

// roundBackend decouples TrainTask lifecycle orchestration from the concrete
// workload execution engine (Kubeflow Trainer v2 or standalone native JobSet).
type roundBackend interface {
	GetRound(ctx context.Context, task *trainingv1alpha1.TrainTask, round render.Round) (roundHandle, bool, error)
	RoundExistsDirect(ctx context.Context, task *trainingv1alpha1.TrainTask, round render.Round) (bool, error)
	DeleteForeign(ctx context.Context, h roundHandle) error
	RoundNameAvailable(ctx context.Context, task *trainingv1alpha1.TrainTask, round render.Round) (bool, error)
	CreateRound(
		ctx context.Context,
		task, effective *trainingv1alpha1.TrainTask,
		round render.Round,
		opts render.Options,
		delta *roundMetricDelta,
	) (roundHandle, error)
	DeleteRound(ctx context.Context, task *trainingv1alpha1.TrainTask, round render.Round)
	DeleteAllOwnedRounds(ctx context.Context, task *trainingv1alpha1.TrainTask) error
	ResolveJobSetUID(ctx context.Context, task *trainingv1alpha1.TrainTask, h roundHandle, round render.Round) (types.UID, error)
	RegisterWatches(b *builder.Builder) *builder.Builder
}

func (r *TrainTaskReconciler) roundBackend() roundBackend {
	if strings.EqualFold(strings.TrimSpace(r.ExecutionBackend), ExecutionBackendJobSet) {
		return jobSetBackend{r: r}
	}
	return trainerBackend{r: r}
}

// trainerBackend executes rounds via Kubeflow Trainer v2 (TrainingRuntime + TrainJob).
type trainerBackend struct {
	r *TrainTaskReconciler
}

func (b trainerBackend) GetRound(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) (roundHandle, bool, error) {
	var tj trainerv1alpha1.TrainJob
	err := b.r.Get(ctx, types.NamespacedName{Namespace: task.Namespace, Name: render.Names(task.Name, round)}, &tj)
	if apierrors.IsNotFound(err) {
		return roundHandle{}, false, nil
	}
	if err != nil {
		return roundHandle{}, false, err
	}
	done, reason := trainJobOutcome(&tj)
	return roundHandle{
		name:             tj.Name,
		kind:             kindTrainJob,
		uid:              tj.UID,
		controlledByTask: metav1.IsControlledBy(&tj, task),
		deleting:         !tj.DeletionTimestamp.IsZero(),
		suspended:        suspended(&tj),
		done:             done,
		outcomeReason:    reason,
		raw:              &tj,
	}, true, nil
}

func (b trainerBackend) RoundExistsDirect(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) (bool, error) {
	if b.r.APIReader == nil {
		return false, nil
	}
	var tj trainerv1alpha1.TrainJob
	err := b.r.APIReader.Get(ctx, types.NamespacedName{
		Namespace: task.Namespace,
		Name:      render.Names(task.Name, round),
	}, &tj)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return metav1.IsControlledBy(&tj, task), nil
}

func (b trainerBackend) DeleteForeign(ctx context.Context, h roundHandle) error {
	return b.r.Delete(ctx, h.raw)
}

func (b trainerBackend) RoundNameAvailable(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	round render.Round,
) (bool, error) {
	name := render.Names(task.Name, round)
	key := types.NamespacedName{Namespace: task.Namespace, Name: name}

	var rt trainerv1alpha1.TrainingRuntime
	switch err := b.r.Get(ctx, key, &rt); {
	case err == nil:
		if !metav1.IsControlledBy(&rt, task) {
			return false, nil
		}
	case !apierrors.IsNotFound(err):
		return false, err
	}

	var js jobsetv1alpha2.JobSet
	switch err := b.r.Get(ctx, key, &js); {
	case err == nil:
		owner := metav1.GetControllerOf(&js)
		if owner == nil || owner.Kind != kindTrainJob {
			return false, nil
		}
		var tj trainerv1alpha1.TrainJob
		if err := b.r.Get(ctx, types.NamespacedName{Namespace: task.Namespace, Name: owner.Name}, &tj); err != nil {
			return false, nil
		}
		if tj.UID != owner.UID || !metav1.IsControlledBy(&tj, task) {
			return false, nil
		}
		return true, nil
	case !apierrors.IsNotFound(err):
		return false, err
	}

	jobs, err := b.r.listJobSetJobs(ctx, task.Namespace, name)
	if err != nil {
		return false, err
	}
	return len(jobs) == 0, nil
}

func (b trainerBackend) CreateRound(
	ctx context.Context,
	task, effective *trainingv1alpha1.TrainTask,
	round render.Round,
	opts render.Options,
	delta *roundMetricDelta,
) (roundHandle, error) {
	rt := render.TrainingRuntime(effective, round, opts)
	if b.r.EnableTaskNetworkPolicy && jobSetSpecUsesHostNetwork(&rt.Spec.Template.Spec) {
		delta.deferEvent(corev1.EventTypeWarning, "NetworkPolicyHostNetworkBypass",
			"worker pods use hostNetwork for RDMA; Kubernetes NetworkPolicy is not enforced on hostNetwork pods")
	}
	if err := controllerutil.SetControllerReference(task, rt, b.r.Scheme); err != nil {
		return roundHandle{}, err
	}
	desiredHash := runtimeSpecHash(rt)
	if rt.Annotations == nil {
		rt.Annotations = map[string]string{}
	}
	rt.Annotations[runtimeSpecHashAnnotation] = desiredHash

	if err := b.r.Create(ctx, rt); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return roundHandle{}, fmt.Errorf("create training runtime: %w", err)
		}
		var existing trainerv1alpha1.TrainingRuntime
		if getErr := b.r.Get(ctx, client.ObjectKeyFromObject(rt), &existing); getErr != nil {
			return roundHandle{}, fmt.Errorf("get existing training runtime: %w", getErr)
		}
		if !metav1.IsControlledBy(&existing, task) {
			return roundHandle{}, fmt.Errorf("training runtime %s already exists and is not owned by TrainTask %s",
				rt.Name, task.Name)
		}
		if existing.Annotations[runtimeSpecHashAnnotation] != desiredHash {
			if delErr := b.r.Delete(ctx, &existing); delErr != nil && !apierrors.IsNotFound(delErr) {
				return roundHandle{}, fmt.Errorf("delete stale training runtime: %w", delErr)
			}
			if createErr := b.r.Create(ctx, rt); createErr != nil {
				return roundHandle{}, fmt.Errorf("recreate training runtime: %w", createErr)
			}
		}
	}

	tj := render.TrainJob(effective, round, opts)
	if err := controllerutil.SetControllerReference(task, tj, b.r.Scheme); err != nil {
		return roundHandle{}, err
	}
	if err := b.r.Create(ctx, tj); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return roundHandle{}, fmt.Errorf("create train job: %w", err)
		}
		var existing trainerv1alpha1.TrainJob
		if getErr := b.r.Get(ctx, client.ObjectKeyFromObject(tj), &existing); getErr != nil {
			return roundHandle{}, fmt.Errorf("get existing train job: %w", getErr)
		}
		if !metav1.IsControlledBy(&existing, task) {
			return roundHandle{}, fmt.Errorf("train job %s already exists and is not owned by TrainTask %s",
				tj.Name, task.Name)
		}
		tj = &existing
	}
	done, reason := trainJobOutcome(tj)
	return roundHandle{
		name:             tj.Name,
		kind:             kindTrainJob,
		uid:              tj.UID,
		controlledByTask: true,
		suspended:        suspended(tj),
		done:             done,
		outcomeReason:    reason,
		raw:              tj,
	}, nil
}

func (b trainerBackend) DeleteRound(ctx context.Context, task *trainingv1alpha1.TrainTask, round render.Round) {
	name := render.Names(task.Name, round)
	_ = b.r.Delete(ctx, &trainerv1alpha1.TrainJob{Name: name, Namespace: task.Namespace})
	_ = b.r.Delete(ctx, &trainerv1alpha1.TrainingRuntime{Name: name, Namespace: task.Namespace})
}

func (b trainerBackend) DeleteAllOwnedRounds(ctx context.Context, task *trainingv1alpha1.TrainTask) error {
	tjs, err := b.r.listTaskTrainJobs(ctx, task)
	if err != nil {
		return err
	}
	for i := range tjs {
		if ref := metav1.GetControllerOf(&tjs[i]); ref == nil || ref.UID != task.UID {
			continue
		}
		if err := b.r.Delete(ctx, &tjs[i]); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	rts, err := b.r.listTaskTrainingRuntimes(ctx, task)
	if err != nil {
		return err
	}
	for i := range rts {
		if ref := metav1.GetControllerOf(&rts[i]); ref == nil || ref.UID != task.UID {
			continue
		}
		if err := b.r.Delete(ctx, &rts[i]); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

func (b trainerBackend) ResolveJobSetUID(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	h roundHandle,
	round render.Round,
) (types.UID, error) {
	var js jobsetv1alpha2.JobSet
	err := b.r.Get(ctx, types.NamespacedName{Namespace: task.Namespace, Name: render.Names(task.Name, round)}, &js)
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if owner := metav1.GetControllerOf(&js); owner != nil && owner.UID == h.uid {
		return js.UID, nil
	}
	return "", nil
}

func (b trainerBackend) RegisterWatches(bld *builder.Builder) *builder.Builder {
	return bld.
		Owns(&trainerv1alpha1.TrainJob{}, builder.WithPredicates(trainJobEventPredicate())).
		Owns(&trainerv1alpha1.TrainingRuntime{}, builder.WithPredicates(deleteOrDeletingPredicate())).
		Watches(&jobsetv1alpha2.JobSet{}, handler.EnqueueRequestsFromMapFunc(b.r.mapJobSetToTask),
			builder.WithPredicates(deleteOrCreateOrDeletingPredicate()))
}

// jobSetBackend executes rounds directly via JobSet without requiring Kubeflow Trainer v2.
type jobSetBackend struct {
	r *TrainTaskReconciler
}

func (b jobSetBackend) GetRound(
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

func (b jobSetBackend) RoundExistsDirect(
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

func (b jobSetBackend) DeleteForeign(ctx context.Context, h roundHandle) error {
	return b.r.Delete(ctx, h.raw)
}

func (b jobSetBackend) RoundNameAvailable(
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

func (b jobSetBackend) CreateRound(
	ctx context.Context,
	task, effective *trainingv1alpha1.TrainTask,
	round render.Round,
	opts render.Options,
	delta *roundMetricDelta,
) (roundHandle, error) {
	js := render.JobSet(effective, round, opts)
	if b.r.EnableTaskNetworkPolicy && jobSetSpecUsesHostNetwork(&js.Spec) {
		delta.deferEvent(corev1.EventTypeWarning, "NetworkPolicyHostNetworkBypass",
			"worker pods use hostNetwork for RDMA; Kubernetes NetworkPolicy is not enforced on hostNetwork pods")
	}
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

func (b jobSetBackend) DeleteRound(ctx context.Context, task *trainingv1alpha1.TrainTask, round render.Round) {
	name := render.Names(task.Name, round)
	_ = b.r.Delete(ctx, &jobsetv1alpha2.JobSet{Name: name, Namespace: task.Namespace})
}

func (b jobSetBackend) DeleteAllOwnedRounds(ctx context.Context, task *trainingv1alpha1.TrainTask) error {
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

func (b jobSetBackend) ResolveJobSetUID(
	_ context.Context,
	_ *trainingv1alpha1.TrainTask,
	h roundHandle,
	_ render.Round,
) (types.UID, error) {
	return h.uid, nil
}

func (b jobSetBackend) RegisterWatches(bld *builder.Builder) *builder.Builder {
	return bld.Owns(&jobsetv1alpha2.JobSet{}, builder.WithPredicates(jobSetEventPredicate()))
}

func isAdmissionRejection(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) ||
		apierrors.IsBadRequest(err) || apierrors.IsUnauthorized(err)
}

func runtimeSpecHash(rt *trainerv1alpha1.TrainingRuntime) string {
	payload, err := json.Marshal(struct {
		Labels map[string]string                   `json:"labels,omitempty"`
		Spec   trainerv1alpha1.TrainingRuntimeSpec `json:"spec"`
	}{
		Labels: rt.Labels,
		Spec:   rt.Spec,
	})
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:8])
}

func jobSetSpecUsesHostNetwork(spec *jobsetv1alpha2.JobSetSpec) bool {
	for i := range spec.ReplicatedJobs {
		if spec.ReplicatedJobs[i].Template.Spec.Template.Spec.HostNetwork {
			return true
		}
	}
	return false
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
			return true, trainingv1alpha1.ReasonExitCode
		}
	}
	return false, ""
}
