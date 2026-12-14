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
	"sync"
	"time"

	"golang.org/x/time/rate"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/batch"
	"github.com/scclabs/trainjob/pkg/validation"
)

const (
	// GroupLabel identifies the owning TrainTaskGroup on child TrainTasks.
	GroupLabel = "trainjob.scclabs.dev/group"

	condGroupReady    = "Ready"
	groupFanoutWorker = 16
)

// TrainTaskGroupReconciler expands TrainTaskGroup batch member lists into owned TrainTasks.
type TrainTaskGroupReconciler struct {
	client.Client
	Scheme                   *runtime.Scheme
	PassthroughLabelPrefixes []string
	ValidationOptions        validation.Options
	UseFieldIndex            bool
	MaxConcurrentReconciles  int
	ShardCount               int
	ShardID                  int
	GroupCreateQPS           float64

	limiterOnce sync.Once
	createLimit *rate.Limiter
}

// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintaskgroups,verbs=get;list;watch
// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintaskgroups/status,verbs=get;update;patch

func (r *TrainTaskGroupReconciler) rateLimiter() *rate.Limiter {
	if r.GroupCreateQPS <= 0 {
		return nil
	}
	r.limiterOnce.Do(func() {
		burst := max(int(r.GroupCreateQPS), 1)
		r.createLimit = rate.NewLimiter(rate.Limit(r.GroupCreateQPS), burst)
	})
	return r.createLimit
}

// Reconcile materializes child TrainTasks, enforces MaxParallelism/Suspend/FailurePolicy, and summarizes group status.
func (r *TrainTaskGroupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !OwnsShard(req.Namespace, req.Name, r.ShardCount, r.ShardID) {
		return ctrl.Result{}, nil
	}

	var grp trainjobv1alpha1.TrainTaskGroup
	if err := r.Get(ctx, req.NamespacedName, &grp); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !grp.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	origGrp := grp.DeepCopy()
	alreadyValidated := grp.Status.ObservedGeneration == grp.Generation &&
		grp.Status.ObservedGeneration > 0 &&
		grp.Status.Phase != trainjobv1alpha1.GroupPhaseFailed
	grp.Status.ObservedGeneration = grp.Generation

	existingList := &trainjobv1alpha1.TrainTaskList{}
	listOpts := []client.ListOption{client.InNamespace(grp.Namespace)}
	if r.UseFieldIndex {
		listOpts = append(listOpts, client.MatchingFields{GroupIndexField: grp.Name})
	} else {
		listOpts = append(listOpts, client.MatchingLabels{GroupLabel: grp.Name})
	}
	if err := r.List(ctx, existingList, listOpts...); err != nil {
		return ctrl.Result{}, err
	}
	existingByName := make(map[string]*trainjobv1alpha1.TrainTask, len(existingList.Items))
	for i := range existingList.Items {
		item := &existingList.Items[i]
		existingByName[item.Name] = item
	}

	members, err := batch.ExpandGroupWithOptions(
		&grp,
		alreadyValidated,
		func(name string) bool { return existingByName[name] == nil },
		r.ValidationOptions,
	)
	if err != nil {
		grp.Status.Phase = trainjobv1alpha1.GroupPhaseFailed
		meta.SetStatusCondition(&grp.Status.Conditions, metav1.Condition{
			Type:               condGroupReady,
			Status:             metav1.ConditionFalse,
			Reason:             "InvalidSpec",
			Message:            err.Error(),
			ObservedGeneration: grp.Generation,
		})
		if updateErr := r.patchGroupStatus(ctx, origGrp, &grp); updateErr != nil {
			if apierrors.IsConflict(updateErr) {
				return ctrl.Result{RequeueAfter: 200 * time.Millisecond}, nil
			}
			return ctrl.Result{}, updateErr
		}
		return ctrl.Result{}, nil
	}

	desiredNames := make(map[string]struct{}, len(members))
	for _, member := range members {
		desiredNames[member.Name] = struct{}{}
	}
	var toDelete []*trainjobv1alpha1.TrainTask
	for name, cur := range existingByName {
		if _, ok := desiredNames[name]; ok {
			continue
		}
		if !metav1.IsControlledBy(cur, &grp) {
			continue
		}
		toDelete = append(toDelete, cur)
		delete(existingByName, name)
	}
	if err := r.deleteExtraMembers(ctx, toDelete); err != nil {
		return ctrl.Result{}, err
	}

	failureLimit := effectiveMaxFailedTasks(grp.Spec.FailurePolicy)
	var preFailed int32
	for _, cur := range existingByName {
		if classifyPhase(cur) == trainjobv1alpha1.PhaseFailed {
			preFailed++
		}
	}
	failThresholdReached := failureLimit > 0 && preFailed >= failureLimit

	results, err := r.syncGroupMembers(ctx, &grp, members, existingByName, failThresholdReached)
	if err != nil {
		return ctrl.Result{}, err
	}

	queued, running, succeeded, failed := countMemberPhases(results)
	if failureLimit > 0 && failed >= failureLimit {
		failThresholdReached = true
	}

	total := int32(len(members))
	grp.Status.TotalTasks = total
	grp.Status.QueuedTasks = queued
	grp.Status.RunningTasks = running
	grp.Status.SucceededTasks = succeeded
	grp.Status.FailedTasks = failed

	if failThresholdReached && !grp.Spec.Suspend {
		grp.Status.Phase = trainjobv1alpha1.GroupPhaseFailed
		meta.SetStatusCondition(&grp.Status.Conditions, metav1.Condition{
			Type:               condGroupReady,
			Status:             metav1.ConditionFalse,
			Reason:             "FailureThresholdReached",
			Message:            fmt.Sprintf("Stopped scheduling remaining members after %d failures (limit %d)", failed, failureLimit),
			ObservedGeneration: grp.Generation,
		})
	} else {
		grp.Status.Phase = summarizeGroupPhase(grp.Spec.Suspend, total, queued, running, succeeded, failed)
		meta.SetStatusCondition(&grp.Status.Conditions, metav1.Condition{
			Type:               condGroupReady,
			Status:             metav1.ConditionTrue,
			Reason:             string(grp.Status.Phase),
			Message:            "Group tasks synchronized",
			ObservedGeneration: grp.Generation,
		})
	}

	if err := r.patchGroupStatus(ctx, origGrp, &grp); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: 200 * time.Millisecond}, nil
		}
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func effectiveMaxFailedTasks(policy *trainjobv1alpha1.GroupFailurePolicy) int32 {
	if policy == nil {
		return 0
	}
	limit := int32(0)
	if policy.FailFast {
		limit = 1
	}
	if policy.MaxFailedTasks != nil && *policy.MaxFailedTasks > 0 {
		if limit == 0 || *policy.MaxFailedTasks < limit {
			limit = *policy.MaxFailedTasks
		}
	}
	return limit
}

func (r *TrainTaskGroupReconciler) syncGroupMembers(
	ctx context.Context,
	grp *trainjobv1alpha1.TrainTaskGroup,
	members []batch.MemberSpec,
	existingByName map[string]*trainjobv1alpha1.TrainTask,
	failThresholdReached bool,
) ([]*trainjobv1alpha1.TrainTask, error) {
	maxParallel := int32(0)
	if grp.Spec.MaxParallelism != nil && *grp.Spec.MaxParallelism > 0 {
		maxParallel = *grp.Spec.MaxParallelism
	}

	var activeSlots int32
	for _, member := range members {
		cur, ok := existingByName[member.Name]
		if ok && !cur.Status.Phase.IsTerminal() && cur.Status.Phase != trainjobv1alpha1.PhaseStopped &&
			cur.Spec.WantsRunning() {
			activeSlots++
		}
	}

	type syncOp struct {
		idx            int
		member         batch.MemberSpec
		cur            *trainjobv1alpha1.TrainTask
		desiredRunning bool
	}
	results := make([]*trainjobv1alpha1.TrainTask, len(members))
	var pending []syncOp
	for i, member := range members {
		cur := existingByName[member.Name]
		if failThresholdReached {
			if cur == nil {
				continue
			}
			if !cur.Status.Phase.IsTerminal() && cur.Spec.WantsRunning() {
				pending = append(pending, syncOp{idx: i, member: member, cur: cur, desiredRunning: false})
				continue
			}
			results[i] = cur
			continue
		}
		desiredRunning := nextMemberDesiredState(grp, cur, maxParallel, &activeSlots)
		if cur == nil || ((!cur.Status.Phase.IsTerminal() || cur.Status.Phase == trainjobv1alpha1.PhaseStopped) &&
			cur.Spec.WantsRunning() != desiredRunning) {
			pending = append(pending, syncOp{idx: i, member: member, cur: cur, desiredRunning: desiredRunning})
			continue
		}
		results[i] = cur
	}

	if len(pending) == 1 {
		synced, err := r.syncMemberTask(ctx, grp, pending[0].member, pending[0].cur, pending[0].desiredRunning)
		if err != nil {
			return nil, err
		}
		results[pending[0].idx] = synced
	} else if len(pending) > 1 {
		if err := runBounded(ctx, len(pending), groupFanoutWorker, func(ctx context.Context, i int) error {
			op := pending[i]
			synced, syncErr := r.syncMemberTask(ctx, grp, op.member, op.cur, op.desiredRunning)
			if syncErr != nil {
				return syncErr
			}
			results[op.idx] = synced
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return results, nil
}

func countMemberPhases(results []*trainjobv1alpha1.TrainTask) (queued, running, succeeded, failed int32) {
	for _, synced := range results {
		switch classifyPhase(synced) {
		case trainjobv1alpha1.PhaseSucceeded:
			succeeded++
		case trainjobv1alpha1.PhaseFailed:
			failed++
		case trainjobv1alpha1.PhaseRunning:
			running++
		default:
			queued++
		}
	}
	return queued, running, succeeded, failed
}

func (r *TrainTaskGroupReconciler) deleteExtraMembers(ctx context.Context, items []*trainjobv1alpha1.TrainTask) error {
	if len(items) == 0 {
		return nil
	}
	if len(items) == 1 {
		err := r.Delete(ctx, items[0])
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		return nil
	}
	return runBounded(ctx, len(items), groupFanoutWorker, func(ctx context.Context, i int) error {
		err := r.Delete(ctx, items[i])
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		return nil
	})
}

func runBounded(ctx context.Context, count, workers int, fn func(context.Context, int) error) error {
	if count <= 0 {
		return nil
	}
	if workers <= 0 || workers > count {
		workers = count
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := make(chan int, count)
	for i := range count {
		ch <- i
	}
	close(ch)

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for idx := range ch {
				if ctx.Err() != nil {
					return
				}
				if err := fn(ctx, idx); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func nextMemberDesiredState(
	grp *trainjobv1alpha1.TrainTaskGroup,
	cur *trainjobv1alpha1.TrainTask,
	maxParallel int32,
	activeSlots *int32,
) bool {
	if grp.Spec.Suspend {
		return false
	}
	if maxParallel <= 0 {
		return true
	}
	exists := cur != nil
	alreadyCounted := exists && !cur.Status.Phase.IsTerminal() &&
		cur.Status.Phase != trainjobv1alpha1.PhaseStopped && cur.Spec.WantsRunning()
	finished := exists && cur.Status.Phase.IsTerminal() && cur.Status.Phase != trainjobv1alpha1.PhaseStopped
	if alreadyCounted || finished {
		return true
	}
	if *activeSlots >= maxParallel {
		return false
	}
	*activeSlots++
	return true
}

func (r *TrainTaskGroupReconciler) syncMemberTask(
	ctx context.Context,
	grp *trainjobv1alpha1.TrainTaskGroup,
	member batch.MemberSpec,
	cur *trainjobv1alpha1.TrainTask,
	desiredRunning bool,
) (*trainjobv1alpha1.TrainTask, error) {
	logger := log.FromContext(ctx)
	if cur == nil {
		if lim := r.rateLimiter(); lim != nil {
			if err := lim.Wait(ctx); err != nil {
				return nil, err
			}
		}
		spec := *member.Spec.DeepCopy()
		applyRunControl(&spec, desiredRunning)
		labels, annotations := render.PropagateChildMetadata(
			&grp.ObjectMeta,
			map[string]string{GroupLabel: grp.Name},
			r.PassthroughLabelPrefixes...,
		)
		child := &trainjobv1alpha1.TrainTask{
			Name:        member.Name,
			Namespace:   grp.Namespace,
			Labels:      labels,
			Annotations: annotations,
			Spec:        spec,
		}
		if err := controllerutil.SetControllerReference(grp, child, r.Scheme); err != nil {
			return nil, err
		}
		if err := r.Create(ctx, child); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return nil, err
			}
			var refetch trainjobv1alpha1.TrainTask
			if err := r.Get(ctx, types.NamespacedName{Namespace: grp.Namespace, Name: member.Name}, &refetch); err != nil {
				return nil, fmt.Errorf("get existing train task: %w", err)
			}
			return &refetch, nil
		}
		logger.V(1).Info("Created TrainTask for group", "group", grp.Name, "task", child.Name)
		return child, nil
	}
	if (!cur.Status.Phase.IsTerminal() || cur.Status.Phase == trainjobv1alpha1.PhaseStopped) &&
		cur.Spec.WantsRunning() != desiredRunning {
		orig := cur.DeepCopy()
		applyRunControl(&cur.Spec, desiredRunning)
		if err := r.Patch(ctx, cur, client.MergeFrom(orig)); err != nil {
			return nil, err
		}
	}
	return cur, nil
}

func classifyPhase(tk *trainjobv1alpha1.TrainTask) trainjobv1alpha1.TrainTaskPhase {
	if tk == nil {
		return trainjobv1alpha1.PhaseQueued
	}
	switch tk.Status.Phase {
	case trainjobv1alpha1.PhaseSucceeded:
		return trainjobv1alpha1.PhaseSucceeded
	case trainjobv1alpha1.PhaseFailed, trainjobv1alpha1.PhaseInterrupted:
		return trainjobv1alpha1.PhaseFailed
	case trainjobv1alpha1.PhaseRunning, trainjobv1alpha1.PhaseStarting,
		trainjobv1alpha1.PhaseRecovering, trainjobv1alpha1.PhaseDebugHolding:
		return trainjobv1alpha1.PhaseRunning
	default:
		return trainjobv1alpha1.PhaseQueued
	}
}

func summarizeGroupPhase(suspend bool, total, _, running, succeeded, failed int32) trainjobv1alpha1.TrainTaskGroupPhase {
	switch {
	case suspend:
		return trainjobv1alpha1.GroupPhaseSuspended
	case total > 0 && succeeded == total:
		return trainjobv1alpha1.GroupPhaseSucceeded
	case total > 0 && failed > 0 && succeeded+failed == total:
		return trainjobv1alpha1.GroupPhaseFailed
	case running > 0:
		return trainjobv1alpha1.GroupPhaseRunning
	default:
		return trainjobv1alpha1.GroupPhasePending
	}
}

func (r *TrainTaskGroupReconciler) patchGroupStatus(
	ctx context.Context,
	orig *trainjobv1alpha1.TrainTaskGroup,
	grp *trainjobv1alpha1.TrainTaskGroup,
) error {
	if equalGroupStatus(&orig.Status, &grp.Status) {
		return nil
	}
	return r.Status().Patch(ctx, grp, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
}

func equalGroupStatus(a, b *trainjobv1alpha1.TrainTaskGroupStatus) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Phase == b.Phase &&
		a.TotalTasks == b.TotalTasks &&
		a.QueuedTasks == b.QueuedTasks &&
		a.RunningTasks == b.RunningTasks &&
		a.SucceededTasks == b.SucceededTasks &&
		a.FailedTasks == b.FailedTasks &&
		a.ObservedGeneration == b.ObservedGeneration &&
		equalConditions(a.Conditions, b.Conditions)
}

func applyRunControl(spec *trainjobv1alpha1.TrainTaskSpec, run bool) {
	spec.Suspend = !run
}

// SetupWithManager registers the TrainTaskGroup controller.
func (r *TrainTaskGroupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&trainjobv1alpha1.TrainTask{},
		GroupIndexField,
		ExtractGroupLabel,
	); err != nil {
		return err
	}
	r.UseFieldIndex = true

	workers := r.MaxConcurrentReconciles
	if workers <= 0 {
		workers = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&trainjobv1alpha1.TrainTaskGroup{}, builder.WithPredicates(specOrDeletionPredicate())).
		Owns(&trainjobv1alpha1.TrainTask{}, builder.WithPredicates(groupChildEventPredicate())).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: workers}).
		Named("traintaskgroup").
		Complete(r)
}
