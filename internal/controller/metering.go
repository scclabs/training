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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

// maxSegments caps retained closed segment records in status.
const maxSegments = 64

// markRunning opens the metered segment when every worker of the round is running.
func (r *TrainTaskReconciler) markRunning(task, effective *trainjobv1alpha1.TrainTask, round render.Round, pods []corev1.Pod, now time.Time) {
	task.Status.Phase = trainjobv1alpha1.PhaseRunning
	task.Status.Reason = ""
	task.Status.StartingStep = ""
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
	task.Status.Message = "运行中"
	if task.Status.StartedAt == nil {
		task.Status.StartedAt = timePtr(now)
	}
	if task.Status.SegmentStartedAt == nil {
		task.Status.SegmentStartedAt = timePtr(now)
	}
	workers, gpusPerWorker, totalGPUs := segmentShape(task, effective, round)
	task.Status.Segments = append(task.Status.Segments, trainjobv1alpha1.RunSegment{
		RunID:         task.Spec.RunID,
		Round:         task.Status.Round,
		StartedAt:     timePtr(now),
		Workers:       workers,
		GPUsPerWorker: gpusPerWorker,
		TotalGPUs:     totalGPUs,
		CapacityType:  task.Spec.EffectiveCapacityType(),
	})
	r.recomputeMetered(task)
	r.setCondition(task, ConditionWorkersReady, metav1.ConditionTrue, "AllRunning", "all workers are running")
	_ = pods
}

func segmentShape(task, effective *trainjobv1alpha1.TrainTask, round render.Round) (workers, gpusPerWorker, totalGPUs int32) {
	src := task
	if effective != nil {
		src = effective
	}
	workers = render.TotalWorkersForRound(src, round)
	totalGPUs = render.TotalGPUsForRound(src, round)
	if len(src.Spec.Roles) == 0 {
		gpusPerWorker = effectiveGPUsPerWorker(task)
		if totalGPUs == 0 && gpusPerWorker > 0 {
			totalGPUs = workers * gpusPerWorker
		}
	} else if workers > 0 {
		gpusPerWorker = totalGPUs / workers
	}
	return workers, gpusPerWorker, totalGPUs
}

func effectiveGPUsPerWorker(task *trainjobv1alpha1.TrainTask) int32 {
	if task.Status.Resources != nil {
		return task.Status.Resources.GPUsPerWorker
	}
	return task.Spec.Resources.GPUsPerWorker
}

// openSegmentFromPods meters a short round that started and finished between reconciles.
func (r *TrainTaskReconciler) openSegmentFromPods(task, effective *trainjobv1alpha1.TrainTask, round render.Round, pods []corev1.Pod, now time.Time) {
	if task.Status.SegmentStartedAt != nil {
		return
	}
	if n := len(task.Status.Segments); n > 0 &&
		task.Status.Segments[n-1].RunID == task.Spec.RunID &&
		task.Status.Segments[n-1].Round == task.Status.Round {
		return
	}
	start := now
	for i := range pods {
		if t := pods[i].Status.StartTime; t != nil && t.Time.Before(start) {
			start = t.Time
		}
	}
	if start.After(now) {
		start = now
	}
	if task.Status.StartedAt == nil {
		task.Status.StartedAt = timePtr(start)
	}
	task.Status.SegmentStartedAt = timePtr(start)
	workers, gpusPerWorker, totalGPUs := segmentShape(task, effective, round)
	task.Status.Segments = append(task.Status.Segments, trainjobv1alpha1.RunSegment{
		RunID:         task.Spec.RunID,
		Round:         task.Status.Round,
		StartedAt:     timePtr(start),
		Workers:       workers,
		GPUsPerWorker: gpusPerWorker,
		TotalGPUs:     totalGPUs,
		CapacityType:  task.Spec.EffectiveCapacityType(),
	})
}

// closeSegment ends the open metered segment and trims old history past maxSegments.
func (r *TrainTaskReconciler) closeSegment(task *trainjobv1alpha1.TrainTask, now time.Time, reason string) {
	if task.Status.SegmentStartedAt == nil || len(task.Status.Segments) == 0 {
		return
	}
	seg := &task.Status.Segments[len(task.Status.Segments)-1]
	if seg.EndedAt != nil {
		return
	}
	seconds := max(int64(now.Sub(task.Status.SegmentStartedAt.Time).Seconds()), 0)
	seg.MeteredSeconds = seconds
	seg.EndedAt = timePtr(now)
	seg.EndReason = reason
	task.Status.SegmentStartedAt = nil

	for len(task.Status.Segments) > maxSegments {
		oldest := task.Status.Segments[0]
		task.Status.ArchivedMeteredSeconds += oldest.MeteredSeconds
		task.Status.ArchivedMeteredGPUSeconds += oldest.MeteredSeconds * oldest.EffectiveTotalGPUs()
		task.Status.Segments = task.Status.Segments[1:]
	}
	r.recomputeMetered(task)
}

// recomputeMetered refreshes persisted metered totals from archived + closed segments.
func (r *TrainTaskReconciler) recomputeMetered(task *trainjobv1alpha1.TrainTask) {
	seconds := task.Status.ArchivedMeteredSeconds
	gpuSeconds := task.Status.ArchivedMeteredGPUSeconds
	for i := range task.Status.Segments {
		seg := &task.Status.Segments[i]
		seconds += seg.MeteredSeconds
		gpuSeconds += seg.MeteredSeconds * seg.EffectiveTotalGPUs()
	}
	task.Status.MeteredSeconds = seconds
	task.Status.MeteredGPUSeconds = gpuSeconds
}

func timePtr(t time.Time) *metav1.Time {
	mt := metav1.NewTime(t.UTC().Truncate(time.Second))
	return &mt
}
