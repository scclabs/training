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
	ctrl "sigs.k8s.io/controller-runtime"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

var meteringLog = ctrl.Log.WithName("metering")

// markRunning opens the active runtime window when startup roles of the round are running.
func (r *TrainTaskReconciler) markRunning(
	task *trainingv1alpha1.TrainTask,
	now time.Time,
) {
	task.Status.Phase = trainingv1alpha1.PhaseRunning
	task.Status.Reason = ""
	task.Status.StartingStep = ""
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	task.Status.DebugHoldUntil = nil
	task.Status.Message = "Running"
	if task.Status.StartedAt == nil {
		task.Status.StartedAt = timePtr(now)
	}
	if task.Status.SegmentStartedAt == nil {
		task.Status.SegmentStartedAt = timePtr(now)
	}
	r.setCondition(task, trainingv1alpha1.ConditionWorkersReady, metav1.ConditionTrue, "AllRunning", "all startup roles are running")
}

// openSegmentFromPods anchors a short round that started and finished between reconciles
// to the earliest main container start time so image pulls and init containers are not
// counted against maxRuntimeSeconds. When allowPodStartFallback is false and no main container
// ever started (e.g. initContainer/ImagePull failure), no active runtime segment is opened.
func (r *TrainTaskReconciler) openSegmentFromPods(
	task *trainingv1alpha1.TrainTask,
	pods []*corev1.Pod,
	now time.Time,
	allowPodStartFallback bool,
) {
	if task.Status.SegmentStartedAt != nil {
		return
	}
	var start time.Time
	var foundContainerStart bool
	for _, p := range pods {
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name != render.NodeContainerName {
				continue
			}
			var t time.Time
			switch {
			case cs.State.Running != nil && !cs.State.Running.StartedAt.IsZero():
				t = cs.State.Running.StartedAt.Time
			case cs.State.Terminated != nil && !cs.State.Terminated.StartedAt.IsZero():
				t = cs.State.Terminated.StartedAt.Time
			}
			if validContainerStart(t, task.CreationTimestamp.Time) && (!foundContainerStart || t.Before(start)) {
				start = t
				foundContainerStart = true
			}
		}
	}
	if !foundContainerStart {
		if !allowPodStartFallback {
			return
		}
		start = now
		for _, p := range pods {
			if t := p.Status.StartTime; t != nil && t.Time.Before(start) {
				start = t.Time
			}
		}
	}
	if start.After(now) {
		start = now
	}
	if task.Status.StartedAt == nil {
		task.Status.StartedAt = timePtr(start)
	}
	task.Status.SegmentStartedAt = timePtr(start)
}

// closeSegment closes the active runtime window, accumulates meteredSeconds for
// maxRuntimeSeconds enforcement, and emits a structured audit log record.
func (r *TrainTaskReconciler) closeSegment(task *trainingv1alpha1.TrainTask, now time.Time, reason string) {
	if task.Status.SegmentStartedAt == nil {
		return
	}
	seconds := max(int64(now.Sub(task.Status.SegmentStartedAt.Time).Seconds()), 0)
	task.Status.MeteredSeconds += seconds
	task.Status.SegmentStartedAt = nil

	queue := render.QueueName(task, r.Options)
	if queue == "" {
		queue = "none"
	}
	runID := task.Status.RunID
	if runID == 0 {
		runID = task.Spec.RunID
	}
	meteringLog.Info("Closed TrainTask active round",
		"namespace", task.Namespace,
		"trainTask", task.Name,
		"runID", runID,
		"round", task.Status.Round,
		"workers", task.Status.CurrentWorkers,
		"totalGPUs", task.Status.ResolvedTotalGPUs,
		"queue", queue,
		"roundSeconds", seconds,
		"meteredSeconds", task.Status.MeteredSeconds,
		"endReason", reason,
	)
}

// validContainerStart reports whether a container start timestamp is a usable metering anchor.
// StartError containers report StartedAt at the Unix epoch, and stale timestamps predating the
// TrainTask creation must not inflate meteredSeconds.
func validContainerStart(t, taskCreated time.Time) bool {
	if t.IsZero() || t.Unix() <= 0 {
		return false
	}
	if !taskCreated.IsZero() && t.Before(taskCreated) {
		return false
	}
	return true
}

func timePtr(t time.Time) *metav1.Time {
	mt := metav1.NewTime(t)
	return &mt
}
