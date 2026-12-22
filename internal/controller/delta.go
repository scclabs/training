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

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/metrics"
	"github.com/scclabs/training/internal/render"
)

type deferredEvent struct {
	related     runtime.Object
	annotations map[string]string
	eventType   string
	reason      string
	message     string
}

type queueWaitObs struct {
	queue   string
	seconds float64
}

type startupObs struct {
	gpuType string
	seconds float64
}

type terminalKey struct {
	phase  string
	reason string
}

type preflightResultKey struct {
	result string
	class  string
}

type roundMetricDelta struct {
	roundTerminations   map[string]int
	taskTerminal        map[terminalKey]int
	admissionRejections map[string]int
	preflightResults    map[preflightResultKey]int
	deletions           []render.Round
	deleteStaleJobSets  bool
	keepJobSetName      string
	cleanupNetwork      bool
	deleteTask          bool
	events              []deferredEvent
	transientEvents     []deferredEvent
	queueWaits          []queueWaitObs
	startups            []startupObs
	preflightDurations  []startupObs
}

func (d *roundMetricDelta) deferDelete(round render.Round) {
	d.deletions = append(d.deletions, round)
}

func (d *roundMetricDelta) deferDeleteAllJobSets() {
	d.deleteStaleJobSets = true
	d.keepJobSetName = ""
}

func (d *roundMetricDelta) deferDeleteStaleJobSets(keepName string) {
	d.deleteStaleJobSets = true
	d.keepJobSetName = keepName
}

func (d *roundMetricDelta) deferNetworkCleanup() {
	d.cleanupNetwork = true
}

func (d *roundMetricDelta) deferDeleteTask() {
	d.deleteTask = true
}

// deferEvent queues a status-bound Kubernetes Event emitted only after a status patch commits.
func (d *roundMetricDelta) deferEvent(eventType, reason, message string) {
	d.events = append(d.events, deferredEvent{eventType: eventType, reason: reason, message: message})
}

// deferAnnotatedRelatedEvent queues a status-bound Kubernetes Event carrying a Related object
// reference and structured annotations (e.g. evidence provenance).
func (d *roundMetricDelta) deferAnnotatedRelatedEvent(related runtime.Object, annotations map[string]string, eventType, reason, message string) {
	d.events = append(d.events, deferredEvent{
		related:     related,
		annotations: annotations,
		eventType:   eventType,
		reason:      reason,
		message:     message,
	})
}

// deferTransientEvent queues an informational Event emitted even when status does not change
// (e.g. waiting for leftover foreign objects to clear).
func (d *roundMetricDelta) deferTransientEvent(eventType, reason, message string) {
	d.transientEvents = append(d.transientEvents, deferredEvent{eventType: eventType, reason: reason, message: message})
}

func (d *roundMetricDelta) observeQueueWait(queue string, seconds float64) {
	d.queueWaits = append(d.queueWaits, queueWaitObs{queue: queue, seconds: seconds})
}

func (d *roundMetricDelta) observeStartup(gpuType string, seconds float64) {
	d.startups = append(d.startups, startupObs{gpuType: gpuType, seconds: seconds})
}

func (d *roundMetricDelta) observePreflight(gpuType string, seconds float64) {
	d.preflightDurations = append(d.preflightDurations, startupObs{gpuType: gpuType, seconds: seconds})
}

func (d *roundMetricDelta) preflightResult(result, class string) {
	if d.preflightResults == nil {
		d.preflightResults = map[preflightResultKey]int{}
	}
	d.preflightResults[preflightResultKey{result: result, class: class}]++
}

func (d *roundMetricDelta) roundTermination(reason string) {
	if d.roundTerminations == nil {
		d.roundTerminations = map[string]int{}
	}
	d.roundTerminations[reason]++
}

func (d *roundMetricDelta) terminalTransition(phase trainingv1alpha1.TrainTaskPhase, reason string) {
	if d.taskTerminal == nil {
		d.taskTerminal = map[terminalKey]int{}
	}
	d.taskTerminal[terminalKey{phase: string(phase), reason: reason}]++
}

func (d *roundMetricDelta) admissionRejection(reason string) {
	if d.admissionRejections == nil {
		d.admissionRejections = map[string]int{}
	}
	d.admissionRejections[reason]++
}

func (d *roundMetricDelta) apply(r *TrainTaskReconciler, task *trainingv1alpha1.TrainTask) {
	for reason, n := range d.roundTerminations {
		metrics.RoundTerminationsTotal.WithLabelValues(reason).Add(float64(n))
	}
	for key, n := range d.taskTerminal {
		metrics.TaskTerminalTotal.WithLabelValues(key.phase, key.reason).Add(float64(n))
	}
	for reason, n := range d.admissionRejections {
		metrics.AdmissionRejectionsTotal.WithLabelValues(reason).Add(float64(n))
	}
	for _, obs := range d.queueWaits {
		metrics.ObserveQueueWait(obs.queue, obs.seconds)
	}
	for _, obs := range d.startups {
		metrics.ObserveStartup(obs.gpuType, obs.seconds)
	}
	for _, obs := range d.preflightDurations {
		metrics.ObservePreflight(obs.gpuType, obs.seconds)
	}
	for key, n := range d.preflightResults {
		for range n {
			metrics.RecordPreflightResult(key.result, key.class)
		}
	}
	for _, ev := range d.events {
		r.event(task, ev.related, ev.annotations, ev.eventType, ev.reason, ev.message)
	}
	clear(d.roundTerminations)
	clear(d.taskTerminal)
	clear(d.admissionRejections)
	clear(d.preflightResults)
	d.events = nil
	d.queueWaits = nil
	d.startups = nil
	d.preflightDurations = nil
}

func (d *roundMetricDelta) applyTransientEvents(r *TrainTaskReconciler, task *trainingv1alpha1.TrainTask) {
	for _, ev := range d.transientEvents {
		r.event(task, ev.related, ev.annotations, ev.eventType, ev.reason, ev.message)
	}
	d.transientEvents = nil
}

func (r *TrainTaskReconciler) runDeferredDeletes(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	delta *roundMetricDelta,
) error {
	var firstErr error
	for _, round := range delta.deletions {
		if err := r.deleteRound(ctx, task, round); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	delta.deletions = nil
	if delta.deleteStaleJobSets {
		keep := delta.keepJobSetName
		delta.deleteStaleJobSets = false
		delta.keepJobSetName = ""
		if err := r.deleteOwnedJobSetsExcept(ctx, task, keep); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if delta.cleanupNetwork {
		delta.cleanupNetwork = false
		if err := r.cleanupTaskNetworkResources(ctx, task); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if delta.deleteTask {
		delta.deleteTask = false
		if err := client.IgnoreNotFound(r.Delete(ctx, task)); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (r *TrainTaskReconciler) setCondition(
	task *trainingv1alpha1.TrainTask,
	condType string,
	status metav1.ConditionStatus,
	reason, message string,
) {
	meta.SetStatusCondition(&task.Status.Conditions, metav1.Condition{
		Type:               condType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: task.Generation,
		LastTransitionTime: metav1.NewTime(r.now()),
	})
}

func (r *TrainTaskReconciler) event(
	task *trainingv1alpha1.TrainTask,
	related runtime.Object,
	annotations map[string]string,
	eventType, reason, message string,
) {
	if r.Recorder == nil {
		return
	}
	if len(annotations) > 0 {
		r.Recorder.AnnotatedEventf(task, related, annotations, eventType, reason, reason, "%s", message)
		return
	}
	r.Recorder.Eventf(task, related, eventType, reason, reason, "%s", message)
}
