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
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const (
	proberTickInterval = 15 * time.Second
	proberWorkerCount  = 16
)

// TelemetryProber runs log-inactivity and batch GPU-idle polling off the
// Reconcile hot path, pushing GenericEvents only when a task transitions.
type TelemetryProber struct {
	Client       client.Reader
	LogReader    LogTimestampReader
	GPUReader    GPUUtilizationReader
	Events       chan<- event.GenericEvent
	ShardCount   int
	ShardID      int
	TickInterval time.Duration
	Now          func() time.Time

	tracker stallTracker
}

// Start implements manager.Runnable so controller-runtime manages graceful shutdown.
func (p *TelemetryProber) Start(ctx context.Context) error {
	interval := p.TickInterval
	if interval <= 0 {
		interval = proberTickInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			p.sweepOnce(ctx)
		}
	}
}

func (p *TelemetryProber) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func (p *TelemetryProber) sweepOnce(ctx context.Context) {
	if p.Client == nil {
		return
	}
	now := p.now()
	var tasks trainingv1alpha1.TrainTaskList
	if err := p.Client.List(ctx, &tasks); err != nil {
		log.FromContext(ctx).V(1).Info("TelemetryProber failed to list TrainTasks", "err", err)
		return
	}

	var candidates []*trainingv1alpha1.TrainTask
	needGPU := false
	for i := range tasks.Items {
		tk := &tasks.Items[i]
		if !OwnsShard(tk.Namespace, tk.Name, p.ShardCount, p.ShardID) {
			continue
		}
		cfg := tk.Spec.FaultTolerance.StallDetection
		if tk.Status.Phase != trainingv1alpha1.PhaseRunning || cfg == nil || !cfg.Enabled {
			p.tracker.delete(tk.Namespace + "/" + tk.Name)
			continue
		}
		candidates = append(candidates, tk)
		if minUtil, _ := effectiveGPUIdleThreshold(cfg); minUtil > 0 {
			needGPU = true
		}
	}
	if len(candidates) == 0 {
		return
	}

	var batchSnap *map[string]float64
	if needGPU {
		if batchReader, ok := p.GPUReader.(BatchGPUUtilizationReader); ok && !p.tracker.isNodeOpen(promCircuitKey, now) {
			snap, err := batchReader.BatchPodGPUUtilization(ctx)
			if err != nil {
				p.tracker.tripNode(promCircuitKey, now)
			} else if snap != nil {
				batchSnap = &snap
			}
		}
	}

	_ = runBounded(ctx, len(candidates), proberWorkerCount, func(ctx context.Context, idx int) error {
		tk := candidates[idx]
		p.probeTask(ctx, tk, now, batchSnap)
		return nil
	})
}

func (p *TelemetryProber) probeTask(
	ctx context.Context,
	tk *trainingv1alpha1.TrainTask,
	now time.Time,
	batchSnap *map[string]float64,
) {
	taskKey := tk.Namespace + "/" + tk.Name
	roundKey := fmt.Sprintf("%d-%d", tk.Spec.RunID, tk.Status.Round)
	prev, hadPrev := p.tracker.get(taskKey, roundKey)

	var podList corev1.PodList
	roundStr := strconv.Itoa(int(tk.Status.Round))
	if err := p.Client.List(ctx, &podList, client.InNamespace(tk.Namespace), client.MatchingLabels{
		taskLabel:  tk.Name,
		roundLabel: roundStr,
	}); err != nil || len(podList.Items) == 0 {
		return
	}

	wantRun := strconv.Itoa(int(tk.Spec.RunID))
	pods := make([]corev1.Pod, 0, len(podList.Items))
	for i := range podList.Items {
		pod := &podList.Items[i]
		if !pod.DeletionTimestamp.IsZero() || pod.Status.Phase != corev1.PodRunning {
			continue
		}
		if v, ok := pod.Labels[render.RunIDLabel]; ok && v != wantRun {
			continue
		}
		if pod.Labels[render.TrainerNodeLabel] == render.TrainerNodeValue || pod.Labels[render.RoleLabel] != "" {
			pods = append(pods, *pod)
		}
	}
	if len(pods) == 0 {
		return
	}

	entry := prev
	if !hadPrev {
		base := now
		if tk.Status.SegmentStartedAt != nil {
			base = tk.Status.SegmentStartedAt.Time
		}
		entry = stallProbeEntry{roundKey: roundKey, lastActive: base}
	}

	probeLogStallInto(ctx, &p.tracker, p.LogReader, tk, pods, now, &entry)
	probeGPUIdleInto(ctx, &p.tracker, p.GPUReader, batchSnap, tk, pods, now, &entry)
	p.tracker.set(taskKey, entry)

	shouldWake := (entry.logStalled && !prev.logStalled) ||
		(entry.gpuIdle && !prev.gpuIdle) ||
		(entry.gpuRecovered && !prev.gpuRecovered)
	if shouldWake && p.Events != nil {
		select {
		case p.Events <- event.GenericEvent{Object: tk.DeepCopy()}:
		default:
		}
	}
}

// Snapshot returns the latest asynchronous probe outcome in O(1) without blocking Reconcile.
func (p *TelemetryProber) Snapshot(task *trainingv1alpha1.TrainTask) stallOutcome {
	taskKey := task.Namespace + "/" + task.Name
	roundKey := fmt.Sprintf("%d-%d", task.Spec.RunID, task.Status.Round)
	entry, ok := p.tracker.get(taskKey, roundKey)
	if !ok {
		return stallOutcome{}
	}
	out := stallOutcome{gpuRecovered: entry.gpuRecovered}
	if entry.logStalled {
		out.detected = true
		out.reason = trainingv1alpha1.ReasonStallDetected
		out.summary = entry.logSummary
		return out
	}
	if entry.gpuIdle {
		out.detected = true
		out.reason = trainingv1alpha1.ReasonGPUIdleDetected
		out.summary = entry.gpuSummary
		return out
	}
	return out
}

// evaluateStall reads the O(1) async TelemetryProber snapshot when configured,
// or falls back to synchronous evaluation for direct unit-test injection.
func (r *TrainTaskReconciler) evaluateStall(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
	pods []corev1.Pod,
	now time.Time,
) stallOutcome {
	cfg := task.Spec.FaultTolerance.StallDetection
	if cfg == nil || !cfg.Enabled || len(pods) == 0 {
		return stallOutcome{}
	}
	if r.TelemetryProber != nil {
		return r.TelemetryProber.Snapshot(task)
	}

	taskKey := task.Namespace + "/" + task.Name
	roundKey := fmt.Sprintf("%d-%d", task.Spec.RunID, task.Status.Round)
	entry, hasEntry := r.stall.get(taskKey, roundKey)
	if !hasEntry {
		base := now
		if task.Status.SegmentStartedAt != nil {
			base = task.Status.SegmentStartedAt.Time
		}
		entry = stallProbeEntry{roundKey: roundKey, lastActive: base}
	}

	rqLog := probeLogStallInto(ctx, &r.stall, r.LogTimestampReader, task, pods, now, &entry)
	rqGPU := probeGPUIdleInto(ctx, &r.stall, r.GPUUtilizationReader, nil, task, pods, now, &entry)
	r.stall.set(taskKey, entry)

	out := stallOutcome{gpuRecovered: entry.gpuRecovered}
	if rqLog > 0 {
		out.requeueAfter = rqLog
	}
	if rqGPU > 0 && (out.requeueAfter == 0 || rqGPU < out.requeueAfter) {
		out.requeueAfter = rqGPU
	}

	if entry.logStalled {
		if cfg.Action != stallActionWarn {
			r.stall.delete(taskKey)
		}
		out.detected = true
		out.reason = trainingv1alpha1.ReasonStallDetected
		out.summary = entry.logSummary
		return out
	}
	if entry.gpuIdle {
		if cfg.Action != stallActionWarn {
			r.stall.delete(taskKey)
		}
		out.detected = true
		out.reason = trainingv1alpha1.ReasonGPUIdleDetected
		out.summary = entry.gpuSummary
		return out
	}
	return out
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
