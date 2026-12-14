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

package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

const testMetricsNS = "ns-a"

func gatherMetrics(t *testing.T, col prometheus.Collector) map[string]float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(col)
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	got := map[string]float64{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			key := mf.GetName()
			for _, lp := range m.GetLabel() {
				key += "|" + lp.GetName() + "=" + lp.GetValue()
			}
			if m.GetGauge() != nil || mf.GetType() == dto.MetricType_GAUGE {
				got[key] = m.GetGauge().GetValue()
			}
		}
	}
	return got
}

func TestStoreEmitsExpectedGauges(t *testing.T) {
	running := &trainjobv1alpha1.TrainTask{
		Name: "run-1", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Workers:   2,
			Resources: trainjobv1alpha1.WorkerResources{GPUsPerWorker: 8},
			RunID:     1,
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:             trainjobv1alpha1.PhaseRunning,
			RunID:             1,
			ExcludedNodes:     []string{"bad-1"},
			MeteredSeconds:    60,
			MeteredGPUSeconds: 960,
		},
	}
	failed := &trainjobv1alpha1.TrainTask{
		Name: "fail-1", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{Workers: 1, RunID: 1},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:         trainjobv1alpha1.PhaseFailed,
			RunID:         1,
			ExcludedNodes: []string{"bad-2"},
		},
	}

	st := NewStore(false)
	st.Upsert(running)
	st.Upsert(failed)
	got := gatherMetrics(t, st)

	if got["trainjob_active_gpus"] != 16 {
		t.Fatalf("active_gpus = %v, want 16", got["trainjob_active_gpus"])
	}
	if got["trainjob_excluded_nodes"] != 1 {
		t.Fatalf("excluded_nodes = %v, want 1 (only non-terminal)", got["trainjob_excluded_nodes"])
	}
	if got["trainjob_tasks|phase=Running"] != 1 || got["trainjob_tasks|phase=Failed"] != 1 {
		t.Fatalf("unexpected phase counts: %+v", got)
	}
	if got["trainjob_task_metered_gpu_seconds|name=run-1|namespace=ns-a|run_id=1"] != 960 {
		t.Fatalf("metered gpu seconds = %v, want 960", got["trainjob_task_metered_gpu_seconds|name=run-1|namespace=ns-a|run_id=1"])
	}
}

func TestStoreUsesEffectiveStatusResourcesAndResolvedTotalGPUs(t *testing.T) {
	flavored := &trainjobv1alpha1.TrainTask{
		Name: "flavored-run", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Workers:         2,
			InstanceTypeRef: "gpu-5090-8x",
			Resources:       trainjobv1alpha1.WorkerResources{GPUsPerWorker: 1},
			RunID:           1,
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:     trainjobv1alpha1.PhaseRunning,
			RunID:     1,
			Resources: &trainjobv1alpha1.WorkerResources{GPUsPerWorker: 8, CPU: "125", Memory: "990Gi"},
		},
	}
	cpuOnly := &trainjobv1alpha1.TrainTask{
		Name: "cpu-run", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Workers:         4,
			InstanceTypeRef: "cpu-16c61g",
			Resources:       trainjobv1alpha1.WorkerResources{GPUsPerWorker: 1},
			RunID:           1,
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:     trainjobv1alpha1.PhaseRunning,
			RunID:     1,
			Resources: &trainjobv1alpha1.WorkerResources{GPUsPerWorker: 0, CPU: "16", Memory: "61Gi"},
		},
	}
	multiRole := &trainjobv1alpha1.TrainTask{
		Name: "hetero-run", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Workers:   1,
			Resources: trainjobv1alpha1.WorkerResources{GPUsPerWorker: 1},
			RunID:     1,
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:             trainjobv1alpha1.PhaseRunning,
			RunID:             1,
			ResolvedTotalGPUs: 12,
		},
	}

	st := NewStore(true)
	st.Upsert(flavored)
	st.Upsert(cpuOnly)
	st.Upsert(multiRole)
	got := gatherMetrics(t, st)
	if got["trainjob_active_gpus"] != 28 {
		t.Fatalf("active_gpus = %v, want 28 (2*8 + 4*0 + 12)", got["trainjob_active_gpus"])
	}
}

func TestStoreLiveOpenSegmentTerminalPruningAndShardFilter(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	segStart := metav1.NewTime(now.Add(-100 * time.Second))
	oldDone := metav1.NewTime(now.Add(-2 * time.Hour))
	recentDone := metav1.NewTime(now.Add(-10 * time.Minute))

	live := &trainjobv1alpha1.TrainTask{
		Name: "live-open", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{Workers: 2, RunID: 1},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:            trainjobv1alpha1.PhaseRunning,
			RunID:            1,
			SegmentStartedAt: &segStart,
			Segments: []trainjobv1alpha1.RunSegment{{
				RunID: 1, Round: 1, StartedAt: &segStart, Workers: 2, GPUsPerWorker: 4,
			}},
		},
	}
	expiredTerminal := &trainjobv1alpha1.TrainTask{
		Name: "old-done", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{Workers: 1, RunID: 1},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:             trainjobv1alpha1.PhaseSucceeded,
			RunID:             1,
			CompletionTime:    &oldDone,
			MeteredSeconds:    300,
			MeteredGPUSeconds: 300,
		},
	}
	freshTerminal := &trainjobv1alpha1.TrainTask{
		Name: "recent-done", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{Workers: 1, RunID: 1},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:             trainjobv1alpha1.PhaseSucceeded,
			RunID:             1,
			CompletionTime:    &recentDone,
			MeteredSeconds:    50,
			MeteredGPUSeconds: 200,
		},
	}
	otherShard := &trainjobv1alpha1.TrainTask{
		Name: "foreign-shard", Namespace: testMetricsNS,
		Spec:   trainjobv1alpha1.TrainTaskSpec{Workers: 8, Resources: trainjobv1alpha1.WorkerResources{GPUsPerWorker: 8}, RunID: 1},
		Status: trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseRunning, RunID: 1},
	}

	st := NewStore(false)
	st.Now = func() time.Time { return now }
	st.ShardFilter = func(_, name string) bool {
		return name != "foreign-shard"
	}
	st.Upsert(live)
	st.Upsert(expiredTerminal)
	st.Upsert(freshTerminal)
	st.Upsert(otherShard)

	got := gatherMetrics(t, st)
	if got["trainjob_task_metered_seconds|name=live-open|namespace=ns-a|run_id=1"] != 100 {
		t.Fatalf("live metered_seconds = %v, want 100", got["trainjob_task_metered_seconds|name=live-open|namespace=ns-a|run_id=1"])
	}
	if got["trainjob_task_metered_gpu_seconds|name=live-open|namespace=ns-a|run_id=1"] != 800 {
		t.Fatalf("live metered_gpu_seconds = %v, want 800", got["trainjob_task_metered_gpu_seconds|name=live-open|namespace=ns-a|run_id=1"])
	}
	if _, exists := got["trainjob_task_metered_gpu_seconds|name=old-done|namespace=ns-a|run_id=1"]; exists {
		t.Fatal("expired terminal task (>1h) should be pruned from per-task metered series")
	}
	if got["trainjob_task_metered_gpu_seconds|name=recent-done|namespace=ns-a|run_id=1"] != 200 {
		t.Fatalf("recent terminal metered_gpu_seconds = %v, want 200", got["trainjob_task_metered_gpu_seconds|name=recent-done|namespace=ns-a|run_id=1"])
	}
	if got["trainjob_namespace_metered_gpu_seconds|namespace=ns-a"] != 1300 {
		t.Fatalf("namespace_metered_gpu_seconds = %v, want 1300", got["trainjob_namespace_metered_gpu_seconds|namespace=ns-a"])
	}
	if got["trainjob_tasks|phase=Running"] != 1 {
		t.Fatalf("foreign shard task leaked into Running count: %v", got["trainjob_tasks|phase=Running"])
	}
}
