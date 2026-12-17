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

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func qtyPtr(s string) *resource.Quantity {
	q := resource.MustParse(s)
	return &q
}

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
	running := &trainingv1alpha1.TrainTask{
		Name: "run-1", Namespace: testMetricsNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Workers:   new(int32(2)),
			Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(8))},
			RunID:     1,
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:         trainingv1alpha1.PhaseRunning,
			RunID:         1,
			GPUType:       "H100",
			ExcludedNodes: []string{"bad-1"},
		},
	}
	failed := &trainingv1alpha1.TrainTask{
		Name: "fail-1", Namespace: testMetricsNS,
		Spec: trainingv1alpha1.TrainTaskSpec{Workers: new(int32(1)), RunID: 1},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:         trainingv1alpha1.PhaseFailed,
			RunID:         1,
			ExcludedNodes: []string{"bad-2"},
		},
	}

	st := NewStore()
	st.Upsert(running)
	st.Upsert(failed)
	got := gatherMetrics(t, st)

	if got["training_active_gpus"] != 16 {
		t.Fatalf("active_gpus = %v, want 16", got["training_active_gpus"])
	}
	if got["training_active_gpus_by_namespace|gpu_type=H100|namespace=ns-a"] != 16 {
		t.Fatalf("active_gpus_by_namespace = %v, want 16", got["training_active_gpus_by_namespace|gpu_type=H100|namespace=ns-a"])
	}
	if got["training_excluded_nodes"] != 1 {
		t.Fatalf("excluded_nodes = %v, want 1 (only non-terminal)", got["training_excluded_nodes"])
	}
	if got["training_tasks|phase=Running"] != 1 || got["training_tasks|phase=Failed"] != 1 {
		t.Fatalf("unexpected phase counts: %+v", got)
	}
}

func TestStoreUsesEffectiveStatusResourcesAndResolvedTotalGPUs(t *testing.T) {
	flavored := &trainingv1alpha1.TrainTask{
		Name: "flavored-run", Namespace: testMetricsNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Workers:         new(int32(2)),
			InstanceTypeRef: "gpu-5090-8x",
			Resources:       trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(1))},
			RunID:           1,
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:     trainingv1alpha1.PhaseRunning,
			RunID:     1,
			Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(8)), CPU: qtyPtr("125"), Memory: qtyPtr("990Gi")},
		},
	}
	cpuOnly := &trainingv1alpha1.TrainTask{
		Name: "cpu-run", Namespace: testMetricsNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Workers:         new(int32(4)),
			InstanceTypeRef: "cpu-16c61g",
			Resources:       trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(1))},
			RunID:           1,
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:     trainingv1alpha1.PhaseRunning,
			RunID:     1,
			Resources: &trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(0)), CPU: qtyPtr("16"), Memory: qtyPtr("61Gi")},
		},
	}
	multiRole := &trainingv1alpha1.TrainTask{
		Name: "hetero-run", Namespace: testMetricsNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Workers:   new(int32(1)),
			Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(1))},
			RunID:     1,
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:             trainingv1alpha1.PhaseRunning,
			RunID:             1,
			ResolvedTotalGPUs: 12,
		},
	}

	st := NewStore()
	st.Upsert(flavored)
	st.Upsert(cpuOnly)
	st.Upsert(multiRole)
	got := gatherMetrics(t, st)
	if got["training_active_gpus"] != 28 {
		t.Fatalf("active_gpus = %v, want 28 (2*8 + 4*0 + 12)", got["training_active_gpus"])
	}
}
