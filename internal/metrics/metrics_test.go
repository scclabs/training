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
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

const (
	testMetricsNS  = "ns-a"
	testRoleWorker = "worker"
)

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

func TestStoreHeterogeneousMultiRoleActiveGPUsByNamespace(t *testing.T) {
	hetero := &trainingv1alpha1.TrainTask{
		Name: "rlhf-1", Namespace: testMetricsNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			RunID: 1,
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: "actor", Replicas: 2},
				{Name: "rollout", Replicas: 4},
				{Name: "sandbox", Replicas: 8},
			},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:             trainingv1alpha1.PhaseRunning,
			RunID:             1,
			ResolvedTotalGPUs: 32,
			ExcludedNodes:     []string{"bad-1"},
			Roles: []trainingv1alpha1.RoleStatus{
				{Name: "actor", Replicas: 2, GPUs: 8, GPUType: "H800"},
				{Name: "rollout", Replicas: 4, GPUs: 4, GPUType: "L40S"},
				{Name: "sandbox", Replicas: 8, GPUs: 0},
			},
		},
	}
	failed := &trainingv1alpha1.TrainTask{
		Name: "fail-1", Namespace: testMetricsNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			RunID: 1,
			Roles: []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 1}},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:         trainingv1alpha1.PhaseFailed,
			RunID:         1,
			ExcludedNodes: []string{"bad-2"},
		},
	}

	st := NewStore()
	st.Upsert(hetero)
	st.Upsert(failed)
	got := gatherMetrics(t, st)

	if got["training_active_gpus"] != 32 {
		t.Fatalf("active_gpus = %v, want 32", got["training_active_gpus"])
	}
	if got["training_active_gpus_by_namespace|gpu_type=H800|namespace=ns-a"] != 16 {
		t.Fatalf("H800 bucket = %v, want 16", got["training_active_gpus_by_namespace|gpu_type=H800|namespace=ns-a"])
	}
	if got["training_active_gpus_by_namespace|gpu_type=L40S|namespace=ns-a"] != 16 {
		t.Fatalf("L40S bucket = %v, want 16", got["training_active_gpus_by_namespace|gpu_type=L40S|namespace=ns-a"])
	}
	if got["training_excluded_nodes"] != 1 {
		t.Fatalf("excluded_nodes = %v, want 1 (only non-terminal)", got["training_excluded_nodes"])
	}
	if StartupGPUTypeLabel(hetero) != "mixed" {
		t.Fatalf("StartupGPUTypeLabel(hetero) = %q, want mixed", StartupGPUTypeLabel(hetero))
	}
	if StartupGPUTypeLabel(failed) != "cpu" {
		t.Fatalf("StartupGPUTypeLabel(cpu) = %q, want cpu", StartupGPUTypeLabel(failed))
	}
}

func TestStoreHALeaderGateCardinalityCapAndCustomGPU(t *testing.T) {
	st := NewStore("huawei.com/Ascend910")
	tk := &trainingv1alpha1.TrainTask{
		Name: "ascend-job", Namespace: testMetricsNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			RunID: 1,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      testRoleWorker,
				Replicas:  2,
				Resources: corev1.ResourceList{"huawei.com/Ascend910": resource.MustParse("8")},
			}},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase: trainingv1alpha1.PhaseRunning,
			RunID: 1,
		},
	}
	st.Upsert(tk)
	if got := StartupGPUTypeLabel(tk, "huawei.com/Ascend910"); got != "unknown" {
		t.Fatalf("StartupGPUTypeLabel with custom GPU = %q, want unknown (not cpu)", got)
	}

	// Standby HA replica emits zero cluster-wide gauges.
	st.SetLeader(false)
	if got := gatherMetrics(t, st); len(got) != 0 {
		t.Fatalf("non-leader Collect should emit 0 metrics, got %v", got)
	}

	// Elected leader resumes emitting exact gauges.
	st.SetLeader(true)
	got := gatherMetrics(t, st)
	if got["training_active_gpus"] != 16 {
		t.Fatalf("leader training_active_gpus = %v, want 16", got["training_active_gpus"])
	}

	// Transition Running -> Succeeded -> Running exercises activeTasks <-> terminalTasks cleanly.
	tkTerm := tk.DeepCopy()
	tkTerm.Status.Phase = trainingv1alpha1.PhaseSucceeded
	st.Upsert(tkTerm)
	st.Upsert(tkTerm) // no-op terminal fast path
	got = gatherMetrics(t, st)
	if got["training_active_gpus"] != 0 || got["training_tasks|phase=Succeeded"] != 1 {
		t.Fatalf("after terminal transition: %v", got)
	}

	// Bounded label set caps distinct values at 64 and collapses overflow to "other".
	bs := newBoundedLabelSet(4, "unknown", "other")
	for i := range 10 {
		v := bs.sanitize(fmt.Sprintf("gpu-model-%d", i))
		if i >= 2 && v != otherLabel {
			t.Fatalf("expected overflow label %d to collapse to %q, got %q", i, otherLabel, v)
		}
	}
}

func TestNilStoreCollectSafeAndRoleOverridesInheritSpecGPU(t *testing.T) {
	// Typed nil *Store must never panic when Collect is called.
	var nilStore *Store
	ch := make(chan prometheus.Metric, 4)
	nilStore.Collect(ch)
	if len(ch) != 0 {
		t.Fatalf("nil Store.Collect emitted %d metrics, want 0", len(ch))
	}

	// Role overriding only cpu/memory must still inherit GPU count from spec.resources.
	tk := &trainingv1alpha1.TrainTask{
		Name: "inherit-gpu", Namespace: testMetricsNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			RunID: 1,
			Resources: corev1.ResourceList{
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("4"),
			},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      testRoleWorker,
				Replicas:  2,
				Resources: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("32Gi")},
			}},
		},
		Status: trainingv1alpha1.TrainTaskStatus{Phase: trainingv1alpha1.PhaseRunning, RunID: 1},
	}
	if got := taskActiveGPUs(tk, []string{"nvidia.com/gpu"}); got != 8 {
		t.Fatalf("taskActiveGPUs = %d, want 8", got)
	}
	if lbl := StartupGPUTypeLabel(tk, "nvidia.com/gpu"); lbl != unknownLabel {
		t.Fatalf("StartupGPUTypeLabel = %q, want unknown (not cpu)", lbl)
	}
}
