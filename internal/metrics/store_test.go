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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func TestIncrementalMetricsStore(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	st := NewStore(true)
	st.Now = func() time.Time { return now }

	segStart := metav1.NewTime(now.Add(-10 * time.Second))
	t1 := &trainingv1alpha1.TrainTask{
		Name:      "t1",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Workers:   2,
			RunID:     1,
			Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: 8},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:            trainingv1alpha1.PhaseRunning,
			GPUType:          "H100",
			ExcludedNodes:    []string{"n1"},
			SegmentStartedAt: &segStart,
			Segments:         []trainingv1alpha1.RunSegment{{RunID: 1, Round: 1, Workers: 2, GPUsPerWorker: 8}},
		},
	}
	st.Upsert(t1)

	ch := make(chan prometheus.Metric, 64)
	st.Collect(ch)
	close(ch)
	// Per-task series disabled -> O(namespaces) metric count (small constant).
	if len(ch) > 15 {
		t.Fatalf("expected O(namespaces) metrics when per-task disabled, got %d", len(ch))
	}
	if st.activeGPUs != 16 || st.excludedNodes != 1 {
		t.Fatalf("expected activeGPUs=16 excludedNodes=1, got %v / %v", st.activeGPUs, st.excludedNodes)
	}

	st.Delete("ml", "t1")
	if st.activeGPUs != 0 || st.excludedNodes != 0 {
		t.Fatalf("expected zeroed counters after delete, got %v / %v", st.activeGPUs, st.excludedNodes)
	}
}

func BenchmarkMetricsStore10000Tasks(b *testing.B) {
	st := NewStore(true)
	for i := range 10000 {
		st.Upsert(&trainingv1alpha1.TrainTask{
			Name:      fmt.Sprintf("task-%05d", i),
			Namespace: fmt.Sprintf("ns-%02d", i%10),
			Spec: trainingv1alpha1.TrainTaskSpec{
				Workers:   1,
				RunID:     1,
				Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: 8},
			},
			Status: trainingv1alpha1.TrainTaskStatus{
				Phase:             trainingv1alpha1.PhaseSucceeded,
				MeteredSeconds:    3600,
				MeteredGPUSeconds: 28800,
			},
		})
	}
	ch := make(chan prometheus.Metric, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		st.Collect(ch)
		for len(ch) > 0 {
			<-ch
		}
	}
}
