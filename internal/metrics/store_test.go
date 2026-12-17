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

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func TestIncrementalMetricsStore(t *testing.T) {
	st := NewStore()

	t1 := &trainingv1alpha1.TrainTask{
		Name:      "t1",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Workers:   new(int32(2)),
			RunID:     1,
			Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(8))},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:         trainingv1alpha1.PhaseRunning,
			GPUType:       "H100",
			ExcludedNodes: []string{"n1"},
		},
	}
	st.Upsert(t1)

	ch := make(chan prometheus.Metric, 64)
	st.Collect(ch)
	close(ch)
	if len(ch) > 15 {
		t.Fatalf("expected O(namespaces) metrics, got %d", len(ch))
	}
	if st.activeGPUs != 16 || st.excludedNodes != 1 {
		t.Fatalf("expected activeGPUs=16 excludedNodes=1, got %v / %v", st.activeGPUs, st.excludedNodes)
	}

	st.Delete("ml", "t1")
	if st.activeGPUs != 0 || st.excludedNodes != 0 {
		t.Fatalf("expected zeroed counters after delete, got %v / %v", st.activeGPUs, st.excludedNodes)
	}
}

func TestStoreExcludedNodesDeduplicatesAcrossTasks(t *testing.T) {
	const badNode = "gn-bad"
	st := NewStore()
	makeTask := func(name string, excluded []string) *trainingv1alpha1.TrainTask {
		return &trainingv1alpha1.TrainTask{
			Name:      name,
			Namespace: "ml",
			Spec:      trainingv1alpha1.TrainTaskSpec{Workers: new(int32(1)), RunID: 1},
			Status:    trainingv1alpha1.TrainTaskStatus{Phase: trainingv1alpha1.PhaseRunning, ExcludedNodes: excluded},
		}
	}

	st.Upsert(makeTask("t1", []string{badNode, badNode, "gn-2"}))
	if st.excludedNodes != 2 {
		t.Fatalf("excludedNodes = %d, want 2", st.excludedNodes)
	}
	// Second task excluding the same bad node must NOT double-count.
	st.Upsert(makeTask("t2", []string{badNode}))
	if st.excludedNodes != 2 {
		t.Fatalf("excludedNodes after shared bad node = %d, want 2", st.excludedNodes)
	}
	// Deleting t1 releases gn-2 while gn-bad remains excluded by t2.
	st.Delete("ml", "t1")
	if st.excludedNodes != 1 {
		t.Fatalf("excludedNodes after deleting t1 = %d, want 1", st.excludedNodes)
	}
	// Deleting t2 drops excludedNodes to 0.
	st.Delete("ml", "t2")
	if st.excludedNodes != 0 {
		t.Fatalf("excludedNodes after deleting t2 = %d, want 0", st.excludedNodes)
	}
}

func BenchmarkMetricsStore10000Tasks(b *testing.B) {
	st := NewStore()
	for i := range 10000 {
		st.Upsert(&trainingv1alpha1.TrainTask{
			Name:      fmt.Sprintf("task-%05d", i),
			Namespace: fmt.Sprintf("ns-%02d", i%10),
			Spec: trainingv1alpha1.TrainTaskSpec{
				Workers:   new(int32(1)),
				RunID:     1,
				Resources: trainingv1alpha1.WorkerResources{GPUsPerWorker: new(int32(8))},
			},
			Status: trainingv1alpha1.TrainTaskStatus{
				Phase:          trainingv1alpha1.PhaseSucceeded,
				MeteredSeconds: 3600,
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
