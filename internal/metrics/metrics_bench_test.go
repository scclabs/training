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

func BenchmarkStoreCollectAggregateOnly(b *testing.B) {
	for _, n := range []int{100, 10000, 100000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			st := NewStore()
			for i := range n {
				tk := &trainingv1alpha1.TrainTask{
					Spec: trainingv1alpha1.TrainTaskSpec{
						RunID: 1,
						Roles: []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 2}},
					},
				}
				tk.Name = fmt.Sprintf("task-%06d", i)
				tk.Namespace = fmt.Sprintf("ns-%d", i%10)
				if i < 50 {
					tk.Status = trainingv1alpha1.TrainTaskStatus{
						Phase:             trainingv1alpha1.PhaseRunning,
						RunID:             1,
						ResolvedTotalGPUs: 16,
					}
				} else {
					tk.Status = trainingv1alpha1.TrainTaskStatus{
						Phase:          trainingv1alpha1.PhaseSucceeded,
						RunID:          1,
						MeteredSeconds: 300,
					}
				}
				st.Upsert(tk)
			}

			ch := make(chan prometheus.Metric, 256)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				st.Collect(ch)
				for len(ch) > 0 {
					<-ch
				}
			}
		})
	}
}

func BenchmarkMetricsStoreUpsertNoop(b *testing.B) {
	st := NewStore()
	tk := &trainingv1alpha1.TrainTask{
		Spec: trainingv1alpha1.TrainTaskSpec{
			RunID: 1,
			Roles: []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 2}},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:             trainingv1alpha1.PhaseRunning,
			RunID:             1,
			ResolvedTotalGPUs: 16,
			Roles: []trainingv1alpha1.RoleStatus{
				{Name: testRoleWorker, Replicas: 2, GPUs: 8, GPUType: "H100"},
			},
			ExcludedNodes: []string{"gn-bad-1"},
		},
	}
	tk.Name = "steady-task"
	tk.Namespace = "ns-0"
	st.Upsert(tk)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		st.Upsert(tk)
	}
}
