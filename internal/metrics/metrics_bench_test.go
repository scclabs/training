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

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

func BenchmarkStoreCollectAggregateOnly(b *testing.B) {
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	oldDone := metav1.NewTime(now.Add(-2 * time.Hour))
	segStart := metav1.NewTime(now.Add(-time.Minute))

	for _, n := range []int{100, 10000, 100000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			st := NewStore(true)
			st.Now = func() time.Time { return now }
			for i := range n {
				tk := &trainjobv1alpha1.TrainTask{
					Spec: trainjobv1alpha1.TrainTaskSpec{Workers: 2, RunID: 1},
				}
				tk.Name = fmt.Sprintf("task-%06d", i)
				tk.Namespace = fmt.Sprintf("ns-%d", i%10)
				if i < 50 {
					tk.Status = trainjobv1alpha1.TrainTaskStatus{
						Phase:            trainjobv1alpha1.PhaseRunning,
						RunID:            1,
						SegmentStartedAt: &segStart,
						Segments: []trainjobv1alpha1.RunSegment{{
							RunID: 1, Round: 1, StartedAt: &segStart, Workers: 2, GPUsPerWorker: 8,
						}},
					}
				} else {
					tk.Status = trainjobv1alpha1.TrainTaskStatus{
						Phase:             trainjobv1alpha1.PhaseSucceeded,
						RunID:             1,
						CompletionTime:    &oldDone,
						MeteredSeconds:    300,
						MeteredGPUSeconds: 4800,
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
