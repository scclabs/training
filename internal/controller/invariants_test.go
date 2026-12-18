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
	"testing"

	"k8s.io/client-go/tools/events"

	"github.com/scclabs/training/internal/render"
)

func TestDecoupledFaultSinkOptionalStillEmitsStandardEvent(t *testing.T) {
	tk := task("decoupled", 1, 0)
	rec := events.NewFakeRecorder(8)
	r := &TrainTaskReconciler{
		Recorder:  rec,
		FaultSink: nil, // optional external adapter disabled
	}
	delta := &roundMetricDelta{}
	r.reportSuspectedNode(tk, render.Round{RunID: 1, Round: 1}, "gn-1", "training", "XidError", "Xid 79", delta)
	delta.apply(context.Background(), r, tk)

	evts := drainEvents(rec)
	if countEvents(evts, "SuspectedNodeFault") != 1 {
		t.Fatalf("expected 1 standard SuspectedNodeFault event with nil FaultSink, got %v", evts)
	}
}
