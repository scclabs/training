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
	"strings"
	"testing"

	"k8s.io/client-go/tools/events"

	"github.com/scclabs/training/internal/render"
)

func TestReportSuspectedNodeEmitsStandardEvent(t *testing.T) {
	tk := task("decoupled", 1, 0)
	rec := events.NewFakeRecorder(8)
	r := &TrainTaskReconciler{
		Recorder: rec,
	}
	delta := &roundMetricDelta{}
	r.reportSuspectedNode(tk, render.Round{RunID: 1, Round: 1}, "gn-1", "training", "XidError", "Xid 79", delta)
	delta.apply(r, tk)

	evts := drainEvents(rec)
	if countEvents(evts, testSuspectedNodeFaultReason) != 1 {
		t.Fatalf("expected 1 standard SuspectedNodeFault event, got %v", evts)
	}
}

// F3 fix: SuspectedNodeFault evidence comes from tenant-controlled container output,
// so the event carries tenant-pod provenance and the originating task identity.
func TestReportSuspectedNodeCarriesTenantProvenance(t *testing.T) {
	tk := task("decoupled", 1, 0)
	rec := &capturingRecorder{}
	r := &TrainTaskReconciler{Recorder: rec}
	delta := &roundMetricDelta{}
	r.reportSuspectedNode(tk, render.Round{RunID: 1, Round: 1}, "gn-1", "training", "XidError", "Xid 79", delta)
	delta.apply(r, tk)

	if len(rec.events) != 1 || rec.events[0].reason != testSuspectedNodeFaultReason {
		t.Fatalf("expected 1 SuspectedNodeFault event, got %+v", rec.events)
	}
	ev := rec.events[0]
	if ev.annotations[EvidenceSourceAnnotation] != EvidenceSourceTenantPod {
		t.Fatalf("missing tenant-pod provenance annotation: %+v", ev.annotations)
	}
	if !strings.Contains(ev.message, "task="+testNamespace+"/decoupled") {
		t.Fatalf("event message missing task identity: %q", ev.message)
	}
}
