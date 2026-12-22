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

package render

import (
	"testing"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func TestJobSetRecoveryPriorityClass(t *testing.T) {
	task := &trainingv1alpha1.TrainTask{
		Name:      "recover-task",
		Namespace: "ml",
		Labels: map[string]string{
			QueueNameLabel:                           "gpu-queue",
			"kueue.x-k8s.io/workload-priority-class": "normal-priority",
		},
		Annotations: map[string]string{
			"kueue.x-k8s.io/workload-priority-class": "normal-priority",
		},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "busybox:1.36",
			Command: []string{"true"},
			Roles:   []trainingv1alpha1.RoleSpec{{Name: "worker", Replicas: 2}},
		},
	}

	opts := Options{RecoveryPriorityClass: "training-recovering"}

	// Initial round (not recovering from NodeFailure): must not inject recovery priority class.
	js1 := JobSet(task, Round{RunID: 1, Round: 1, RecoveringFromNodeFailure: false}, opts)
	if got := js1.Labels[KueueWorkloadPriorityClassLabel]; got != "" {
		t.Fatalf("round 1 unexpectedly set recovery priority class %q", got)
	}

	// Recovery round after NodeFailure: must inject RecoveryPriorityClass and clear alias label/annotation.
	js2 := JobSet(task, Round{RunID: 1, Round: 2, RecoveringFromNodeFailure: true}, opts)
	if got := js2.Labels[KueueWorkloadPriorityClassLabel]; got != "training-recovering" {
		t.Fatalf("round 2 priority class = %q, want %q", got, "training-recovering")
	}
	if _, exists := js2.Labels["kueue.x-k8s.io/workload-priority-class"]; exists {
		t.Fatal("expected legacy workload-priority-class label cleared on recovery boost")
	}
	if _, exists := js2.Annotations["kueue.x-k8s.io/workload-priority-class"]; exists {
		t.Fatal("expected legacy workload-priority-class annotation cleared on recovery boost")
	}

	// Non-queued task must not receive Kueue priority class.
	noQueueTask := task.DeepCopy()
	noQueueTask.Labels = map[string]string{QueueNameLabel: NoQueue}
	js3 := JobSet(noQueueTask, Round{RunID: 1, Round: 2, RecoveringFromNodeFailure: true}, opts)
	if got := js3.Labels[KueueWorkloadPriorityClassLabel]; got != "" {
		t.Fatalf("non-queued task unexpectedly set priority class %q", got)
	}
}
