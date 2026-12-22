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
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

func TestNodeFailureRecoveryAppliesRecoveryPriorityClass(t *testing.T) {
	const recoveryClass = "training-recovering"

	tk := task("recover-prio", 2, 8)
	tk.Labels = map[string]string{render.QueueNameLabel: "gpu-queue"}
	tk.Status.Phase = trainingv1alpha1.PhaseRecovering
	tk.Status.Reason = trainingv1alpha1.ReasonNodeFailure

	r, c := newReconciler(t, tk)
	r.RecoveryPriorityClass = recoveryClass

	reconcileOnce(t, r, tk.Name)

	var js jobsetv1alpha2.JobSet
	jsName := render.JobSetName(tk, render.Round{RunID: 1, Round: 2})
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: tk.Namespace, Name: jsName}, &js); err != nil {
		t.Fatalf("get round-2 JobSet %s: %v", jsName, err)
	}
	if got := js.Labels[render.KueueWorkloadPriorityClassLabel]; got != recoveryClass {
		t.Fatalf("round-2 JobSet priority-class label = %q, want %q", got, recoveryClass)
	}

	// Non-NodeFailure recovery (e.g. ExitCode) must NOT get recovery priority class.
	tkExit := task("exit-prio", 2, 8)
	tkExit.Labels = map[string]string{render.QueueNameLabel: "gpu-queue"}
	tkExit.Status.Phase = trainingv1alpha1.PhaseRecovering
	tkExit.Status.Reason = trainingv1alpha1.ReasonExitCode

	r2, c2 := newReconciler(t, tkExit)
	r2.RecoveryPriorityClass = recoveryClass

	reconcileOnce(t, r2, tkExit.Name)

	var jsExit jobsetv1alpha2.JobSet
	jsExitName := render.JobSetName(tkExit, render.Round{RunID: 1, Round: 2})
	if err := c2.Get(t.Context(), client.ObjectKey{Namespace: tkExit.Namespace, Name: jsExitName}, &jsExit); err != nil {
		t.Fatalf("get exit round-2 JobSet %s: %v", jsExitName, err)
	}
	if got := jsExit.Labels[render.KueueWorkloadPriorityClassLabel]; got != "" {
		t.Fatalf("ExitCode round-2 JobSet unexpectedly received recovery priority class %q", got)
	}
}
