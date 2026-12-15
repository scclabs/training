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

package v1alpha1

import (
	"context"
	"strings"
	"testing"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

func TestTrainTaskGroupWebhookUpdateWarnings(t *testing.T) {
	w := &TrainTaskGroupWebhook{}
	oldGrp := &trainjobv1alpha1.TrainTaskGroup{
		Name:      "sweep",
		Namespace: "ml",
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:   "ubuntu:24.04",
				Command: []string{"echo group"},
				Workers: 1,
			},
			Members: []trainjobv1alpha1.TrainTaskGroupMember{
				{Name: "m1"},
			},
		},
	}

	// Suspending or adding a member produces no warnings.
	noWarnGrp := oldGrp.DeepCopy()
	noWarnGrp.Spec.Suspend = true
	noWarnGrp.Spec.Members = append(noWarnGrp.Spec.Members, trainjobv1alpha1.TrainTaskGroupMember{Name: "m2"})
	warns, err := w.ValidateUpdate(context.Background(), oldGrp, noWarnGrp)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(warns) != 0 {
		t.Fatalf("expected zero warnings for suspend/new member, got %v", warns)
	}

	// Mutating template and an existing member emits warnings.
	mutGrp := oldGrp.DeepCopy()
	mutGrp.Spec.Template.Image = "ubuntu:24.10"
	newImg := "alpine:3.20"
	mutGrp.Spec.Members[0].Spec.Image = &newImg
	warns, err = w.ValidateUpdate(context.Background(), oldGrp, mutGrp)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(warns) != 2 {
		t.Fatalf("expected 2 warnings (template + member m1), got %v", warns)
	}
	if !strings.Contains(warns[0], "spec.template") || !strings.Contains(warns[1], "m1") {
		t.Fatalf("unexpected warning messages: %v", warns)
	}
}
