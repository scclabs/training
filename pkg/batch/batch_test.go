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

package batch

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

func TestExpandMembersPreservesTemplateDefaultsWhenOverrideNil(t *testing.T) {
	grp := &trainjobv1alpha1.TrainTaskGroup{
		Name:      "exp",
		Namespace: "demo",
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:   "busybox:1.36",
				Command: []string{"echo hi"},
				Workers: 2,
				Resources: trainjobv1alpha1.WorkerResources{
					GPUsPerWorker: 0,
					CPU:           "4",
					Memory:        "8Gi",
				},
				FaultTolerance: trainjobv1alpha1.FaultTolerance{
					AutoRestart: false,
					MaxRestarts: 0,
				},
			},
			Members: []trainjobv1alpha1.TrainTaskGroupMember{
				{
					Name: "a",
					Spec: trainjobv1alpha1.TrainTaskSpecOverride{
						Env: []corev1.EnvVar{{Name: "LR", Value: "1e-4"}},
					},
				},
				{
					Name: "b",
					Spec: trainjobv1alpha1.TrainTaskSpecOverride{
						Workers: new(int32(4)),
						Resources: &trainjobv1alpha1.WorkerResourcesOverride{
							GPUsPerWorker: new(int32(8)),
						},
						FaultTolerance: &trainjobv1alpha1.FaultToleranceOverride{
							AutoRestart: new(true),
							MaxRestarts: new(int32(3)),
						},
					},
				},
			},
		},
	}

	got, err := ExpandGroup(grp)
	if err != nil {
		t.Fatalf("ExpandGroup: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2", len(got))
	}
	// Member A must inherit template's AutoRestart=false and GPUsPerWorker=0 without CRD default corruption!
	if got[0].Name != "exp-a" {
		t.Fatalf("member 0 name = %q", got[0].Name)
	}
	if got[0].Spec.FaultTolerance.AutoRestart {
		t.Fatalf("member 0 autoRestart = true, want false inherited from template")
	}
	if got[0].Spec.Resources.GPUsPerWorker != 0 || got[0].Spec.Workers != 2 {
		t.Fatalf("member 0 inherited shape corrupted: workers=%d gpus=%d",
			got[0].Spec.Workers, got[0].Spec.Resources.GPUsPerWorker)
	}
	// Member B overrides selectively.
	bSpec := got[1].Spec
	if bSpec.Workers != 4 || bSpec.Resources.GPUsPerWorker != 8 ||
		!bSpec.FaultTolerance.AutoRestart || bSpec.FaultTolerance.MaxRestarts != 3 {
		t.Fatalf("member 1 override not applied: %+v", bSpec)
	}
	if got[1].Spec.Resources.CPU != "4" || got[1].Spec.Resources.Memory != "8Gi" {
		t.Fatalf("member 1 lost inherited CPU/Memory: %+v", got[1].Spec.Resources)
	}
}

func TestExpandMembersRejectsDuplicatesAndEmpty(t *testing.T) {
	empty := &trainjobv1alpha1.TrainTaskGroup{Name: "g"}
	if _, err := ExpandGroup(empty); err == nil {
		t.Fatal("expected error for empty members")
	}
	dup := &trainjobv1alpha1.TrainTaskGroup{
		Name: "g",
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{Image: "img", Command: []string{"echo"}},
			Members:  []trainjobv1alpha1.TrainTaskGroupMember{{Name: "m1"}, {Name: "m1"}},
		},
	}
	if _, err := ExpandGroup(dup); err == nil {
		t.Fatal("expected error for duplicate member names")
	}
}
