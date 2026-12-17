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

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func TestDecoupledIntegrationSwitches(t *testing.T) {
	r := &TrainTaskReconciler{}
	task := &trainingv1alpha1.TrainTask{
		Name: "decoupled", Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			InstanceTypeRef: "h100-8x",
			ModelMounts:     []trainingv1alpha1.ModelMountSpec{{ModelCache: "qwen"}},
		},
	}
	if _, err := r.resolveFlavor(context.Background(), task); err == nil {
		t.Fatalf("expected error when flavor resolver is nil")
	}
	if ok := r.resolveModelMounts(context.Background(), task, task.DeepCopy()); ok {
		t.Fatalf("expected modelMounts pending when model mount resolver is nil")
	}
}
