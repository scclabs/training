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

package validation

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func resList(pairs ...string) corev1.ResourceList {
	out := make(corev1.ResourceList, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		out[corev1.ResourceName(pairs[i])] = resource.MustParse(pairs[i+1])
	}
	return out
}

func TestValidateNewFieldsAndImmutability(t *testing.T) {
	base := &trainingv1alpha1.TrainTask{
		Name:      "val-new",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           "pytorch/pytorch:2.4.0",
			ImagePullPolicy: corev1.PullIfNotPresent,
			Command:         []string{"python", "train.py"},
			RunID:           1,
			Resources:       resList("cpu", "4", "memory", "16Gi", "ephemeral-storage", "100Gi"),
			PodLabels:       map[string]string{testInstTypeLbl: "gpu-h800-8x"},
			PodAnnotations:  map[string]string{"prometheus.io/scrape": testValTrue},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     testRoleWorker,
				Replicas: 1,
			}},
			Volumes: []trainingv1alpha1.TrainTaskVolume{{
				Name:                  "data",
				MountPath:             testDataMount,
				ReadOnly:              true,
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "team-data"},
			}},
		},
	}
	opts := Options{}

	if errs := ValidateTrainTaskCreate(base, opts); len(errs) != 0 {
		t.Fatalf("expected valid spec, got %v", errs)
	}

	// Semantic quantity equality allowed within same runID ("4000m" == "4", "16384Mi" == "16Gi").
	semSame := base.DeepCopy()
	semSame.Spec.Resources = resList("cpu", "4000m", "memory", "16384Mi", "ephemeral-storage", "100Gi")
	if errs := ValidateTrainTaskUpdate(base, semSame, opts); len(errs) != 0 {
		t.Fatalf("expected semantically equal resources update allowed, got %v", errs)
	}

	badEph := base.DeepCopy()
	badEph.Spec.Resources = resList("ephemeral-storage", "-5Gi")
	if errs := ValidateTrainTaskSpec(&badEph.Spec, field.NewPath("spec"), opts); len(errs) == 0 {
		t.Fatal("expected error for negative ephemeral-storage")
	}

	badPull := base.DeepCopy()
	badPull.Spec.ImagePullPolicy = corev1.PullPolicy("Invalid")
	if errs := ValidateTrainTaskSpec(&badPull.Spec, field.NewPath("spec"), opts); len(errs) == 0 {
		t.Fatal("expected error for invalid imagePullPolicy")
	}

	badAnn := base.DeepCopy()
	badAnn.Spec.PodAnnotations = map[string]string{"kueue.x-k8s.io/foo": "bar"}
	if errs := ValidateTrainTaskSpec(&badAnn.Spec, field.NewPath("spec"), opts); len(errs) == 0 {
		t.Fatal("expected error for reserved kueue.x-k8s.io/ podAnnotation")
	}

	// Frozen within same runID.
	mutPull := base.DeepCopy()
	mutPull.Spec.ImagePullPolicy = corev1.PullAlways
	if errs := ValidateTrainTaskUpdate(base, mutPull, opts); len(errs) == 0 {
		t.Fatal("expected immutability error changing imagePullPolicy in same runID")
	}
	mutAnn := base.DeepCopy()
	mutAnn.Spec.PodAnnotations = map[string]string{"prometheus.io/scrape": "false"}
	if errs := ValidateTrainTaskUpdate(base, mutAnn, opts); len(errs) == 0 {
		t.Fatal("expected immutability error changing podAnnotations in same runID")
	}
	mutLbl := base.DeepCopy()
	mutLbl.Spec.PodLabels = map[string]string{testInstTypeLbl: "cpu-4c8g"}
	if errs := ValidateTrainTaskUpdate(base, mutLbl, opts); len(errs) == 0 {
		t.Fatal("expected immutability error changing podLabels in same runID")
	}
	mutVol := base.DeepCopy()
	mutVol.Spec.Volumes[0].MountPath = "/data2"
	if errs := ValidateTrainTaskUpdate(base, mutVol, opts); len(errs) == 0 {
		t.Fatal("expected immutability error changing volumes in same runID")
	}
}
