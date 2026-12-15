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
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

func TestValidateNewFieldsAndImmutability(t *testing.T) {
	base := &trainjobv1alpha1.TrainTask{
		Name:      "val-new",
		Namespace: "ml",
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:           "pytorch/pytorch:2.4.0",
			ImagePullPolicy: corev1.PullIfNotPresent,
			Command:         []string{"python train.py"},
			Workers:         1,
			RunID:           1,
			Resources: trainjobv1alpha1.WorkerResources{
				CPU:              "4",
				Memory:           "16Gi",
				EphemeralStorage: "100Gi",
			},
			PodAnnotations: map[string]string{
				"prometheus.io/scrape": "true",
			},
			DatasetMounts: []trainjobv1alpha1.DatasetMountSpec{{
				Name:             "ds1",
				URI:              "s3://bucket/path",
				VolumeAttributes: map[string]string{"bucketName": "bucket"},
			}},
		},
	}
	opts := Options{
		AllowedDatasetSchemes:   []string{"s3"},
		RequireDatasetCSIDriver: true,
		DatasetCSIDriver:        "s3.csi.aws.com",
	}

	if errs := ValidateTrainTaskCreate(base, opts); len(errs) != 0 {
		t.Fatalf("expected valid spec, got %v", errs)
	}

	// Bad ephemeralStorage.
	badEph := base.DeepCopy()
	badEph.Spec.Resources.EphemeralStorage = "-5Gi"
	if errs := ValidateTrainTaskSpec(&badEph.Spec, field.NewPath("spec"), opts); len(errs) == 0 {
		t.Fatal("expected error for negative ephemeralStorage")
	}

	// Bad imagePullPolicy.
	badPull := base.DeepCopy()
	badPull.Spec.ImagePullPolicy = corev1.PullPolicy("Invalid")
	if errs := ValidateTrainTaskSpec(&badPull.Spec, field.NewPath("spec"), opts); len(errs) == 0 {
		t.Fatal("expected error for invalid imagePullPolicy")
	}

	// Reserved podAnnotations prefix rejected.
	badAnn := base.DeepCopy()
	badAnn.Spec.PodAnnotations = map[string]string{"kueue.x-k8s.io/foo": "bar"}
	if errs := ValidateTrainTaskSpec(&badAnn.Spec, field.NewPath("spec"), opts); len(errs) == 0 {
		t.Fatal("expected error for reserved kueue.x-k8s.io/ podAnnotation")
	}

	// VolumeAttributes rejected on PVC datasetMount.
	badDS := base.DeepCopy()
	badDS.Spec.DatasetMounts = []trainjobv1alpha1.DatasetMountSpec{{
		Name:             "pvc-ds",
		ClaimName:        "my-pvc",
		VolumeAttributes: map[string]string{"a": "b"},
	}}
	if errs := ValidateTrainTaskSpec(&badDS.Spec, field.NewPath("spec"), opts); len(errs) == 0 {
		t.Fatal("expected error for volumeAttributes on claimName datasetMount")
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
}
