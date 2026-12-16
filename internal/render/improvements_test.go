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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func TestRenderEphemeralStorageImagePullPolicyPodAnnotations(t *testing.T) {
	task := &trainingv1alpha1.TrainTask{
		Name:      "pod-opts",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           "pytorch/pytorch:2.4.0",
			ImagePullPolicy: corev1.PullAlways,
			Command:         []string{"python train.py"},
			Workers:         1,
			Resources: trainingv1alpha1.WorkerResources{
				GPUsPerWorker:    1,
				CPU:              "4",
				Memory:           "16Gi",
				EphemeralStorage: "50Gi",
			},
			PodAnnotations: map[string]string{
				"prometheus.io/scrape":         "true",
				"kueue.x-k8s.io/spoof":         "ignored",
				"training.scclabs.dev/spoofed": "ignored",
			},
		},
	}

	rt := TrainingRuntime(task, Round{RunID: 1, Round: 1, Flavor: &FlavorShape{EphemeralStorage: "20Gi"}}, Options{})
	podTmpl := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template
	c := podTmpl.Spec.Containers[0]

	if c.ImagePullPolicy != corev1.PullAlways {
		t.Fatalf("ImagePullPolicy = %q, want Always", c.ImagePullPolicy)
	}
	wantEph := resource.MustParse("50Gi")
	if got := c.Resources.Limits[corev1.ResourceEphemeralStorage]; got.Cmp(wantEph) != 0 {
		t.Fatalf("ephemeral-storage limit = %s, want 50Gi (explicit spec overrides flavor)", got.String())
	}
	if podTmpl.Annotations["prometheus.io/scrape"] != "true" {
		t.Fatalf("missing custom podAnnotation: %+v", podTmpl.Annotations)
	}
	if _, exists := podTmpl.Annotations["kueue.x-k8s.io/spoof"]; exists {
		t.Fatal("reserved kueue.x-k8s.io/ annotation must be stripped")
	}
	if _, exists := podTmpl.Annotations["training.scclabs.dev/spoofed"]; exists {
		t.Fatal("reserved training.scclabs.dev/ annotation must be stripped")
	}
}

func TestRenderDatasetMountVolumeAttributes(t *testing.T) {
	task := &trainingv1alpha1.TrainTask{
		Name:      "ds-attrs",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "busybox:1.36",
			Command: []string{"ls /datasets/corpus"},
			Workers: 1,
			DatasetMounts: []trainingv1alpha1.DatasetMountSpec{{
				Name: "corpus",
				URI:  "s3://attrs-bucket/v1",
				VolumeAttributes: map[string]string{
					"bucketName": "attrs-bucket",
					"region":     "us-west-2",
				},
			}},
		},
	}

	pod := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{DatasetCSIDriver: "csi.custom.example"})
	var found bool
	for _, v := range pod.Volumes {
		if v.CSI != nil && v.CSI.Driver == "csi.custom.example" {
			found = true
			if v.CSI.VolumeAttributes["bucketName"] != "attrs-bucket" || v.CSI.VolumeAttributes["region"] != "us-west-2" {
				t.Fatalf("custom volumeAttributes missing: %+v", v.CSI.VolumeAttributes)
			}
			if v.CSI.VolumeAttributes["uri"] != "s3://attrs-bucket/v1" {
				t.Fatalf("default uri attribute missing: %+v", v.CSI.VolumeAttributes)
			}
		}
	}
	if !found {
		t.Fatal("expected CSI volume with driver csi.custom.example")
	}
}

func TestRenderDebugRetainCommandSignalForwarding(t *testing.T) {
	cmd := debugRetainCommand("python train.py", 300)
	if len(cmd) != 4 {
		t.Fatalf("unexpected debugRetainCommand len=%d: %v", len(cmd), cmd)
	}
	wrapper := cmd[2]
	if !strings.Contains(wrapper, `kill -TERM "$pid"`) || !strings.Contains(wrapper, `[ -z "$sig" ]`) {
		t.Fatalf("expected SIGTERM forwarding and non-hold on external termination in wrapper: %s", wrapper)
	}
}

func TestRenderStandaloneJobSet(t *testing.T) {
	task := &trainingv1alpha1.TrainTask{
		Name:      "standalone-js",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "busybox:1.36",
			Command: []string{"echo ok"},
			Workers: 2,
		},
	}
	js := JobSet(task, Round{RunID: 1, Round: 1}, Options{DefaultQueueName: "gpu-q"})
	if js.Labels[QueueNameLabel] != "gpu-q" {
		t.Fatalf("expected queue label gpu-q, got %+v", js.Labels)
	}
	if js.Spec.Suspend == nil || !*js.Spec.Suspend {
		t.Fatal("expected standalone JobSet to start suspended when queued")
	}
	if len(js.Spec.ReplicatedJobs) != 1 {
		t.Fatalf("expected 1 replicatedJob, got %d", len(js.Spec.ReplicatedJobs))
	}
	rj := js.Spec.ReplicatedJobs[0]
	if rj.Template.Spec.Completions == nil || *rj.Template.Spec.Completions != 2 {
		t.Fatalf("expected Indexed Job completions=2, got %+v", rj.Template.Spec.Completions)
	}
}
