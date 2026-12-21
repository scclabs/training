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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/validation"
)

// F4 evidence: spec.envFrom and spec.volumes[].secret are validated by NAME FORMAT
// only (pkg/validation/spec.go:1132-1156, pkg/validation/mounts.go:155). No existence,
// no ownership, no label check. A task that names any Secret in its own namespace is
// accepted, and the renderer forwards the name verbatim; the kubelet then mounts the
// Secret into the pod without any pod-level RBAC on Secrets.
func TestTenantForeignSecretNameAcceptedAndRendered(t *testing.T) {
	const foreign = "neighbor-tenant-token" // not owned by this tenant, never verified

	task := baseTask(1, 0)
	task.Spec.EnvFrom = []corev1.EnvFromSource{{
		SecretRef: &corev1.SecretEnvSource{Name: foreign},
	}}
	task.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
		Name:      "neighbor",
		MountPath: "/etc/neighbor",
		Secret:    &corev1.SecretVolumeSource{SecretName: foreign},
	}}

	errs := validation.ValidateTrainTaskSpec(&task.Spec, field.NewPath("spec"), defaultInstallValidationOpts())
	if len(errs) != 0 {
		t.Fatalf("expected name-only validation to accept a foreign secret reference, got: %v", errs)
	}

	ps := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{})

	foundEnv := false
	for _, e := range ps.Containers[0].EnvFrom {
		if e.SecretRef != nil && e.SecretRef.Name == foreign {
			foundEnv = true
		}
	}
	if !foundEnv {
		t.Fatalf("foreign secret envFrom not rendered: %+v", ps.Containers[0].EnvFrom)
	}

	foundVol := false
	for i := range ps.Volumes {
		if ps.Volumes[i].Secret != nil && ps.Volumes[i].Secret.SecretName == foreign {
			foundVol = true
		}
	}
	if !foundVol {
		t.Fatalf("foreign secret volume not rendered: %+v", ps.Volumes)
	}
	t.Logf("validation accepted and rendering forwarded secret %q by name only", foreign)
}
