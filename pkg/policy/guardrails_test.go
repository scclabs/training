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

package policy

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/scclabs/training/pkg/naming"
)

func TestValidatePodSpecGuardrails(t *testing.T) {
	opts := GuardrailOptions{
		RequireNonRoot:            true,
		AllowHostNetwork:          false,
		AllowCustomServiceAccount: false,
		DefaultServiceAccount:     "worker-sa",
		DeniedPriorityClasses:     []string{"system-cluster-critical"},
		AllowedRuntimeClasses:     []string{"nvidia"},
		AllowedSchedulers:         []string{"volcano"},
	}

	validPod := &corev1.PodSpec{
		SchedulerName:      "volcano",
		RuntimeClassName:   new("nvidia"),
		ServiceAccountName: "worker-sa",
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot: new(true),
			RunAsUser:    new(int64(1000)),
		},
		InitContainers: []corev1.Container{{
			Name: naming.ReservedContainerBootstrap,
			VolumeMounts: []corev1.VolumeMount{{
				Name:      naming.RuntimeVolumeName,
				MountPath: naming.PlatformRuntimePath,
			}},
		}},
		Containers: []corev1.Container{{
			Name:  "trainer",
			Image: "pytorch/pytorch:latest",
			VolumeMounts: []corev1.VolumeMount{
				{Name: "dshm", MountPath: "/dev/shm"},
				{Name: "data", MountPath: "/data"},
			},
		}},
	}
	if errs := ValidatePodSpec(validPod, field.NewPath("spec"), opts); len(errs) != 0 {
		t.Fatalf("expected valid PodSpec to pass guardrails, got: %v", errs)
	}

	badPod := &corev1.PodSpec{
		HostNetwork:        true,
		HostPID:            true,
		HostIPC:            true,
		PriorityClassName:  "system-cluster-critical",
		RuntimeClassName:   new("gvisor"),
		SchedulerName:      "evil-sched",
		ServiceAccountName: "cluster-admin-sa",
		SecurityContext: &corev1.PodSecurityContext{
			RunAsUser: new(int64(0)),
		},
		Containers: []corev1.Container{{
			Name:  "trainer",
			Image: "pytorch/pytorch:latest",
			SecurityContext: &corev1.SecurityContext{
				Privileged: new(true),
			},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "host-proc", MountPath: "/proc/sys"},
				{Name: "fake-runtime", MountPath: "/var/run/training/override"},
			},
		}},
	}
	errs := ValidatePodSpec(badPod, field.NewPath("spec"), opts)
	errText := errs.ToAggregate().Error()
	for _, want := range []string{
		"hostNetwork",
		"hostPID",
		"hostIPC",
		"priorityClassName",
		"runtimeClassName",
		"schedulerName",
		"serviceAccountName",
		"runAsUser=0",
		"runAsNonRoot=true",
		"privileged",
		"/proc/sys",
		"/var/run/training/override",
	} {
		if !strings.Contains(errText, want) {
			t.Errorf("expected guardrail error containing %q, got: %s", want, errText)
		}
	}
}

func TestValidatePodSpecBlocksHardenedBypassVectors(t *testing.T) {
	opts := GuardrailOptions{
		RequireNonRoot:            true,
		AllowHostNetwork:          false,
		AllowPrivileged:           false,
		AllowHostPath:             false,
		AllowCustomServiceAccount: false,
	}

	bypassPod := &corev1.PodSpec{
		DeprecatedServiceAccount: "evil-deprecated-sa",
		Volumes: []corev1.Volume{
			{Name: "host-root", HostPath: &corev1.HostPathVolumeSource{Path: "/"}},
			{Name: naming.RuntimeVolumeName, HostPath: &corev1.HostPathVolumeSource{Path: "/tmp"}},
			{Name: "bad-shm", HostPath: &corev1.HostPathVolumeSource{Path: "/dev/shm"}},
		},
		Containers: []corev1.Container{{
			// Attempting to bypass RequireNonRoot using reserved operator container name.
			Name:  naming.ReservedContainerBootstrap,
			Image: "busybox",
			SecurityContext: &corev1.SecurityContext{
				RunAsUser: new(int64(0)),
				ProcMount: new(corev1.UnmaskedProcMount),
				Capabilities: &corev1.Capabilities{
					Add: []corev1.Capability{"SYS_ADMIN", "IPC_LOCK"},
				},
			},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "host-root", MountPath: "/dev"},
				{Name: naming.RuntimeVolumeName, MountPath: naming.PlatformRuntimePath},
				{Name: "bad-shm", MountPath: naming.PlatformShmPath},
			},
		}},
	}
	errs := ValidatePodSpec(bypassPod, field.NewPath("spec"), opts)
	errText := errs.ToAggregate().Error()
	for _, want := range []string{
		"serviceAccount",
		"hostPath",
		"runAsUser=0",
		"runAsNonRoot=true",
		"unmasked procMount",
		`capability "SYS_ADMIN"`,
		`"/dev"`,
		`"/var/run/training"`,
		`"/dev/shm"`,
	} {
		if !strings.Contains(errText, want) {
			t.Errorf("expected bypass vector error containing %q, got: %s", want, errText)
		}
	}
	if strings.Contains(errText, `"IPC_LOCK"`) {
		t.Errorf("IPC_LOCK should remain allowed for RDMA workloads, got: %s", errText)
	}
}
