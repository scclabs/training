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

func TestDeepReviewGuardrailRegressions(t *testing.T) {
	const (
		containerName = "worker"
		containerImg  = "pytorch:2.5"
	)
	p := field.NewPath("spec")

	// 1. Case-insensitive capability normalization (cap_sys_admin, Cap_ALL, SETUID, MKNOD).
	capPod := &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:  containerName,
			Image: containerImg,
			SecurityContext: &corev1.SecurityContext{
				Capabilities: &corev1.Capabilities{
					Add: []corev1.Capability{"cap_sys_admin", "Cap_ALL", "cap_setuid", "mknod"},
				},
			},
		}},
	}
	capErrs := ValidatePodSpec(capPod, p, GuardrailOptions{}).ToAggregate().Error()
	for _, want := range []string{`"cap_sys_admin"`, `"Cap_ALL"`, `"cap_setuid"`, `"mknod"`} {
		if !strings.Contains(capErrs, want) {
			t.Errorf("expected capability %s to be denied, got: %s", want, capErrs)
		}
	}

	// 2. HostPort denied when !AllowHostNetwork, allowed when AllowHostNetwork=true.
	hpPod := &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:  containerName,
			Image: containerImg,
			Ports: []corev1.ContainerPort{{ContainerPort: 8080, HostPort: 8080}},
		}},
	}
	if errs := ValidatePodSpec(hpPod, p, GuardrailOptions{}); len(errs) == 0 {
		t.Fatal("expected hostPort to be denied when AllowHostNetwork is false")
	}
	if errs := ValidatePodSpec(hpPod, p, GuardrailOptions{AllowHostNetwork: true}); len(errs) != 0 {
		t.Fatalf("expected hostPort allowed when AllowHostNetwork is true, got: %v", errs)
	}

	// 3. Explicit AllowPrivilegeEscalation=true and SELinux spc_t denied when !AllowPrivileged.
	privPod := &corev1.PodSpec{
		SecurityContext: &corev1.PodSecurityContext{
			SELinuxOptions: &corev1.SELinuxOptions{Type: "spc_t"},
		},
		Containers: []corev1.Container{{
			Name:  containerName,
			Image: containerImg,
			SecurityContext: &corev1.SecurityContext{
				AllowPrivilegeEscalation: new(true),
			},
		}},
	}
	privErrs := ValidatePodSpec(privPod, p, GuardrailOptions{}).ToAggregate().Error()
	if !strings.Contains(privErrs, "allowPrivilegeEscalation") || !strings.Contains(privErrs, "spc_t") {
		t.Fatalf("expected allowPrivilegeEscalation and spc_t rejections, got: %s", privErrs)
	}

	// 4. Symmetric parent overlap (/var, /var/run) and runtime/ssh volume hijack blocked.
	mountPod := &corev1.PodSpec{
		Volumes: []corev1.Volume{
			{Name: "v1", EmptyDir: &corev1.EmptyDirVolumeSource{}},
			{Name: naming.RuntimeVolumeName, EmptyDir: &corev1.EmptyDirVolumeSource{}},
			{Name: naming.SSHKeyVolumeName, Secret: &corev1.SecretVolumeSource{SecretName: "k"}},
		},
		Containers: []corev1.Container{{
			Name:  containerName,
			Image: containerImg,
			VolumeMounts: []corev1.VolumeMount{
				{Name: "v1", MountPath: "/var/run"},
				{Name: naming.RuntimeVolumeName, MountPath: "/var/run/training/bin"},
				{Name: naming.SSHKeyVolumeName, MountPath: runtimeSSHKeysPath, ReadOnly: false},
			},
		}},
	}
	mountErrs := ValidatePodSpec(mountPod, p, GuardrailOptions{}).ToAggregate().Error()
	for _, want := range []string{"/var/run", "/var/run/training/bin", runtimeSSHKeysPath} {
		if !strings.Contains(mountErrs, want) {
			t.Errorf("expected mount rejection for %q, got: %s", want, mountErrs)
		}
	}

	// 5. EphemeralContainers, NFS/HugePages volumes, Unconfined Seccomp/AppArmor, Sysctls,
	// Bidirectional MountPropagation, and SETFCAP/NET_RAW capabilities are blocked.
	bidir := corev1.MountPropagationBidirectional
	hardenedPod := &corev1.PodSpec{
		SecurityContext: &corev1.PodSecurityContext{
			SeccompProfile:  &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined},
			AppArmorProfile: &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeUnconfined},
			Sysctls:         []corev1.Sysctl{{Name: "net.ipv4.ip_forward", Value: "1"}},
		},
		Volumes: []corev1.Volume{
			{Name: "nfs-vol", NFS: &corev1.NFSVolumeSource{Server: "10.0.0.1", Path: "/"}},
			{Name: "hp-vol", EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumHugePages}},
		},
		Containers: []corev1.Container{{
			Name:  containerName,
			Image: containerImg,
			SecurityContext: &corev1.SecurityContext{
				RunAsNonRoot: new(true),
				Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"SETFCAP", "NET_RAW"}},
			},
			VolumeMounts: []corev1.VolumeMount{{
				Name: "nfs-vol", MountPath: "/mnt/nfs", MountPropagation: &bidir,
			}},
		}},
		EphemeralContainers: []corev1.EphemeralContainer{{
			Name:  "debugger",
			Image: "busybox",
			SecurityContext: &corev1.SecurityContext{
				Privileged:   new(true),
				RunAsUser:    new(int64(0)),
				Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"SYS_PTRACE"}},
			},
		}},
	}
	hardErrs := ValidatePodSpec(hardenedPod, p, GuardrailOptions{RequireNonRoot: true}).ToAggregate().Error()
	for _, want := range []string{
		"Unconfined seccompProfile",
		"Unconfined appArmorProfile",
		"pod sysctls",
		"nfs volumes",
		"HugePages emptyDir",
		"Bidirectional mountPropagation",
		`capability "SETFCAP"`,
		`capability "NET_RAW"`,
		"ephemeralContainers[0].securityContext.privileged",
		"ephemeralContainers[0].securityContext.runAsUser",
		"ephemeralContainers[0].securityContext.runAsNonRoot",
		`capability "SYS_PTRACE"`,
	} {
		if !strings.Contains(hardErrs, want) {
			t.Errorf("expected hardened guardrail error %q, got: %s", want, hardErrs)
		}
	}
}
