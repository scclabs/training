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
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

// defaultInstallValidationOpts mirrors cmd/defaultManagerFlags() for a stock install:
// allowHostNetwork=false.
func defaultInstallValidationOpts() validation.Options {
	return validation.Options{
		AllowHostNetwork: false,
		GPUResourceNames: []string{"nvidia.com/gpu"},
	}
}

func rolePodTemplateLabels(js *jobsetv1alpha2.JobSet) map[string]string {
	return js.Spec.ReplicatedJobs[0].Template.Spec.Template.Labels
}

// F1 fix: a tenant-only TrainTask CR with spec.rdma=true must NOT get hostNetwork under
// default operator flags (DisallowHostNetwork == true); it only gets hostNetwork when the
// cluster explicitly opts in with --allow-host-network=true.
func TestTenantRDMADefaultFlagsDenyHostNetwork(t *testing.T) {
	task := baseTask(1, 0)
	task.Spec.RDMA = new(true)

	vopts := defaultInstallValidationOpts()
	if errs := validation.ValidateTrainTaskSpec(&task.Spec, field.NewPath("spec"), vopts); len(errs) != 0 {
		t.Fatalf("spec expected to pass default-install validation, got errors: %v", errs)
	}

	ps := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{DisallowHostNetwork: true})
	if ps.HostNetwork {
		t.Fatalf("HostNetwork=true for rdma task under default flags; want false")
	}
	if ps.DNSPolicy == corev1.DNSClusterFirstWithHostNet {
		t.Fatalf("DNSPolicy=%q under default flags; want non-host-net policy", ps.DNSPolicy)
	}

	// Explicit opt-in keeps the old behaviour.
	allowed := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{})
	if !allowed.HostNetwork {
		t.Fatalf("HostNetwork=false even with --allow-host-network=true")
	}
	if allowed.DNSPolicy != corev1.DNSClusterFirstWithHostNet {
		t.Fatalf("DNSPolicy=%q, want ClusterFirstWithHostNet", allowed.DNSPolicy)
	}
}

// Same payload, but with the hardening flag flipped, must NOT get host networking.
func TestTenantHostNetworkBlockedWhenDisallowed(t *testing.T) {
	task := baseTask(1, 0)
	task.Spec.RDMA = new(true)
	ps := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{DisallowHostNetwork: true})
	if ps.HostNetwork {
		t.Fatalf("HostNetwork=true even though DisallowHostNetwork=true")
	}
}

// H2.2: scheduling/identity fields are rendered verbatim from the tenant spec.
func TestTenantSchedulingAndIdentityFieldsRenderedVerbatim(t *testing.T) {
	task := baseTask(1, 0)
	task.Spec.SchedulerName = "tenant-scheduler"
	task.Spec.PriorityClassName = "platform-high-prio"
	task.Spec.RuntimeClassName = "nvidia"
	task.Spec.NodeSelector = map[string]string{"node-role.kubernetes.io/control-plane": ""}
	task.Spec.Tolerations = []corev1.Toleration{{
		Key:      "node-role.kubernetes.io/control-plane",
		Operator: corev1.TolerationOpExists,
		Effect:   corev1.TaintEffectNoExecute,
	}}

	vopts := defaultInstallValidationOpts()
	if errs := validation.ValidateTrainTaskSpec(&task.Spec, field.NewPath("spec"), vopts); len(errs) != 0 {
		t.Fatalf("expected scheduling fields to pass default validation, got: %v", errs)
	}

	ps := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{})
	if ps.SchedulerName != "tenant-scheduler" {
		t.Fatalf("SchedulerName=%q", ps.SchedulerName)
	}
	if ps.PriorityClassName != "platform-high-prio" {
		t.Fatalf("PriorityClassName=%q", ps.PriorityClassName)
	}
	if ps.RuntimeClassName == nil || *ps.RuntimeClassName != "nvidia" {
		t.Fatalf("RuntimeClassName=%v", ps.RuntimeClassName)
	}
	if _, ok := ps.NodeSelector["node-role.kubernetes.io/control-plane"]; !ok {
		t.Fatalf("NodeSelector not pinned: %v", ps.NodeSelector)
	}
	if len(ps.Tolerations) != 1 || ps.Tolerations[0].Effect != corev1.TaintEffectNoExecute {
		t.Fatalf("Tolerations=%v", ps.Tolerations)
	}
}

// Safe default worker Pod rendering: when serviceAccountName is empty (and no operator
// default is set), AutomountServiceAccountToken is explicitly disabled. When spec.serviceAccountName
// is specified with a valid DNS-1123 name, it is rendered verbatim (tenant SA restrictions belong
// to Kubernetes RBAC / ValidatingAdmissionPolicy / Kyverno / OPA).
func TestWorkerServiceAccountSafeDefaultAndExplicitOverride(t *testing.T) {
	vopts := defaultInstallValidationOpts()

	// Empty SA disables service account token automount.
	emptySA := baseTask(1, 0)
	psDefault := WorkerPodSpec(emptySA, Round{RunID: 1, Round: 1}, Options{})
	if psDefault.ServiceAccountName != "" {
		t.Fatalf("rendered ServiceAccountName=%q, want empty", psDefault.ServiceAccountName)
	}
	if psDefault.AutomountServiceAccountToken == nil || *psDefault.AutomountServiceAccountToken {
		t.Fatalf("AutomountServiceAccountToken not disabled when ServiceAccountName is empty")
	}

	// Valid explicit spec.serviceAccountName passes format validation and overrides operator default.
	explicitSA := baseTask(1, 0)
	explicitSA.Spec.ServiceAccountName = "ml-worker-sa"
	if errs := validation.ValidateTrainTaskSpec(&explicitSA.Spec, field.NewPath("spec"), vopts); len(errs) != 0 {
		t.Fatalf("valid serviceAccountName should pass validation, got: %v", errs)
	}
	psExplicit := WorkerPodSpec(explicitSA, Round{RunID: 1, Round: 1}, Options{ServiceAccountName: "default-worker"})
	if psExplicit.ServiceAccountName != "ml-worker-sa" {
		t.Fatalf("rendered ServiceAccountName=%q, want ml-worker-sa", psExplicit.ServiceAccountName)
	}

	// Invalid DNS-1123 serviceAccountName is rejected by schema validation.
	badSA := baseTask(1, 0)
	badSA.Spec.ServiceAccountName = "INVALID_SA"
	if errs := validation.ValidateTrainTaskSpec(&badSA.Spec, field.NewPath("spec"), vopts); len(errs) == 0 {
		t.Fatalf("invalid DNS-1123 serviceAccountName should be rejected")
	}
}

// H2.3: an attacker tries to forge operator/Kueue/JobSet control labels via spec.podLabels.
// Validation rejects them and the renderer keeps the operator's own value.
func TestTenantForgedControlLabelsRejectedAndOverridden(t *testing.T) {
	task := baseTask(1, 0)
	task.Spec.PodLabels = map[string]string{
		"training.scclabs.dev/role":      "forged-admin",
		"kueue.x-k8s.io/queue-name":      "nonesuch",
		"jobset.sigs.k8s.io/jobset-name": "evil",
	}

	vopts := defaultInstallValidationOpts()
	if errs := validation.ValidateTrainTaskSpec(&task.Spec, field.NewPath("spec"), vopts); len(errs) == 0 {
		t.Fatalf("forged reserved prefixes should be rejected")
	}

	js := JobSet(task, Round{RunID: 1, Round: 1}, Options{})
	labels := rolePodTemplateLabels(js)
	if got := labels[RoleLabel]; got != testRoleWorker {
		t.Fatalf("operator RoleLabel=%q, want %q (forgery must not win)", got, testRoleWorker)
	}
	for _, k := range []string{"kueue.x-k8s.io/queue-name", "jobset.sigs.k8s.io/jobset-name"} {
		if v, ok := labels[k]; ok {
			t.Fatalf("tenant label %q leaked into pod labels as %q", k, v)
		}
	}
}

// F2 fix boundary: a non-reserved podLabel key is forwarded only when its prefix is in
// --passthrough-label-prefixes (the workspace overlay sets workspace.scclabs.dev/).
func TestTenantNonReservedPodLabelKeyIsForwarded(t *testing.T) {
	task := baseTask(1, 0)
	task.Spec.PodLabels = map[string]string{testWorkspaceInstanceTypeLabel: testH100SXM8}

	vopts := defaultInstallValidationOpts()
	if errs := validation.ValidateTrainTaskSpec(&task.Spec, field.NewPath("spec"), vopts); len(errs) != 0 {
		t.Fatalf("non-reserved label key should pass, got: %v", errs)
	}

	js := JobSet(task, Round{RunID: 1, Round: 1}, Options{PassthroughLabelPrefixes: []string{testWorkspacePrefix}})
	if got := rolePodTemplateLabels(js)[testWorkspaceInstanceTypeLabel]; got != testH100SXM8 {
		t.Fatalf("tenant label value=%q, want h100-sxm-8 forwarded verbatim", got)
	}
}

// H2.3: reserved-env coverage. TRAINING_* is dropped, but PATH/LD_PRELOAD are NOT reserved and
// reach the main container env verbatim.
func TestTenantEnvReservedCoverageGaps(t *testing.T) {
	task := baseTask(1, 0)
	task.Spec.Env = []corev1.EnvVar{
		{Name: "PATH", Value: "/evil/bin:/usr/bin"},
		{Name: "LD_PRELOAD", Value: "/tmp/x.so"},
		{Name: "TRAINING_HOSTFILE", Value: "/tmp/attacker"},
	}
	ps := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{})
	got := envMap(ps.Containers[0].Env)
	if got["PATH"].Value != "/evil/bin:/usr/bin" {
		t.Fatalf("PATH not forwarded: %+v", got["PATH"])
	}
	if got["LD_PRELOAD"].Value != "/tmp/x.so" {
		t.Fatalf("LD_PRELOAD not forwarded: %+v", got["LD_PRELOAD"])
	}
	if got["TRAINING_HOSTFILE"].Value == "/tmp/attacker" {
		t.Fatalf("core-reserved TRAINING_HOSTFILE was not filtered")
	}
	t.Logf("PATH=%q LD_PRELOAD=%q (reserved-env list omits these)", got["PATH"].Value, got["LD_PRELOAD"].Value)
}

// H2.3: a tenant script is passed as an argv element, never interpolated into the operator's
// shell wrapper, so shell metacharacters cannot break the wrapper.
func TestTenantScriptIsArgvNotInterpolated(t *testing.T) {
	payload := "echo pwned; rm -rf / #'\"$(id)"
	task := baseTask(1, 0)
	task.Spec.Command = nil
	task.Spec.Roles[0].Command = nil
	task.Spec.Roles[0].Script = payload
	ps := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{})
	cmd := ps.Containers[0].Command
	if len(cmd) != 4 || cmd[0] != "/bin/sh" {
		t.Fatalf("unexpected command shape: %v", cmd)
	}
	if cmd[len(cmd)-1] != payload {
		t.Fatalf("script not passed verbatim as $0: %q", cmd[len(cmd)-1])
	}
	for _, a := range cmd[:len(cmd)-1] {
		if strings.Contains(a, "pwned") {
			t.Fatalf("payload leaked into wrapper argv: %q", a)
		}
	}
}

// H2.4: in a plain script-mode role (no runtime image, no ssh image), declaring it as an SSH
// server role makes OpenSSH run *inside the tenant's main container* and silently replaces the
// hardened worker securityContext with one that adds SYS_CHROOT/SETUID/SETGID/DAC_OVERRIDE.
func TestTenantLegacySSHDGrantsCapabilitiesToMainContainer(t *testing.T) {
	mk := func() *trainingv1alpha1.TrainTask {
		tk := baseTask(1, 0)
		tk.Spec.Command = nil
		tk.Spec.Script = testSleepInfinity
		return tk
	}

	plain := mk()
	plainCaps := WorkerPodSpec(plain, Round{RunID: 1, Round: 1}, Options{}).Containers[0].SecurityContext.Capabilities
	if len(plainCaps.Add) != 0 {
		t.Fatalf("baseline script role unexpectedly has added caps: %v", plainCaps.Add)
	}

	sshd := mk()
	sshd.Spec.SSH = &trainingv1alpha1.SSHSpec{ServerRoles: []string{testRoleWorker}}

	if errs := validation.ValidateTrainTaskSpec(&sshd.Spec, field.NewPath("spec"), defaultInstallValidationOpts()); len(errs) != 0 {
		t.Fatalf("ssh server role spec expected to pass default validation, got: %v", errs)
	}

	ps := WorkerPodSpec(sshd, Round{RunID: 1, Round: 1}, Options{})
	sc := ps.Containers[0].SecurityContext
	if sc == nil || sc.Capabilities == nil {
		t.Fatalf("main container securityContext missing")
	}
	// F6 fix: the main container stays hardened (drop ALL, no added caps) for root pods;
	// sshd moves to a dedicated native sidecar that carries the 4 privsep capabilities.
	if len(sc.Capabilities.Add) != 0 {
		t.Fatalf("main container gained capabilities: %v", sc.Capabilities.Add)
	}
	var sidecar *corev1.Container
	for i := range ps.InitContainers {
		if ps.InitContainers[i].Name == naming.ReservedContainerSSHD {
			sidecar = &ps.InitContainers[i]
		}
	}
	if sidecar == nil || sidecar.SecurityContext == nil || sidecar.SecurityContext.Capabilities == nil {
		t.Fatalf("expected training-sshd native sidecar with securityContext, got %+v", ps.InitContainers)
	}
	for _, want := range []corev1.Capability{"SYS_CHROOT", "SETUID", "SETGID", "DAC_OVERRIDE"} {
		if !slices.Contains(sidecar.SecurityContext.Capabilities.Add, want) {
			t.Fatalf("sshd sidecar missing capability %s; add=%v", want, sidecar.SecurityContext.Capabilities.Add)
		}
	}
	if sc.Privileged == nil || *sc.Privileged {
		t.Fatalf("privileged not explicitly false")
	}
	t.Logf("script sshd role => main container caps+ %v (vs plain role caps+ %v), sidecar caps+ %v",
		sc.Capabilities.Add, plainCaps.Add, sidecar.SecurityContext.Capabilities.Add)
}

// H2.4: the operator's generated bootstrap script (hostfile/ssh materialization) executes inside
// the TENANT-supplied image (--bootstrap-image unset by default), though under the hardened
// worker securityContext.
func TestTenantImageRunsOperatorBootstrapScriptInHardenedContext(t *testing.T) {
	task := baseTask(1, 0)
	task.Spec.Hostfile = &trainingv1alpha1.HostfileSpec{}

	ps := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{})
	var boot *corev1.Container
	for i := range ps.InitContainers {
		if ps.InitContainers[i].Name == naming.ReservedContainerBootstrap {
			boot = &ps.InitContainers[i]
			break
		}
	}
	if boot == nil {
		t.Fatalf("no %q init container rendered: %+v", naming.ReservedContainerBootstrap, ps.InitContainers)
	}
	if boot.Image != task.Spec.Image {
		t.Fatalf("bootstrap image=%q, want tenant spec image %q", boot.Image, task.Spec.Image)
	}
	sc := boot.SecurityContext
	if sc == nil || sc.Capabilities == nil || len(sc.Capabilities.Drop) != 1 ||
		sc.Capabilities.Drop[0] != "ALL" || len(sc.Capabilities.Add) != 0 {
		t.Fatalf("bootstrap securityContext not hardened: %+v", sc)
	}
	t.Logf("bootstrap init container runs operator script in tenant image %q with drop=%v add=%v",
		boot.Image, sc.Capabilities.Drop, sc.Capabilities.Add)
}
