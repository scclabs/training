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

package inject

import (
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	"github.com/scclabs/training/internal/runtimehelper"
)

func TestWrapContainerWithDebugHold(t *testing.T) {
	implicit := &corev1.Container{Name: "node", Args: []string{"train.py"}}
	if WrapContainerWithDebugHold(implicit, 300) {
		t.Fatal("must not wrap implicit ENTRYPOINT container")
	}

	explicit := &corev1.Container{Name: "node", Command: []string{"python3"}, Args: []string{"train.py"}}
	if !WrapContainerWithDebugHold(explicit, 300) {
		t.Fatal("expected explicit command container to be wrapped")
	}
	if explicit.ReadinessProbe == nil || explicit.Command[0] != "/bin/sh" {
		t.Fatalf("unexpected wrapped container: %+v", explicit)
	}
}

func TestBuildPreflightStartupProbePreservesExisting(t *testing.T) {
	existing := &corev1.Probe{
		TCPSocket:        &corev1.TCPSocketAction{Port: intstr.FromInt32(6379)},
		PeriodSeconds:    5,
		TimeoutSeconds:   4,
		FailureThreshold: 10,
	}
	probe := BuildPreflightStartupProbeFromExisting(&runtimehelper.PreflightBootstrap{
		TimeoutSeconds: 180,
	}, existing, 2222)
	joined := strings.Join(probe.Exec.Command, " ")
	if !strings.Contains(joined, "--require-file "+runtimehelper.PreflightPassedPath) ||
		!strings.Contains(joined, "--tcp-ports 2222,6379") {
		t.Fatalf("unexpected preflight startup probe command: %s", joined)
	}
	if probe.FailureThreshold < 50 {
		t.Fatalf("expected startup probe FailureThreshold to cover preflight + ready window, got %d", probe.FailureThreshold)
	}
}

const testInjectWorkerRole = "worker"

func TestInjectJobSetFailurePolicy(t *testing.T) {
	js := &jobsetv1alpha2.JobSet{
		Spec: jobsetv1alpha2.JobSetSpec{
			FailurePolicy: &jobsetv1alpha2.FailurePolicy{MaxRestarts: 4},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name: testInjectWorkerRole,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever},
						},
					},
				},
			}},
		},
	}

	mutated, skipped := InjectJobSetFailurePolicy(js, []int32{2, 127}, true)
	if !mutated || skipped {
		t.Fatalf("InjectJobSetFailurePolicy = (%v, %v), want (true, false)", mutated, skipped)
	}
	if len(js.Spec.FailurePolicy.Rules) != 2 {
		t.Fatalf("expected 2 FailurePolicy rules, got %+v", js.Spec.FailurePolicy.Rules)
	}
	if js.Spec.FailurePolicy.Rules[0].Action != jobsetv1alpha2.RestartJobSetAndIgnoreMaxRestarts ||
		js.Spec.FailurePolicy.Rules[1].Action != jobsetv1alpha2.FailJobSet {
		t.Fatalf("unexpected rule actions (DisruptionTarget must precede FastFail): %+v", js.Spec.FailurePolicy.Rules)
	}
	pfp := js.Spec.ReplicatedJobs[0].Template.Spec.PodFailurePolicy
	if pfp == nil || len(pfp.Rules) != 2 ||
		len(pfp.Rules[0].OnPodConditions) != 1 || pfp.Rules[0].OnPodConditions[0].Type != corev1.DisruptionTarget ||
		pfp.Rules[1].OnExitCodes == nil || !slices.Equal(pfp.Rules[1].OnExitCodes.Values, []int32{2, 127}) {
		t.Fatalf("unexpected PodFailurePolicy: %+v", pfp)
	}

	// Idempotent second call must be a no-op.
	if mutated2, skipped2 := InjectJobSetFailurePolicy(js, []int32{2, 127}, true); mutated2 || skipped2 {
		t.Fatalf("expected second InjectJobSetFailurePolicy call to be idempotent, got (%v, %v)", mutated2, skipped2)
	}

	// RestartPolicy=OnFailure must be skipped safely without mutation.
	onFailJS := &jobsetv1alpha2.JobSet{
		Spec: jobsetv1alpha2.JobSetSpec{
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name: testInjectWorkerRole,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyOnFailure},
						},
					},
				},
			}},
		},
	}
	if m2, s2 := InjectJobSetFailurePolicy(onFailJS, []int32{2}, true); m2 || !s2 {
		t.Fatalf("expected OnFailure JobSet to be skipped safely, got (%v, %v)", m2, s2)
	}

	// Unsorted/duplicate exit codes must be sorted ascending and deduplicated for batch/v1 validation.
	unsortedJS := &jobsetv1alpha2.JobSet{
		Spec: jobsetv1alpha2.JobSetSpec{
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name: testInjectWorkerRole,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever},
						},
					},
				},
			}},
		},
	}
	if m, s := InjectJobSetFailurePolicy(unsortedJS, []int32{127, 2, 127, 126}, false); !m || s {
		t.Fatalf("InjectJobSetFailurePolicy unsorted = (%v, %v)", m, s)
	}
	gotVals := unsortedJS.Spec.ReplicatedJobs[0].Template.Spec.PodFailurePolicy.Rules[0].OnExitCodes.Values
	if !slices.Equal(gotVals, []int32{2, 126, 127}) {
		t.Fatalf("expected sorted unique exit codes [2 126 127], got %v", gotVals)
	}
}

func TestBuildPreflightStartupProbeNormalizesPathAndResolvesNamedPort(t *testing.T) {
	existing := &corev1.Probe{
		HTTPGet: &corev1.HTTPGetAction{
			Port: intstr.FromString("health"),
			Path: "healthz",
		},
	}
	ports := []corev1.ContainerPort{{Name: "health", ContainerPort: 8080}}
	probe := BuildPreflightStartupProbeForContainer(&runtimehelper.PreflightBootstrap{
		TimeoutSeconds: 60,
	}, existing, 0, ports)
	joined := strings.Join(probe.Exec.Command, " ")
	if !strings.Contains(joined, "--http-url http://127.0.0.1:8080/healthz") {
		t.Fatalf("expected normalized URL with leading slash and resolved named port, got: %s", joined)
	}

	sc := HardenedSystemSecurityContext(false)
	if sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot || sc.SeccompProfile == nil {
		t.Fatalf("HardenedSystemSecurityContext must set RunAsNonRoot=true and RuntimeDefault seccomp, got %+v", sc)
	}
	if got := PickSSHPortName(&corev1.PodSpec{
		Containers: []corev1.Container{{Ports: []corev1.ContainerPort{{Name: "ssh", ContainerPort: 22}}}},
	}); got != "training-ssh" {
		t.Fatalf("PickSSHPortName = %q, want training-ssh", got)
	}
}

func TestInjectDeepReviewRegressions(t *testing.T) {
	// 1. HardenedSystemSecurityContext pins UID/GID 65532 so root podSecurityContext cannot override it.
	sc := HardenedSystemSecurityContext(false)
	if sc.RunAsUser == nil || *sc.RunAsUser != 65532 || sc.RunAsGroup == nil || *sc.RunAsGroup != 65532 {
		t.Fatalf("HardenedSystemSecurityContext must pin UID/GID 65532, got %+v", sc)
	}

	// 2. InjectJobSetFailurePolicy safely skips PodReplacementPolicy=TerminatingOrFailed (K8s forbids PodFailurePolicy).
	termPolicy := batchv1.TerminatingOrFailed
	termJS := &jobsetv1alpha2.JobSet{
		Spec: jobsetv1alpha2.JobSetSpec{
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name: testInjectWorkerRole,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						PodReplacementPolicy: &termPolicy,
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever},
						},
					},
				},
			}},
		},
	}
	if m, s := InjectJobSetFailurePolicy(termJS, []int32{2}, true); m || !s {
		t.Fatalf("TerminatingOrFailed JobSet must be skipped safely, got (%v, %v)", m, s)
	}

	// 3. InjectJobSetFailurePolicy respects the 20-rule K8s PodFailurePolicy cap without overflow.
	existingRules := make([]batchv1.PodFailurePolicyRule, 19)
	for i := range existingRules {
		existingRules[i] = batchv1.PodFailurePolicyRule{
			Action: batchv1.PodFailurePolicyActionCount,
			OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
				Operator: batchv1.PodFailurePolicyOnExitCodesOpIn,
				Values:   []int32{int32(50 + i)},
			},
		}
	}
	js := &jobsetv1alpha2.JobSet{
		Spec: jobsetv1alpha2.JobSetSpec{
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name: testInjectWorkerRole,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						PodFailurePolicy: &batchv1.PodFailurePolicy{Rules: existingRules},
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever},
						},
					},
				},
			}},
		},
	}
	mutated, skipped := InjectJobSetFailurePolicy(js, []int32{2}, true)
	if !mutated || skipped {
		t.Fatalf("InjectJobSetFailurePolicy = (%v, %v), want (true, false)", mutated, skipped)
	}
	rjSpec := js.Spec.ReplicatedJobs[0].Template.Spec
	if len(rjSpec.PodFailurePolicy.Rules) != 19 {
		t.Fatalf("expected 19+2 PodFailurePolicy rules not to overflow 20-rule cap (stay 19), got %d",
			len(rjSpec.PodFailurePolicy.Rules))
	}
	js.Spec.ReplicatedJobs[0].Template.Spec.PodFailurePolicy.Rules = existingRules[:18]
	js.Spec.FailurePolicy = nil
	if m, s := InjectJobSetFailurePolicy(js, []int32{2}, true); !m || s {
		t.Fatalf("InjectJobSetFailurePolicy(18+2) = (%v, %v), want (true, false)", m, s)
	}
	if got := len(js.Spec.ReplicatedJobs[0].Template.Spec.PodFailurePolicy.Rules); got != 20 {
		t.Fatalf("expected 18+2 PodFailurePolicy rules to reach 20, got %d", got)
	}

	// 3. DiscoveryEnvVars includes OpenMPI 5 / PRTE flags.
	envs := DiscoveryEnvVars(true, true, "OpenMPI", true, true, true)
	envMap := make(map[string]string, len(envs))
	for _, e := range envs {
		envMap[e.Name] = e.Value
	}
	if envMap["PRTE_MCA_plm_ssh_args"] == "" || envMap["PRTE_MCA_prte_keep_fqdn_hostnames"] != "1" {
		t.Fatalf("missing PRTE OpenMPI 5 SSH env vars: %+v", envMap)
	}

	// 4. DebugRetainScriptCommand fails fast if marker file cannot be written.
	cmd := DebugRetainScriptCommand("echo hi", 300)
	if !strings.Contains(cmd[2], "skipping debug hold") {
		t.Fatalf("DebugRetainScriptCommand must fail fast on unwritable marker, got: %s", cmd[2])
	}

	// 5. WrapContainerWithDebugHold is idempotent and BuildStartupProbeForContainerWithOptions adds --pass-if-file.
	c := &corev1.Container{Name: "trainer", Command: []string{"python3"}, Args: []string{"run.py"}}
	if !WrapContainerWithDebugHold(c, 300) {
		t.Fatal("first WrapContainerWithDebugHold should wrap")
	}
	firstCmd := slices.Clone(c.Command)
	if WrapContainerWithDebugHold(c, 300) || !slices.Equal(c.Command, firstCmd) {
		t.Fatalf("second WrapContainerWithDebugHold must be a no-op, got %v", c.Command)
	}
	probe := BuildStartupProbeForContainerWithOptions(nil, &corev1.Probe{
		TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(6379)},
	}, 0, nil, true)
	if !strings.Contains(strings.Join(probe.Exec.Command, " "), "--pass-if-file "+DebugHoldFlagPath) {
		t.Fatalf("expected --pass-if-file in debug-hold startupProbe, got %v", probe.Exec.Command)
	}
}
