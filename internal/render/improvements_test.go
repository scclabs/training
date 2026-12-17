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

const testBusyboxImage = "busybox:1.36"

func TestRenderEphemeralStorageImagePullPolicyPodAnnotations(t *testing.T) {
	task := &trainingv1alpha1.TrainTask{
		Name:      "pod-opts",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:           "pytorch/pytorch:2.4.0",
			ImagePullPolicy: corev1.PullAlways,
			Command:         []string{"python train.py"},
			Workers:         new(int32(1)),
			Resources: trainingv1alpha1.WorkerResources{
				GPUsPerWorker:    new(int32(1)),
				CPU:              qtyPtr("4"),
				Memory:           qtyPtr("16Gi"),
				EphemeralStorage: qtyPtr("50Gi"),
			},
			PodAnnotations: map[string]string{
				"prometheus.io/scrape":         "true",
				"kueue.x-k8s.io/spoof":         "ignored",
				"training.scclabs.dev/spoofed": "ignored",
			},
		},
	}

	js := JobSet(task, Round{RunID: 1, Round: 1, Flavor: &FlavorShape{EphemeralStorage: "20Gi"}}, Options{})
	podTmpl := js.Spec.ReplicatedJobs[0].Template.Spec.Template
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
			Image:   testBusyboxImage,
			Command: []string{"echo ok"},
			Workers: new(int32(2)),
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

func TestRenderAPIImprovements(t *testing.T) {
	// 1. Multi-role script, completionRequired subset, workingDir/envFrom override,
	// ROLE_LEADER_ADDR, sidecars[].roles, appProtocol, and exposeTarget=All.
	tk := &trainingv1alpha1.TrainTask{
		Name:      "rlhf-advanced",
		Namespace: "ml",
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:      "pytorch:2.4",
			WorkingDir: "/default",
			EnvFrom:    []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{Name: "common"}}},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:               "actor",
					Replicas:           2,
					CompletionRequired: new(true),
					Script:             "torchrun --master_addr=${ROLE_LEADER_ADDR} actor.py",
					WorkingDir:         "/actor",
					EnvFrom:            []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{Name: "actor-sec"}}},
					Ports:              []trainingv1alpha1.ContainerPortSpec{{Name: "rpc", ContainerPort: 50051, AppProtocol: "grpc", Expose: true, ExposeTarget: trainingv1alpha1.PortExposeTargetAll}},
				},
				{
					Name:               "critic",
					Replicas:           1,
					CompletionRequired: new(true),
					Script:             "python critic.py",
				},
				{
					Name:               "rollout",
					Replicas:           2,
					CompletionRequired: new(false),
					Script:             "vllm serve",
				},
			},
			Sidecars: []trainingv1alpha1.SidecarSpec{
				{
					Name:    "metrics-proxy",
					Image:   testBusyboxImage,
					Command: []string{"sleep 3600"},
					Roles:   []string{"rollout"},
					Ports:   []trainingv1alpha1.ContainerPortSpec{{Name: "prom", ContainerPort: 9100, AppProtocol: "http", Expose: true}},
				},
			},
		},
	}

	round := Round{RunID: 1, Round: 1}
	js := JobSet(tk, round, Options{})
	wantTargets := []string{"actor", "critic"}
	if got := js.Spec.SuccessPolicy.TargetReplicatedJobs; len(got) != 2 || got[0] != wantTargets[0] || got[1] != wantTargets[1] {
		t.Fatalf("TargetReplicatedJobs = %v, want %v", got, wantTargets)
	}
	actorPod := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if actorPod.Containers[0].WorkingDir != "/actor" || len(actorPod.Containers[0].EnvFrom) != 2 {
		t.Fatalf("actor workingDir/envFrom override failed: wd=%q envFrom=%+v", actorPod.Containers[0].WorkingDir, actorPod.Containers[0].EnvFrom)
	}
	if actorPod.Containers[0].Command[3] != "torchrun --master_addr=${ROLE_LEADER_ADDR} actor.py" {
		t.Fatalf("actor script not rendered: %v", actorPod.Containers[0].Command)
	}
	if len(actorPod.InitContainers) != 0 {
		t.Fatalf("actor should not get rollout-scoped sidecar, got %+v", actorPod.InitContainers)
	}
	rolloutPod := js.Spec.ReplicatedJobs[2].Template.Spec.Template.Spec
	if len(rolloutPod.InitContainers) != 1 || rolloutPod.InitContainers[0].Name != "metrics-proxy" {
		t.Fatalf("rollout should receive metrics-proxy sidecar, got %+v", rolloutPod.InitContainers)
	}
	var gotRoleLeader string
	for _, e := range rolloutPod.Containers[0].Env {
		if e.Name == "ROLE_LEADER_ADDR" {
			gotRoleLeader = e.Value
		}
	}
	if gotRoleLeader != "rlhf-advanced-r1-1-rollout-0-0.rlhf-advanced-r1-1" {
		t.Fatalf("ROLE_LEADER_ADDR = %q", gotRoleLeader)
	}

	svcs, eps := TaskServices(tk, round)
	if len(svcs) != 2 || len(eps) != 2 {
		t.Fatalf("expected 2 Services (actor all-svc + rollout leader svc), got svcs=%d eps=%+v", len(svcs), eps)
	}
	if _, hasIdx := svcs[0].Spec.Selector["batch.kubernetes.io/job-completion-index"]; hasIdx {
		t.Fatalf("exposeTarget=All Service must not pin job-completion-index: %+v", svcs[0].Spec.Selector)
	}
	if eps[0].AppProtocol != "grpc" || !strings.HasPrefix(eps[0].URL, "grpc://") {
		t.Fatalf("expected grpc:// endpoint URL and appProtocol, got %+v", eps[0])
	}

	// 2. Legacy debug.release=true must disable debug wrapper on subsequent rounds.
	dbgTk := task(1, 0)
	dbgTk.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 600, Release: true}
	dbgPod := WorkerPodSpec(dbgTk, round, Options{})
	if dbgPod.Containers[0].ReadinessProbe != nil {
		t.Fatal("legacy debug.release=true must not inject debug hold readinessProbe")
	}

	// 3. Lightweight sidecar limits below default requests must clamp requests <= limits.
	smallCPU := resource.MustParse("50m")
	smallMem := resource.MustParse("32Mi")
	scTk := task(1, 0)
	scTk.Spec.Sidecars = []trainingv1alpha1.SidecarSpec{{
		Name:    "tiny",
		Image:   testBusyboxImage,
		Command: []string{"sleep 3600"},
		CPU:     &smallCPU,
		Memory:  &smallMem,
	}}
	scPod := WorkerPodSpec(scTk, round, Options{})
	if len(scPod.InitContainers) != 1 {
		t.Fatalf("expected 1 sidecar initContainer, got %d", len(scPod.InitContainers))
	}
	reqs := scPod.InitContainers[0].Resources.Requests
	lims := scPod.InitContainers[0].Resources.Limits
	if reqs.Cpu().Cmp(*lims.Cpu()) > 0 || reqs.Memory().Cmp(*lims.Memory()) > 0 {
		t.Fatalf("sidecar requests exceed limits: req=%+v lim=%+v", reqs, lims)
	}
	if reqs.Cpu().Cmp(smallCPU) != 0 || reqs.Memory().Cmp(smallMem) != 0 {
		t.Fatalf("expected clamped requests cpu=%s mem=%s, got req=%+v", smallCPU.String(), smallMem.String(), reqs)
	}
}
