//go:build e2e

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

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

// TestE2E_ClusterPolicyGuardrails_Webhook_And_DefenseInDepth verifies:
//  1. Live TLS ValidatingWebhook enforces cluster guardrails (--require-non-root,
//     --denied-priority-classes, --allowed-runtime-classes, --allowed-schedulers)
//     and hardened CRD CEL rules (0m/0.0 quantities, jobset podAnnotations, path normalization,
//     SSH key filename traversal, cross-role Service suffix collision, port name length <= 15,
//     and removal of deprecated spec.debug.release).
//  2. Compliant non-root task runs end-to-end with PSA-restricted Drop:ALL and zero orphans.
//  3. Without webhook (--enable-webhook=false), controller defense-in-depth rejects policy
//     violations with SpecValid=False and creates zero child JobSets/Services.
func TestE2E_ClusterPolicyGuardrails_Webhook_And_DefenseInDepth(t *testing.T) {
	ns := newTestNamespace(t, "guardrails")
	startManager(t, managerOpts{
		watchNamespaces:       []string{ns},
		enableWebhook:         true,
		webhookNamespace:      ns,
		requireNonRoot:        true,
		deniedPriorityClasses: []string{"system-cluster-critical", "system-node-critical"},
		allowedRuntimeClasses: []string{e2eRuntimeNvidia, "runc"},
		allowedSchedulers:     []string{"default-scheduler", e2eSchedulerVolc},
	})

	compliantTask := func(name string) *trainingv1alpha1.TrainTask {
		return &trainingv1alpha1.TrainTask{
			Name:      name,
			Namespace: ns,
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:            e2eTestImage,
				RuntimeClassName: e2eRuntimeNvidia,
				SchedulerName:    e2eSchedulerVolc,
				SecurityContext: &trainingv1alpha1.PodSecurityContextSpec{
					RunAsNonRoot: new(true),
					RunAsUser:    new(int64(1000)),
				},
				Roles: []trainingv1alpha1.RoleSpec{{
					Name:      e2eRoleWorker,
					Replicas:  1,
					Script:    e2eTestCmd,
					Resources: e2eRes("2", e2eMem8Gi, 0),
					Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
				}},
			},
		}
	}

	rejectCases := []struct {
		name  string
		build func(*trainingv1alpha1.TrainTask)
	}{
		{"missing-non-root", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.SecurityContext = nil
		}},
		{"root-uid-zero", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.SecurityContext = &trainingv1alpha1.PodSecurityContextSpec{
				RunAsNonRoot: new(true),
				RunAsUser:    new(int64(0)),
			}
		}},
		{"denied-priority-class", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.PriorityClassName = "system-cluster-critical"
		}},
		{"disallowed-runtime-class", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.RuntimeClassName = "kata"
		}},
		{"disallowed-scheduler", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.SchedulerName = "evil-scheduler"
		}},
		{"cel-zero-cpu-0m", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Roles[0].Resources[corev1.ResourceCPU] = resource.MustParse("0m")
		}},
		{"cel-zero-mem-float", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Roles[0].Resources[corev1.ResourceMemory] = resource.MustParse("0.0")
		}},
		{"cel-jobset-pod-annotation", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.PodAnnotations = map[string]string{"jobset.sigs.k8s.io/restart-attempt": "99"}
		}},
		{"cel-workdir-dotdot", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.WorkingDir = "/workspace/.."
		}},
		{"cel-checkpoint-doubleslash", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Checkpoint = &trainingv1alpha1.CheckpointSpec{Dir: "/ckpt//run1"}
		}},
		{"cel-ssh-keyfile-traversal", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.SSH = &trainingv1alpha1.SSHSpec{
				SecretName:     "ssh-sec",
				PrivateKeyFile: "../id_rsa",
				ServerRoles:    []string{e2eRoleWorker},
			}
		}},
		{"port-name-too-long", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Roles[0].Ports = []trainingv1alpha1.ContainerPortSpec{{
				Name: "too-long-port-16", ContainerPort: 8080,
			}}
		}},
		{"cross-role-service-suffix-collision", func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Roles = []trainingv1alpha1.RoleSpec{
				{
					Name:     e2eRoleWorker,
					Replicas: 1,
					Script:   e2eTestCmd,
					Ports: []trainingv1alpha1.ContainerPortSpec{{
						Name: e2ePortHTTP, ContainerPort: 8080, Expose: true, ExposeTarget: trainingv1alpha1.PortExposeTargetAll,
					}},
				},
				{
					Name:     "worker-all",
					Replicas: 1,
					Script:   e2eTestCmd,
					Ports: []trainingv1alpha1.ContainerPortSpec{{
						Name: "api", ContainerPort: 8081, Expose: true, ExposeTarget: trainingv1alpha1.PortExposeTargetLeader,
					}},
				},
			}
		}},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			tk := compliantTask("gr-" + tc.name)
			tc.build(tk)
			err := e2eClient.Create(testCtx(t), tk)
			if err == nil || (!apierrors.IsInvalid(err) && !apierrors.IsForbidden(err)) {
				_ = e2eClient.Delete(testCtx(t), tk)
				t.Fatalf("case %s: expected Invalid/Forbidden rejection, got %v", tc.name, err)
			}
		})
	}

	// Verify deprecated spec.debug.release field is absent from CRD schema (strict decode rejects unknown field).
	legacyDebug := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": trainingv1alpha1.GroupVersion.String(),
			"kind":       "TrainTask",
			"metadata": map[string]any{
				"name":      "legacy-debug-release",
				"namespace": ns,
			},
			"spec": map[string]any{
				"image":            e2eTestImage,
				"runtimeClassName": e2eRuntimeNvidia,
				"schedulerName":    e2eSchedulerVolc,
				"securityContext":  map[string]any{"runAsNonRoot": true, "runAsUser": int64(1000)},
				"debug":            map[string]any{"retainOnFailureSeconds": int64(60), "release": true},
				"roles": []any{map[string]any{
					"name":     e2eRoleWorker,
					"replicas": int64(1),
					"script":   e2eTestCmd,
				}},
			},
		},
	}
	if err := e2eClient.Create(testCtx(t), legacyDebug, client.FieldValidation(metav1.FieldValidationStrict)); err == nil {
		_ = e2eClient.Delete(testCtx(t), legacyDebug)
		t.Fatal("expected strict create with removed spec.debug.release field to be rejected")
	}

	// Compliant task succeeds end-to-end with PSA-restricted Drop:ALL and zero orphans.
	okTask := compliantTask("gr-compliant")
	if err := e2eClient.Create(testCtx(t), okTask); err != nil {
		t.Fatalf("create compliant task: %v", err)
	}
	r1 := roundName(okTask, 1, 1)
	js := waitJobSet(t, ns, r1)
	ps := js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if ps.SchedulerName != e2eSchedulerVolc || ps.RuntimeClassName == nil || *ps.RuntimeClassName != e2eRuntimeNvidia {
		t.Fatalf("unexpected scheduler/runtimeClass: sched=%q rc=%v", ps.SchedulerName, ps.RuntimeClassName)
	}
	if ps.SecurityContext == nil || ps.SecurityContext.RunAsNonRoot == nil || !*ps.SecurityContext.RunAsNonRoot {
		t.Fatalf("expected pod RunAsNonRoot=true, got %+v", ps.SecurityContext)
	}
	mainSC := ps.Containers[0].SecurityContext
	if mainSC == nil || mainSC.Capabilities == nil ||
		!slices.Contains(mainSC.Capabilities.Drop, corev1.Capability("ALL")) {
		t.Fatalf("expected Drop:ALL on main container, got %+v", mainSC)
	}
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: okTask.Name, roundName: r1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, okTask.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, r1, true)
	waitTaskPhase(t, ns, okTask.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskServices(t, ns, okTask.Name)

	// Defense-in-depth without Webhook: controller rejects non-root/scheduler guardrail bypass.
	noWhNS := newTestNamespace(t, "guardrails-did")
	startManager(t, managerOpts{
		watchNamespaces:   []string{noWhNS},
		enableWebhook:     false,
		requireNonRoot:    true,
		allowedSchedulers: []string{e2eSchedulerVolc},
	})
	bypass := &trainingv1alpha1.TrainTask{
		Name:      "bypass-nonroot",
		Namespace: noWhNS,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:         e2eTestImage,
			SchedulerName: "other-sched",
			Roles:         []trainingv1alpha1.RoleSpec{{Name: e2eRoleWorker, Replicas: 1, Script: e2eTestCmd}},
		},
	}
	if err := e2eClient.Create(testCtx(t), bypass); err != nil {
		t.Fatalf("create bypass task without webhook: %v", err)
	}
	waitFor(t, "defense-in-depth rejects non-root/scheduler violation", func() (bool, error) {
		cur := getTask(t, noWhNS, bypass.Name)
		cond := meta.FindStatusCondition(cur.Status.Conditions, trainingv1alpha1.ConditionSpecValid)
		return cond != nil && cond.Status == metav1.ConditionFalse && strings.Contains(cond.Message, "runAsNonRoot"), nil
	})
	assertNoTaskJobSets(t, noWhNS, bypass.Name)
	assertNoTaskServices(t, noWhNS, bypass.Name)
}

// TestE2E_HA_LeaderElection_StandbyMetricsGating_And_Failover runs two real compiled
// manager binaries concurrently with --leader-elect=true sharing one Lease namespace:
//  1. Leader reconciles workloads and exposes aggregate cluster gauges on /metrics.
//  2. Standby passes /readyz but emits ZERO duplicate aggregate gauges (SetLeader(false)).
//  3. On Leader graceful shutdown (SIGTERM -> immediate Lease release), Standby wins election,
//     immediately exposes accurate gauges from its warm Informer cache, completes the existing
//     running task with full Service cleanup, and reconciles a newly submitted task end-to-end.
func TestE2E_HA_LeaderElection_StandbyMetricsGating_And_Failover(t *testing.T) {
	ns := newTestNamespace(t, "ha-failover")
	leaseNS := newTestNamespace(t, "ha-lease")

	// Start Leader (mgr1) and drive a GPU task with exposed Service to Running.
	mgr1 := startManager(t, managerOpts{
		watchNamespaces:         []string{ns},
		enableLeaderElection:    true,
		leaderElectionNamespace: leaseNS,
	})

	tk1 := &trainingv1alpha1.TrainTask{
		Name:      "ha-task-1",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  1,
				Script:    e2eTestCmd,
				Resources: e2eRes("4", e2eMem16Gi, 2),
				Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), tk1); err != nil {
		t.Fatalf("create ha-task-1: %v", err)
	}
	r1 := roundName(tk1, 1, 1)
	js1 := waitJobSet(t, ns, r1)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk1.Name, roundName: r1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: js1.UID,
		status: runningReadyPodStatus(time.Now().Add(-3 * time.Second)),
	})
	waitTaskPhase(t, ns, tk1.Name, trainingv1alpha1.PhaseRunning)

	waitFor(t, "leader mgr1 exposes active gauges", func() (bool, error) {
		body := mgr1.scrapeMetrics(t)
		running, okR := extractMetricValue(body, `training_tasks{phase="Running"}`)
		gpus, okG := extractMetricValue(body, `training_active_gpus `)
		if !okR || running != 1 || !okG || gpus != 2 {
			return false, fmt.Errorf("running=%v gpus=%v", running, gpus)
		}
		return true, nil
	})

	// Start Standby (mgr2) sharing the same Lease namespace.
	mgr2 := startManager(t, managerOpts{
		watchNamespaces:         []string{ns},
		enableLeaderElection:    true,
		leaderElectionNamespace: leaseNS,
	})

	// Standby must pass /readyz while suppressing duplicate aggregate cluster metrics.
	resp, err := http.Get("http://" + mgr2.probeAddr + "/readyz")
	if err != nil {
		t.Fatalf("GET standby /readyz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("standby /readyz HTTP %d, want 200", resp.StatusCode)
	}
	standbyBody := mgr2.scrapeMetrics(t)
	if _, hasTasks := extractMetricValue(standbyBody, `training_tasks{phase="Running"}`); hasTasks {
		t.Fatalf("standby replica must NOT emit duplicate training_tasks gauge:\n%s", standbyBody)
	}
	if _, hasGPUs := extractMetricValue(standbyBody, `training_active_gpus `); hasGPUs {
		t.Fatalf("standby replica must NOT emit duplicate training_active_gpus gauge:\n%s", standbyBody)
	}

	// Gracefully stop Leader (SIGTERM releases Lease immediately) -> Standby takes over.
	mgr1.stopGraceful(t)

	waitFor(t, "promoted leader mgr2 immediately exposes warm metrics", func() (bool, error) {
		body := mgr2.scrapeMetrics(t)
		running, okR := extractMetricValue(body, `training_tasks{phase="Running"}`)
		gpus, okG := extractMetricValue(body, `training_active_gpus `)
		if !okR || running != 1 || !okG || gpus != 2 {
			return false, fmt.Errorf("mgr2 running=%v(ok=%v) gpus=%v(ok=%v)", running, okR, gpus, okG)
		}
		return true, nil
	})

	// Promoted Leader reconciles existing running task completion & cleans up Service.
	completeJobSet(t, ns, r1, true)
	waitTaskPhase(t, ns, tk1.Name, trainingv1alpha1.PhaseSucceeded)
	assertNoTaskServices(t, ns, tk1.Name)

	// Promoted Leader reconciles a brand-new task from scratch.
	tk2 := &trainingv1alpha1.TrainTask{
		Name:      "ha-task-2",
		Namespace: ns,
		Spec:      e2eSingleRoleSpec(1, e2eTestCmd, e2eRes("2", e2eMem8Gi, 1)),
	}
	if err := e2eClient.Create(testCtx(t), tk2); err != nil {
		t.Fatalf("create ha-task-2: %v", err)
	}
	r2 := roundName(tk2, 1, 1)
	js2 := waitJobSet(t, ns, r2)
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk2.Name, roundName: r2, runID: 1, round: 1,
		index: 0, nodeName: e2eNode1, jobSetUID: js2.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, tk2.Name, trainingv1alpha1.PhaseRunning)
	completeJobSet(t, ns, r2, true)
	waitTaskPhase(t, ns, tk2.Name, trainingv1alpha1.PhaseSucceeded)

	waitFor(t, "promoted leader metrics show 2 Succeeded and 0 active GPUs", func() (bool, error) {
		body := mgr2.scrapeMetrics(t)
		succ, _ := extractMetricValue(body, `training_tasks{phase="Succeeded"}`)
		gpus, _ := extractMetricValue(body, `training_active_gpus `)
		if succ != 2 || gpus != 0 {
			return false, fmt.Errorf("succ=%v gpus=%v", succ, gpus)
		}
		return true, nil
	})
}

// TestE2E_RefactoredFeatures_MIG_ExplicitTolerations_SSHHardening_CLIStatus_And_Metrics covers:
//  1. Explicit taint effects in --toleration-by-resource (NoExecute, PreferNoSchedule) & nvidia.com/mig-*.
//  2. SSH least-privilege hardening (training-bootstrap skips business Secrets, narrowed AcceptEnv,
//     training-sshd Drop:ALL + NVIDIA_VISIBLE_DEVICES=void, port "ssh"->"training-ssh" dedup,
//     rendezvousScope=None custom MASTER_ADDR in spec.env).
//  3. Standalone queue-name=none emits ZERO fake Kueue Admitted Events while setting Admitted=True.
//  4. Live Prometheus histograms training_queue_wait_seconds & training_startup_seconds with custom --gpu-node-labels.
//  5. Real compiled kubectl-training `status` subcommand and concurrent optimistic-lock `stop` retry.
func TestE2E_RefactoredFeatures_MIG_ExplicitTolerations_SSHHardening_CLIStatus_And_Metrics(t *testing.T) {
	ns := newTestNamespace(t, "refactored")
	const customGPULabel = "custom.example.com/gpu-model"
	const migRes corev1.ResourceName = "nvidia.com/mig-1g.5gb"

	mgr := startManager(t, managerOpts{
		watchNamespaces:      []string{ns},
		enableWebhook:        true,
		webhookNamespace:     ns,
		defaultQueueName:     e2eDefaultQueue,
		enforceDefaultQueue:  false,
		gpuLabels:            []string{customGPULabel, render.GPULabel},
		tolerationByResource: "nvidia.com/gpu=gpu-dedicated:NoExecute,nvidia.com/mig-1g.5gb=mig-pool:PreferNoSchedule",
	})

	// 1. MIG accelerator + explicit PreferNoSchedule toleration + standalone no-queue Admitted check.
	verifyMIGAndStandaloneNoQueue(t, ns, migRes)

	// 2. SSH least-privilege hardening, sidecar Drop:ALL, port dedup, & rendezvousScope=None custom MASTER_ADDR.
	verifySSHHardeningAndRendezvousNone(t, ns)

	// 3. Queued task with custom GPU nodeSelector -> Histograms + CLI `status` + concurrent CLI `stop`.
	verifyQueuedHistogramsAndCLIRetry(t, mgr, ns, customGPULabel)
}

func verifyMIGAndStandaloneNoQueue(t *testing.T, ns string, migRes corev1.ResourceName) {
	t.Helper()
	migTask := &trainingv1alpha1.TrainTask{
		Name:      "mig-standalone",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:     e2eRoleWorker,
				Replicas: 1,
				Script:   e2eTestCmd,
				Resources: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse(e2eMem8Gi),
					migRes:                resource.MustParse("2"),
				},
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), migTask); err != nil {
		t.Fatalf("create migTask: %v", err)
	}
	migR1 := roundName(migTask, 1, 1)
	migJS := waitJobSet(t, ns, migR1)
	migPodSpec := migJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if !slices.ContainsFunc(migPodSpec.Tolerations, func(tol corev1.Toleration) bool {
		return tol.Key == "mig-pool" && tol.Effect == corev1.TaintEffectPreferNoSchedule
	}) {
		t.Fatalf("expected mig-pool:PreferNoSchedule toleration, got %+v", migPodSpec.Tolerations)
	}
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: migTask.Name, roundName: migR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: migJS.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	migRunning := waitTaskPhase(t, ns, migTask.Name, trainingv1alpha1.PhaseRunning)
	if migRunning.Status.ResolvedTotalGPUs != 2 {
		t.Fatalf("MIG resolvedTotalGPUs = %d, want 2", migRunning.Status.ResolvedTotalGPUs)
	}
	admittedCond := meta.FindStatusCondition(migRunning.Status.Conditions, trainingv1alpha1.ConditionAdmitted)
	if admittedCond == nil || admittedCond.Status != metav1.ConditionTrue || admittedCond.Message != "queueing disabled" {
		t.Fatalf("standalone Admitted condition = %+v, want True(queueing disabled)", admittedCond)
	}
	var evList eventsv1.EventList
	if err := e2eClient.List(testCtx(t), &evList, client.InNamespace(ns)); err != nil {
		t.Fatalf("list events: %v", err)
	}
	for i := range evList.Items {
		ev := &evList.Items[i]
		if ev.Regarding.Name == migTask.Name && ev.Reason == "Admitted" {
			t.Fatalf("standalone no-queue task must NOT emit fake Kueue Admitted event: %+v", ev)
		}
	}
	completeJobSet(t, ns, migR1, true)
	waitTaskPhase(t, ns, migTask.Name, trainingv1alpha1.PhaseSucceeded)
}

func verifySSHHardeningAndRendezvousNone(t *testing.T, ns string) {
	t.Helper()
	sshTask := &trainingv1alpha1.TrainTask{
		Name:      "ssh-hardened",
		Namespace: ns,
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Env:   []corev1.EnvVar{{Name: "MASTER_ADDR", Value: "custom-master.svc"}},
			Volumes: []trainingv1alpha1.TrainTaskVolume{{
				Name:      "biz-secret",
				MountPath: "/etc/biz",
				Secret:    &corev1.SecretVolumeSource{SecretName: "biz-creds"},
			}},
			SSH: &trainingv1alpha1.SSHSpec{
				SecretName:  "mpi-ssh-key",
				Image:       "registry.local/sshd:v1",
				Port:        2222,
				ServerRoles: []string{e2eRoleWorker},
			},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:            e2eRoleWorker,
				Replicas:        2,
				Script:          "sleep infinity",
				RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
				Resources:       e2eRes("4", e2eMem16Gi, 1),
				Ports:           []trainingv1alpha1.ContainerPortSpec{{Name: "ssh", ContainerPort: 2200}},
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), sshTask); err != nil {
		t.Fatalf("create sshTask: %v", err)
	}
	sshR1 := roundName(sshTask, 1, 1)
	sshJS := waitJobSet(t, ns, sshR1)
	sshPodSpec := sshJS.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if !slices.ContainsFunc(sshPodSpec.Tolerations, func(tol corev1.Toleration) bool {
		return tol.Key == "gpu-dedicated" && tol.Effect == corev1.TaintEffectNoExecute
	}) {
		t.Fatalf("expected gpu-dedicated:NoExecute toleration, got %+v", sshPodSpec.Tolerations)
	}
	var bootC, sshdC *corev1.Container
	for i := range sshPodSpec.InitContainers {
		switch sshPodSpec.InitContainers[i].Name {
		case naming.ReservedContainerBootstrap:
			bootC = &sshPodSpec.InitContainers[i]
		case naming.ReservedContainerSSHD:
			sshdC = &sshPodSpec.InitContainers[i]
		}
	}
	if bootC == nil || sshdC == nil {
		t.Fatalf("expected both training-bootstrap and training-sshd initContainers, got %+v", sshPodSpec.InitContainers)
	}
	for _, vm := range bootC.VolumeMounts {
		if vm.Name == "biz-secret" {
			t.Fatalf("training-bootstrap must NOT mount user secret volume biz-secret: %+v", bootC.VolumeMounts)
		}
	}
	if len(bootC.Command) < 3 ||
		strings.Contains(bootC.Command[2], "AcceptEnv *") ||
		!strings.Contains(bootC.Command[2], "AcceptEnv OMPI_*") {
		t.Fatalf("sshd_config must narrow AcceptEnv without wildcard '*': %v", bootC.Command)
	}
	if sshdC.SecurityContext == nil || sshdC.SecurityContext.Capabilities == nil ||
		!slices.Contains(sshdC.SecurityContext.Capabilities.Drop, corev1.Capability("ALL")) {
		t.Fatalf("training-sshd must drop ALL capabilities, got %+v", sshdC.SecurityContext)
	}
	assertEnvEquals(t, sshdC.Env, "NVIDIA_VISIBLE_DEVICES", "void")
	assertEnvEquals(t, sshPodSpec.Containers[0].Env, "MASTER_ADDR", "custom-master.svc")
	completeJobSet(t, ns, sshR1, true)
	waitTaskPhase(t, ns, sshTask.Name, trainingv1alpha1.PhaseSucceeded)
}

func verifyQueuedHistogramsAndCLIRetry(t *testing.T, mgr *managerProcess, ns, customGPULabel string) {
	t.Helper()
	qTask := &trainingv1alpha1.TrainTask{
		Name:      "queued-hist-cli",
		Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:        e2eTestImage,
			NodeSelector: map[string]string{customGPULabel: "Custom-B200"},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      e2eRoleWorker,
				Replicas:  1,
				Script:    e2eTestCmd,
				Resources: e2eRes("4", e2eMem16Gi, 2),
				Ports:     []trainingv1alpha1.ContainerPortSpec{{Name: e2ePortHTTP, ContainerPort: 8080, Expose: true}},
			}},
		},
	}
	if err := e2eClient.Create(testCtx(t), qTask); err != nil {
		t.Fatalf("create qTask: %v", err)
	}
	qR1 := roundName(qTask, 1, 1)
	waitTaskPhase(t, ns, qTask.Name, trainingv1alpha1.PhaseQueued)
	qJS := setJobSetSuspend(t, ns, qR1, false)
	waitTaskPhase(t, ns, qTask.Name, trainingv1alpha1.PhaseStarting)

	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: qTask.Name, roundName: qR1, runID: 1, round: 1,
		index: 0, nodeName: e2eNode0, jobSetUID: qJS.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	waitTaskPhase(t, ns, qTask.Name, trainingv1alpha1.PhaseRunning)

	// Verify both Prometheus histograms observed with expected queue and custom GPU model labels.
	waitFor(t, "queue_wait and startup histograms observed", func() (bool, error) {
		body := mgr.scrapeMetrics(t)
		qw, okQ := extractMetricValue(body, fmt.Sprintf(`training_queue_wait_seconds_count{queue=%q}`, e2eDefaultQueue))
		st, okS := extractMetricValue(body, `training_startup_seconds_count{gpu_type="Custom-B200"}`)
		if !okQ || qw < 1 || !okS || st < 1 {
			return false, fmt.Errorf("queue_wait=%v(ok=%v) startup=%v(ok=%v)", qw, okQ, st, okS)
		}
		return true, nil
	})

	// Verify `kubectl-training status` prints phase, roles, GPU type, endpoints, and conditions.
	statusOut, err := runCLI(t, "status", qTask.Name, "-n", ns)
	if err != nil {
		t.Fatalf("kubectl-training status failed: %v\n%s", err, statusOut)
	}
	for _, want := range []string{"Running", "Custom-B200", "http=", "WorkersReady"} {
		if !strings.Contains(statusOut, want) {
			t.Fatalf("kubectl-training status missing %q:\n%s", want, statusOut)
		}
	}

	// Patch spec.description concurrently while invoking `kubectl-training stop`/`continue`
	// to verify CLI conflict-resilient patches without starving slow CI runners.
	stopHammer := make(chan struct{})
	var wg sync.WaitGroup
	var bgPatches atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stopHammer:
				return
			default:
			}
			var cur trainingv1alpha1.TrainTask
			if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: qTask.Name}, &cur); err != nil {
				continue
			}
			orig := cur.DeepCopy()
			cur.Spec.Description = fmt.Sprintf("cli-race-%d", i)
			if err := e2eClient.Patch(testCtx(t), &cur, client.MergeFrom(orig)); err == nil {
				bgPatches.Add(1)
			}
			time.Sleep(120 * time.Millisecond)
		}
	}()
	time.Sleep(150 * time.Millisecond)
	cliOut, cliErr := runCLI(t, "stop", qTask.Name, "-n", ns)
	if cliErr != nil {
		close(stopHammer)
		wg.Wait()
		t.Fatalf("kubectl-training stop under contention failed: %v\n%s", cliErr, cliOut)
	}
	// Also exercise optimistic-lock read-modify-write (`continue` + `stop`) while background patches race.
	waitTaskPhase(t, ns, qTask.Name, trainingv1alpha1.PhaseStopped)
	if out, err := runCLI(t, "continue", qTask.Name, "-n", ns); err != nil {
		close(stopHammer)
		wg.Wait()
		t.Fatalf("kubectl-training continue under contention failed: %v\n%s", err, out)
	}
	if out, err := runCLI(t, "stop", qTask.Name, "-n", ns); err != nil {
		close(stopHammer)
		wg.Wait()
		t.Fatalf("kubectl-training second stop under contention failed: %v\n%s", err, out)
	}
	close(stopHammer)
	wg.Wait()
	if bgPatches.Load() == 0 {
		t.Fatal("expected concurrent background spec.description patches during CLI retry test")
	}
	waitTaskPhase(t, ns, qTask.Name, trainingv1alpha1.PhaseStopped)
	assertNoTaskJobSets(t, ns, qTask.Name)
	assertNoTaskServices(t, ns, qTask.Name)
}

// TestE2E_ManagerFailFastConfigValidation verifies the compiled manager binary
// exits non-zero immediately with actionable errors when passed invalid flags.
func TestE2E_ManagerFailFastConfigValidation(t *testing.T) {
	badInvocations := []struct {
		name string
		args []string
		want string
	}{
		{"invalid-master-port", []string{"--default-master-port=80"}, "default-master-port"},
		{"invalid-shm-ratio", []string{"--shared-memory-ratio=2"}, "shared-memory-ratio"},
		{
			"invalid-toleration-effect",
			[]string{"--toleration-by-resource=nvidia.com/gpu=k:BogusEffect"},
			"toleration-by-resource",
		},
		{"invalid-reconciles", []string{"--concurrent-traintask-reconciles=0"}, "concurrent-traintask-reconciles"},
		{"invalid-condition-rule", []string{"--unhealthy-node-conditions==True"}, "unhealthy-node-conditions"},
		{"invalid-fault-regex", []string{"--extra-node-fault-patterns=[unclosed"}, "extra-node-fault-patterns"},
	}
	for _, tc := range badInvocations {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			args := append([]string{
				"--enable-webhook=false",
				"--webhook-port=-1",
				"--metrics-bind-address=0",
				"--health-probe-bind-address=0",
			}, tc.args...)
			cmd := exec.CommandContext(ctx, e2eManagerBin, args...)
			cmd.Env = append(os.Environ(), "KUBECONFIG="+e2eKubeconfig)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("expected manager with %v to fail fast, but exited 0:\n%s", tc.args, out)
			}
			if !strings.Contains(string(out), tc.want) {
				t.Fatalf("expected error output to mention %q, got:\n%s", tc.want, out)
			}
		})
	}
}
