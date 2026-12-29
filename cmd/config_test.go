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

package main

import (
	"flag"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestApplyConfigFileAndCLIOverride(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "manager-config.yaml")
	yamlBody := `
deleteFinishedTasksAfterSeconds: 3600
allowRDMAIPCLock: false
defaultQueueName: team-a
defaultWorkerCPU: ""
defaultWorkerMemory: ""
defaultSharedMemorySize: "8Gi"
runtimeImage: "ghcr.io/scclabs/training:v0.10.0"
autoSSHSecret: false
concurrentTrainTaskReconciles: 32
tolerationByResource: "nvidia.com/gpu=nvidia.com/gpu,amd.com/gpu=amd.com/gpu"
defaultEnvByResource:
  amd.com/gpu:
    RCCL_DEBUG: "WARN"
extraNodeFaultPatterns:
  - "(?i)xpu-fabric-fatal"
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("write config file: %v", err)
	}

	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	f := bindFlags(fs)
	if err := fs.Parse([]string{"--config=" + cfgPath, "--default-queue-name=team-b"}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	if err := applyConfigFile(fs, f); err != nil {
		t.Fatalf("applyConfigFile: %v", err)
	}
	if f.DefaultQueueName != "team-b" {
		t.Fatalf("explicit CLI --default-queue-name=team-b must override config team-a, got %q", f.DefaultQueueName)
	}
	if f.ConcurrentTrainTaskReconciles != 32 {
		t.Fatalf("ConcurrentTrainTaskReconciles = %d, want 32", f.ConcurrentTrainTaskReconciles)
	}
	if f.DeleteFinishedTasksAfterSeconds != 3600 {
		t.Fatalf("DeleteFinishedTasksAfterSeconds = %d, want 3600", f.DeleteFinishedTasksAfterSeconds)
	}
	if f.AllowRDMAIPCLock {
		t.Fatal("AllowRDMAIPCLock = true, want false from config")
	}
	if f.DefaultWorkerCPU != "" || f.DefaultWorkerMemory != "" {
		t.Fatalf("empty default worker resources from config must override defaults, got cpu=%q mem=%q",
			f.DefaultWorkerCPU, f.DefaultWorkerMemory)
	}
	if f.DefaultSharedMemorySize != "8Gi" {
		t.Fatalf("DefaultSharedMemorySize = %q, want 8Gi", f.DefaultSharedMemorySize)
	}
	if f.RuntimeImage != "ghcr.io/scclabs/training:v0.10.0" {
		t.Fatalf("RuntimeImage = %q, want ghcr.io/scclabs/training:v0.10.0", f.RuntimeImage)
	}
	if f.AutoSSHSecret {
		t.Fatal("AutoSSHSecret = true, want false from config")
	}
	opts, _, err := buildRenderOptions(f)
	if err != nil {
		t.Fatalf("buildRenderOptions failed: %v", err)
	}
	if opts.RuntimeImage != "ghcr.io/scclabs/training:v0.10.0" {
		t.Fatalf("render.Options.RuntimeImage = %q, want ghcr.io/scclabs/training:v0.10.0", opts.RuntimeImage)
	}
	for _, bad := range []string{"0", "-1Gi", "not-a-qty"} {
		if _, err := parseOptionalPositiveQuantity(bad); err == nil {
			t.Fatalf("parseOptionalPositiveQuantity(%q) succeeded, want error", bad)
		}
	}
	if f.DefaultEnvByResource["amd.com/gpu"]["RCCL_DEBUG"] != "WARN" {
		t.Fatalf("defaultEnvByResource = %+v, want amd.com/gpu RCCL_DEBUG=WARN", f.DefaultEnvByResource)
	}
	if _, leaked := f.DefaultEnvByResource["nvidia.com/gpu"]; leaked {
		t.Fatalf("defaultEnvByResource in config file must replace (not merge) default nvidia.com/gpu entry: %+v",
			f.DefaultEnvByResource)
	}
	// Pattern flag must accept Go regexes starting with character class '['.
	fsPat := flag.NewFlagSet("pat", flag.ContinueOnError)
	fPat := bindFlags(fsPat)
	if err := fsPat.Parse([]string{"--extra-node-fault-patterns=[Ee]rr_HCA"}); err != nil {
		t.Fatalf("expected regex starting with '[' accepted, got %v", err)
	}
	if len(fPat.ExtraNodeFaultPatterns) != 1 || fPat.ExtraNodeFaultPatterns[0] != "[Ee]rr_HCA" {
		t.Fatalf("unexpected ExtraNodeFaultPatterns = %v", fPat.ExtraNodeFaultPatterns)
	}
	if len(f.ExtraNodeFaultPatterns) != 1 || f.ExtraNodeFaultPatterns[0] != "(?i)xpu-fabric-fatal" {
		t.Fatalf("extraNodeFaultPatterns = %v", f.ExtraNodeFaultPatterns)
	}
	tolMap, err := parseResourceTolerationMap(f.TolerationByResource)
	if err != nil || tolMap["amd.com/gpu"] != "amd.com/gpu" {
		t.Fatalf("parseResourceTolerationMap = %v, err=%v", tolMap, err)
	}

	// Unknown or removed legacy keys in strict YAML must fail fast.
	badYAMLs := []string{
		"unknownKey: 123\n",
		"enableWorkspaceIntegration: true\n",
		"spotPriorityClass: low\n",
		"requireNonRoot: true\n",
		"allowCustomServiceAccount: true\n",
		"enhancerEnforceGuardrails: true\n",
	}
	for _, badYAML := range badYAMLs {
		badCfg := filepath.Join(t.TempDir(), "bad.yaml")
		if err := os.WriteFile(badCfg, []byte(badYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		fs2 := flag.NewFlagSet("test2", flag.ContinueOnError)
		f2 := bindFlags(fs2)
		_ = fs2.Parse([]string{"--config=" + badCfg})
		if err := applyConfigFile(fs2, f2); err == nil {
			t.Fatalf("expected strict YAML parse error for %q", badYAML)
		}
	}
}

func TestBuildRenderOptionsFailFastValidation(t *testing.T) {
	// Valid toleration with explicit NoExecute effect must succeed.
	valid := defaultManagerFlags()
	valid.TolerationByResource = "nvidia.com/gpu=nvidia.com/gpu:NoExecute,amd.com/gpu=amd.com/gpu:PreferNoSchedule"
	if _, _, err := buildRenderOptions(valid); err != nil {
		t.Fatalf("expected valid toleration effects accepted, got %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*managerFlags)
	}{
		{"bad-worker-cpu", func(f *managerFlags) { f.DefaultWorkerCPU = "not-cpu" }},
		{"zero-worker-mem", func(f *managerFlags) { f.DefaultWorkerMemory = "0Gi" }},
		{"bad-shm-ratio-zero", func(f *managerFlags) { f.SharedMemoryRatio = 0 }},
		{"bad-shm-ratio-high", func(f *managerFlags) { f.SharedMemoryRatio = 1.5 }},
		{"bad-master-port", func(f *managerFlags) { f.DefaultMasterPort = 80 }},
		{"bad-rdma-per-worker", func(f *managerFlags) { f.RDMAPerWorker = 0 }},
		{"bad-checkpoint-grace", func(f *managerFlags) { f.DefaultCheckpointGraceSeconds = -5 }},
		{"bad-toleration-effect", func(f *managerFlags) { f.TolerationByResource = "nvidia.com/gpu=gpu:BadEffect" }},
		{"bad-qps", func(f *managerFlags) { f.KubeAPIQPS = 0 }},
		{"bad-burst", func(f *managerFlags) { f.KubeAPIBurst = 0 }},
		{"bad-concurrency", func(f *managerFlags) { f.ConcurrentTrainTaskReconciles = 0 }},
		{"bad-preflight-min-replicas-neg", func(f *managerFlags) { f.DefaultPreflightMinReplicas = -1 }},
		{"bad-preflight-timeout-low", func(f *managerFlags) { f.DefaultPreflightTimeoutSeconds = 5 }},
		{"bad-preflight-settle-high", func(f *managerFlags) { f.PreflightSettleSeconds = 60 }},
		{"bad-recovery-priority-class", func(f *managerFlags) { f.RecoveryPriorityClass = "INVALID_UPPER" }},
		{"both-tracks-disabled", func(f *managerFlags) { f.EnableTrainTask = false; f.EnableEnhancer = false }},
		{"bad-enhancer-concurrency", func(f *managerFlags) { f.ConcurrentEnhancerReconciles = 0 }},
		{"bad-shm-ratio-nan", func(f *managerFlags) { f.SharedMemoryRatio = math.NaN() }},
		{"bad-qps-inf", func(f *managerFlags) { f.KubeAPIQPS = math.Inf(1) }},
		{"bad-webhook-port-low", func(f *managerFlags) { f.WebhookPort = -2 }},
		{"bad-webhook-port-high", func(f *managerFlags) { f.WebhookPort = 70000 }},
		{"bad-rdma-overflow", func(f *managerFlags) { f.RDMAPerWorker = math.MaxInt32 + 1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fl := defaultManagerFlags()
			tc.mutate(fl)
			if _, _, err := buildRenderOptions(fl); err == nil {
				t.Fatalf("expected buildRenderOptions to reject %s", tc.name)
			}
		})
	}
}

func TestDefaultManagerFlagsDenyHostNetwork(t *testing.T) {
	fl := defaultManagerFlags()
	if fl.AllowHostNetwork {
		t.Fatalf("default AllowHostNetwork=true; want false so tenant spec.rdma cannot opt into hostNetwork")
	}
	opts, _, err := buildRenderOptions(fl)
	if err != nil {
		t.Fatalf("buildRenderOptions: %v", err)
	}
	if !opts.DisallowHostNetwork {
		t.Fatalf("default render options DisallowHostNetwork=false; want true")
	}
}

func TestHelmChartStandaloneProductionAndWorkspaceOverlays(t *testing.T) {
	helmBin, err := exec.LookPath("helm")
	if err != nil {
		return
	}
	chartDir := filepath.Join("..", "charts", "training")

	// Standalone default install: zero webhook/cert-manager/metrics-auth-rbac/external CRDs.
	standaloneOut, err := exec.Command(helmBin, "template", "tj", chartDir,
		"--set", "metrics.serviceMonitor.enabled=true",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template standalone failed: %v\n%s", err, standaloneOut)
	}
	standaloneText := string(standaloneOut)
	for _, absent := range []string{
		testTrainerAPIGroup, testPodsLogResource,
		"kind: ValidatingWebhookConfiguration", "kind: Certificate",
		"tokenreviews", "subjectaccessreviews", "- configmaps",
		"- networking.k8s.io",
		"--passthrough-label-prefixes=",
	} {
		if strings.Contains(standaloneText, absent) {
			t.Fatalf("standalone default chart should omit %q", absent)
		}
	}
	for _, want := range []string{
		"replicas: 1",
		"--enable-webhook=false",
		"--allow-host-network=false",
		"kind: NetworkPolicy",
		"--metrics-secure=false",
		"--metrics-bind-address=:8080",
		"scheme: http",
		"name: tj-training-metrics",
		"name: POD_NAMESPACE",
		"sizeLimit: 64Mi",
		"terminationGracePeriodSeconds: 30",
	} {
		if !strings.Contains(standaloneText, want) {
			t.Fatalf("standalone rendered chart missing %q", want)
		}
	}

	// Production + Workspace overlays enable HA, webhook (0444 cert volume),
	// HTTPS metrics + auth RBAC, and empty worker CPU/Memory defaults.
	prodOut, err := exec.Command(helmBin, "template", "tj", chartDir,
		"-f", filepath.Join(chartDir, "values-production.yaml"),
		"-f", filepath.Join(chartDir, "values-workspace.yaml"),
		"--set", "controller.configFile=/etc/training/config.yaml",
		"--set", "extraVolumes[0].name=cfg",
		"--set", "extraVolumes[0].configMap.name=training-cfg",
		"--set", "extraVolumeMounts[0].name=cfg",
		"--set", "extraVolumeMounts[0].mountPath=/etc/training",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template production+workspace failed: %v\n%s", err, prodOut)
	}
	prodText := string(prodOut)
	if strings.Contains(prodText, "defaultMode: 256") {
		t.Fatal("webhook-certs must not use 0400 (256) with runAsNonRoot (root:root Secret volume causes EACCES)")
	}
	for _, want := range []string{
		"replicas: 2",
		"--leader-elect",
		"kind: PodDisruptionBudget",
		"kind: ValidatingWebhookConfiguration",
		"defaultMode: 292",
		"tokenreviews",
		"--enable-webhook=true",
		"--metrics-secure=true",
		"--metrics-bind-address=:8443",
		"--default-worker-cpu=\n",
		"--default-worker-memory=\n",
		"--default-shared-memory-size=8Gi",
		"--passthrough-label-prefixes=workspace.scclabs.dev/,modeldock.scclabs.dev/,datadock.scclabs.dev/",
		"--allow-host-network=false",
		"--allow-rdma-ipc-lock=false",
		"--unhealthy-node-conditions=GPUXidError=True,RDMALinkDown=True,GPUHealthy=False",
		"--unhealthy-node-taints=scclabs.dev/node-unhealthy",
		"--default-preflight-min-replicas=0",
		"--default-preflight-timeout-seconds=180",
		"--preflight-settle-seconds=3",
		"--config=/etc/training/config.yaml",
		"mountPath: /etc/training",
	} {
		if !strings.Contains(prodText, want) {
			t.Fatalf("production+workspace rendered chart missing %q", want)
		}
	}

	// Enhancer pure-addon overlay: omits TrainTask CRD and TrainTask webhook, renders Enhancer webhooks.
	enhancerOut, err := exec.Command(helmBin, "template", "tj", chartDir,
		"-f", filepath.Join(chartDir, "values-enhancer.yaml"),
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template enhancer failed: %v\n%s", err, enhancerOut)
	}
	enhancerText := string(enhancerOut)
	for _, absent := range []string{
		"kind: CustomResourceDefinition",
		"vtraintask.training.scclabs.dev",
		"reinvocationPolicy: IfNeeded",
		"- traintasks\n",
		"--enhancer-enforce-guardrails=",
		"--require-non-root=",
		"--denied-priority-classes=",
		"--allowed-runtime-classes=",
		"--allowed-schedulers=",
		"--allow-custom-service-account=",
	} {
		if strings.Contains(enhancerText, absent) {
			t.Fatalf("values-enhancer.yaml must omit %q", absent)
		}
	}
	for _, want := range []string{
		"--enable-traintask=false",
		"--enable-enhancer=true",
		"--enhancer-default-preflight=true",
		"--enhancer-pod-webhook=true",
		"kind: MutatingWebhookConfiguration",
		"mjobset.enhancer.training.scclabs.dev",
		"mpod-labeled.enhancer.training.scclabs.dev",
		"mpod-ns.enhancer.training.scclabs.dev",
		"vjobset.enhancer.training.scclabs.dev",
		"jobset.sigs.k8s.io/jobset-name",
		"operator: DoesNotExist",
		"- namespaces\n",
	} {
		if !strings.Contains(enhancerText, want) {
			t.Fatalf("enhancer rendered chart missing %q", want)
		}
	}
	// Standalone default install (enhancer.enabled=false) must NOT request cluster-wide namespaces RBAC,
	// yet MUST retain core nodes & pods RBAC required by TrainTaskReconciler.
	if strings.Contains(standaloneText, "- namespaces\n") {
		t.Fatal("standalone TrainTask-only install must not grant namespaces RBAC")
	}
	if !strings.Contains(standaloneText, "- nodes\n    - pods\n") {
		t.Fatal("standalone TrainTask-only install must retain core nodes and pods RBAC")
	}

	const setFlag = "--set"
	// Sprig falsy-zero guard: controller.defaultCheckpointGraceSeconds=0 must render 0, not 120.
	zeroGraceOut, err := exec.Command(helmBin, "template", "tj", chartDir,
		setFlag, "controller.defaultCheckpointGraceSeconds=0",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template zero checkpoint grace failed: %v\n%s", err, zeroGraceOut)
	}
	if !strings.Contains(string(zeroGraceOut), "--default-checkpoint-grace-seconds=0") {
		t.Fatalf("expected --default-checkpoint-grace-seconds=0, got:\n%s", zeroGraceOut)
	}

	// configFileOnly=true omits default controller.* flags so YAML --config is authoritative.
	cfgOnlyOut, err := exec.Command(helmBin, "template", "tj", chartDir,
		setFlag, "controller.configFile=/etc/training/config.yaml",
		setFlag, "controller.configFileOnly=true",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template configFileOnly failed: %v\n%s", err, cfgOnlyOut)
	}
	cfgOnlyText := string(cfgOnlyOut)
	if !strings.Contains(cfgOnlyText, "--config=/etc/training/config.yaml") ||
		strings.Contains(cfgOnlyText, "--default-worker-cpu=") {
		t.Fatalf("configFileOnly=true should pass --config and omit default controller.* flags:\n%s", cfgOnlyText)
	}

	const helmTemplateSubcmd = "template"
	// Invalid dual-track Helm combinations must fail fast at template time.
	for _, badArgs := range [][]string{
		{setFlag, "traintask.enabled=false", setFlag, "enhancer.enabled=false"},
		{setFlag, "enhancer.enabled=true", setFlag, "webhook.enabled=false"},
	} {
		args := append([]string{helmTemplateSubcmd, "tj", chartDir}, badArgs...)
		if out, err := exec.Command(helmBin, args...).CombinedOutput(); err == nil {
			t.Fatalf("expected helm template %v to fail, got:\n%s", badArgs, out)
		}
	}
}
