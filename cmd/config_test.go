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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestApplyConfigFileAndCLIOverride(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "manager-config.yaml")
	yamlBody := `
gpuUtilMetric: rocm_gpu_busy_percent
executionBackend: jobset
shardCount: 4
shardID: 2
deleteFinishedTasksAfterSeconds: 3600
allowRDMAIPCLock: false
allowPreflightInitDevices: false
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("write config file: %v", err)
	}

	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	f := bindFlags(fs)
	if err := fs.Parse([]string{"--config=" + cfgPath, "--shard-id=1"}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	if err := applyConfigFile(fs, f); err != nil {
		t.Fatalf("applyConfigFile: %v", err)
	}
	if f.GPUUtilMetric != "rocm_gpu_busy_percent" {
		t.Fatalf("GPUUtilMetric = %q, want rocm_gpu_busy_percent", f.GPUUtilMetric)
	}
	if f.ExecutionBackend != "jobset" {
		t.Fatalf("ExecutionBackend = %q, want jobset", f.ExecutionBackend)
	}
	if f.ShardCount != 4 {
		t.Fatalf("ShardCount = %d, want 4", f.ShardCount)
	}
	if f.ShardID != 1 {
		t.Fatalf("explicit CLI --shard-id=1 must override config shardID=2, got %d", f.ShardID)
	}
	if f.DeleteFinishedTasksAfterSeconds != 3600 {
		t.Fatalf("DeleteFinishedTasksAfterSeconds = %d, want 3600", f.DeleteFinishedTasksAfterSeconds)
	}
	if f.AllowRDMAIPCLock {
		t.Fatal("AllowRDMAIPCLock = true, want false from config")
	}
	if f.AllowPreflightInitDevices {
		t.Fatal("AllowPreflightInitDevices = true, want false from config")
	}

	// Unknown keys in strict YAML must fail fast.
	badCfg := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(badCfg, []byte("unknownKey: 123\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fs2 := flag.NewFlagSet("test2", flag.ContinueOnError)
	f2 := bindFlags(fs2)
	_ = fs2.Parse([]string{"--config=" + badCfg})
	if err := applyConfigFile(fs2, f2); err == nil {
		t.Fatal("expected strict YAML parse error on unknown config key")
	}
}

func TestHelmChartPDBExtraVolumesAndJobSetRBAC(t *testing.T) {
	helmBin, err := exec.LookPath("helm")
	if err != nil {
		return
	}
	chartDir := filepath.Join("..", "charts", "training")

	// JobSet execution backend swaps trainer.kubeflow.org RBAC for jobsets write verbs.
	jsOut, err := exec.Command(helmBin, "template", "tj", chartDir,
		"-s", "templates/rbac.yaml",
		"--set", "controller.executionBackend=jobset",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template jobset rbac failed: %v\n%s", err, jsOut)
	}
	jsText := string(jsOut)
	if strings.Contains(jsText, "trainer.kubeflow.org") {
		t.Fatalf("jobset backend RBAC should omit trainer.kubeflow.org:\n%s", jsText)
	}
	if !strings.Contains(jsText, "- create") {
		t.Fatalf("jobset backend RBAC must grant write verbs on jobsets:\n%s", jsText)
	}

	// PDB + extraVolumes/extraVolumeMounts + gpuUtilMetric render cleanly.
	out, err := exec.Command(helmBin, "template", "tj", chartDir,
		"--set", "podDisruptionBudget.enabled=true",
		"--set", "controller.gpuUtilMetric=rocm_gpu_busy_percent",
		"--set", "controller.allowRDMAIPCLock=false",
		"--set", "controller.allowPreflightInitDevices=false",
		"--set", "controller.configFile=/etc/training/config.yaml",
		"--set", "extraVolumes[0].name=cfg",
		"--set", "extraVolumes[0].configMap.name=training-cfg",
		"--set", "extraVolumeMounts[0].name=cfg",
		"--set", "extraVolumeMounts[0].mountPath=/etc/training",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template pdb/extraVolumes failed: %v\n%s", err, out)
	}
	rendered := string(out)
	for _, want := range []string{
		"kind: PodDisruptionBudget",
		"--gpu-util-metric=rocm_gpu_busy_percent",
		"--allow-rdma-ipc-lock=false",
		"--allow-preflight-init-devices=false",
		"--config=/etc/training/config.yaml",
		"mountPath: /etc/training",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered chart missing %q", want)
		}
	}
}
