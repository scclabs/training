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
deleteFinishedTasksAfterSeconds: 3600
allowRDMAIPCLock: false
defaultQueueName: team-a
concurrentTrainTaskReconciles: 32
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

	// Standalone RBAC grants full CRUD on native jobsets and omits trainer.kubeflow.org, pods/log, and networking.k8s.io.
	jsOut, err := exec.Command(helmBin, "template", "tj", chartDir,
		"-s", "templates/rbac.yaml",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template rbac failed: %v\n%s", err, jsOut)
	}
	jsText := string(jsOut)
	for _, absent := range []string{testTrainerAPIGroup, testPodsLogResource, testNetworkingAPIGroup} {
		if strings.Contains(jsText, absent) {
			t.Fatalf("RBAC should omit %q:\n%s", absent, jsText)
		}
	}
	if !strings.Contains(jsText, "jobset.x-k8s.io") || !strings.Contains(jsText, "- create") {
		t.Fatalf("RBAC must grant write verbs on jobsets:\n%s", jsText)
	}
	// Phase 2 least-privilege RBAC tightening: leader-election role must not request configmaps.
	if strings.Contains(jsText, "- configmaps") {
		t.Fatalf("RBAC must not request configmaps:\n%s", jsText)
	}

	// Metrics Service renders with matching ServiceMonitor labels/port,
	// POD_NAMESPACE, 0444 read-only webhook secret (nonroot 65532 readable), and /tmp sizeLimit.
	metricsOut, err := exec.Command(helmBin, "template", "tj", chartDir,
		"--set", "metrics.serviceMonitor.enabled=true",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template metrics/serviceMonitor failed: %v\n%s", err, metricsOut)
	}
	metricsText := string(metricsOut)
	if strings.Contains(metricsText, "defaultMode: 256") {
		t.Fatal("webhook-certs must not use 0400 (256) with runAsNonRoot (root:root Secret volume causes EACCES)")
	}
	for _, want := range []string{
		"name: tj-training-metrics",
		"app.kubernetes.io/component: metrics",
		"name: metrics",
		"name: POD_NAMESPACE",
		"defaultMode: 292",
		"sizeLimit: 64Mi",
		"terminationGracePeriodSeconds: 30",
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("rendered chart missing %q", want)
		}
	}

	// PDB + extraVolumes/extraVolumeMounts render cleanly.
	out, err := exec.Command(helmBin, "template", "tj", chartDir,
		"--set", "podDisruptionBudget.enabled=true",
		"--set", "controller.allowRDMAIPCLock=false",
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
		"--allow-rdma-ipc-lock=false",
		"--config=/etc/training/config.yaml",
		"mountPath: /etc/training",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered chart missing %q", want)
		}
	}
}
