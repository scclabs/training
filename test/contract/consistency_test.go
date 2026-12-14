//go:build contract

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

package contract_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/scclabs/trainjob/pkg/naming"
)

func TestConsistencyAcrossCRDMetricsAndHelm(t *testing.T) {
	// 1. Verify reserved env vars in pkg/naming match the CRD CEL validation rule.
	crdBytes, err := os.ReadFile(filepath.Join("..", "..", "config", "crd", "bases", "trainjob.scclabs.dev_traintasks.yaml"))
	if err != nil {
		t.Fatalf("read TrainTask CRD: %v", err)
	}
	crd := string(crdBytes)
	for _, envName := range []string{
		"TASK_ID", "RUN_ID", "RESTART_COUNT", "NNODES", "NODE_RANK",
		"MASTER_ADDR", "MASTER_PORT", "CHECKPOINT_DIR",
		"ROLE_NAME", "ROLE_INDEX", "ROLE_REPLICAS", "TOTAL_WORKERS", "LEADER_ADDR",
	} {
		if !naming.IsReservedEnv(envName) {
			t.Errorf("pkg/naming.IsReservedEnv(%q) = false, want true", envName)
		}
		if !strings.Contains(crd, "'"+envName+"'") {
			t.Errorf("TrainTask CRD CEL rule missing reserved env %q", envName)
		}
	}

	// 2. Verify Chart.yaml does not grant cluster-wide secrets:get in default rbac.yaml.
	rbacBytes, err := os.ReadFile(filepath.Join("..", "..", "charts", "trainjob", "templates", "rbac.yaml"))
	if err != nil {
		t.Fatalf("read helm rbac.yaml: %v", err)
	}
	if strings.Contains(string(rbacBytes), "- secrets\n") {
		t.Errorf("default ClusterRole must not include cluster-wide secrets permission")
	}

	// 3. Verify PrometheusRule and Grafana dashboard reference real registered metric names.
	metricsSrc, err := os.ReadFile(filepath.Join("..", "..", "internal", "metrics", "metrics.go"))
	if err != nil {
		t.Fatalf("read metrics.go: %v", err)
	}
	metricsText := string(metricsSrc)
	for _, relPath := range []string{
		filepath.Join("..", "..", "charts", "trainjob", "templates", "prometheusrule.yaml"),
		filepath.Join("..", "..", "docs", "dashboards", "trainjob-overview.json"),
	} {
		data, err := os.ReadFile(relPath)
		if err != nil {
			t.Fatalf("read %s: %v", relPath, err)
		}
		content := string(data)
		for _, metricName := range []string{
			"trainjob_round_terminations_total",
			"trainjob_queue_wait_seconds",
			"trainjob_excluded_nodes",
		} {
			if strings.Contains(content, metricName) && !strings.Contains(metricsText, metricName) {
				t.Errorf("%s references metric %q not found in internal/metrics/metrics.go", relPath, metricName)
			}
		}
	}
}
