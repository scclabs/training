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
	"reflect"
	"regexp"
	"strings"
	"testing"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/validation"
)

func TestConsistencyAcrossCRDWebhookMetricsAndHelm(t *testing.T) {
	crdBytes, err := os.ReadFile(filepath.Join("..", "..", "config", "crd", "bases", "training.scclabs.dev_traintasks.yaml"))
	if err != nil {
		t.Fatalf("read TrainTask CRD: %v", err)
	}
	crd := string(crdBytes)

	// Gate 1: Every TrainTaskSpec JSON field must be classified in validation.FrozenSpecFields
	// or validation.MutableSpecFields (and never both), and every frozen field must appear in CRD CEL.
	specType := reflect.TypeFor[trainingv1alpha1.TrainTaskSpec]()
	for i := range specType.NumField() {
		f := specType.Field(i)
		tag := f.Tag.Get("json")
		jsonName, _, _ := strings.Cut(tag, ",")
		if jsonName == "" || jsonName == "-" {
			continue
		}
		isFrozen := validation.FrozenSpecFields[jsonName]
		isMutable := validation.MutableSpecFields[jsonName]
		if !isFrozen && !isMutable {
			t.Errorf("Gate 1: TrainTaskSpec.%s (json:%q) is neither in FrozenSpecFields nor MutableSpecFields", f.Name, jsonName)
		}
		if isFrozen && isMutable {
			t.Errorf("Gate 1: TrainTaskSpec.%s (json:%q) cannot be in both FrozenSpecFields and MutableSpecFields", f.Name, jsonName)
		}
		if jsonName == "roles" {
			if !strings.Contains(crd, "oldSelf.roles") {
				t.Errorf("Gate 1: frozen field \"roles\" missing from TrainTask CRD CEL oldSelf transition rules")
			}
			continue
		}
		if isFrozen && !strings.Contains(crd, "oldSelf."+jsonName) {
			t.Errorf("Gate 1: frozen field %q missing from TrainTask CRD CEL oldSelf transition rules", jsonName)
		}
	}
	roleType := reflect.TypeFor[trainingv1alpha1.RoleSpec]()
	for i := range roleType.NumField() {
		rf := roleType.Field(i)
		rJson, _, _ := strings.Cut(rf.Tag.Get("json"), ",")
		if rJson == "" || rJson == "-" {
			continue
		}
		if !strings.Contains(crd, "oldSelf.roles[i]."+rJson) {
			t.Errorf("Gate 1: RoleSpec.%s (json:%q) missing from TrainTask CRD CEL oldSelf.roles[i] transition rules", rf.Name, rJson)
		}
	}

	// Gate 2: Every reserved env name in pkg/naming.ReservedEnvNames() (Core + Rendezvous)
	// must be enforced in CRD CEL.
	for _, envName := range naming.ReservedEnvNames() {
		if !naming.IsReservedEnv(envName) {
			t.Errorf("Gate 2: pkg/naming.IsReservedEnv(%q) = false, want true", envName)
		}
		if !strings.Contains(crd, "'"+envName+"'") {
			t.Errorf("Gate 2: TrainTask CRD CEL rule missing reserved env %q", envName)
		}
	}

	// Gate 3: Every training_* metric referenced by PrometheusRule and Grafana dashboard
	// must exist in internal/metrics/metrics.go.
	metricsSrc, err := os.ReadFile(filepath.Join("..", "..", "internal", "metrics", "metrics.go"))
	if err != nil {
		t.Fatalf("read metrics.go: %v", err)
	}
	metricsText := string(metricsSrc)
	metricNameRE := regexp.MustCompile(`\btraining_[a-z0-9_]+\b`)
	for _, relPath := range []string{
		filepath.Join("..", "..", "charts", "training", "templates", "prometheusrule.yaml"),
		filepath.Join("..", "..", "docs", "dashboards", "training-overview.json"),
	} {
		data, err := os.ReadFile(relPath)
		if err != nil {
			t.Fatalf("read %s: %v", relPath, err)
		}
		for _, metricName := range metricNameRE.FindAllString(string(data), -1) {
			// Histogram _bucket/_sum/_count suffixes map to their base metric name.
			base := strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(metricName, "_bucket"), "_sum"), "_count")
			if !strings.Contains(metricsText, base) {
				t.Errorf("Gate 3: %s references metric %q (base %q) not registered in internal/metrics/metrics.go", relPath, metricName, base)
			}
		}
	}

	// Gate 4: Helm rbac.yaml & config/rbac/role.yaml least-privilege and zero external CRD coupling.
	// Write-only secrets create (for auto-generated SSH Secrets) is permitted and guarded by
	// .Values.rbac.autoSSHSecret; reading, listing, watching, mutating, or deleting Secrets is forbidden.
	rbacBytes, err := os.ReadFile(filepath.Join("..", "..", "charts", "training", "templates", "rbac.yaml"))
	if err != nil {
		t.Fatalf("read helm rbac.yaml: %v", err)
	}
	rbacText := string(rbacBytes)
	roleBytes, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	if err != nil {
		t.Fatalf("read config/rbac/role.yaml: %v", err)
	}
	roleText := string(roleBytes)
	for _, forbidden := range []string{
		"finalizers",
		"- configmaps\n",
		"pods/log",
		"networking.k8s.io",
		"trainer.kubeflow.org",
		"workspace.scclabs.dev",
		"modelhub.scclabs.dev",
		"modeldock.scclabs.dev",
		"nodehealth.scclabs.dev",
		"nodereports",
	} {
		if strings.Contains(rbacText, forbidden) {
			t.Errorf("Gate 4: charts/training/templates/rbac.yaml contains forbidden rule %q", strings.TrimSpace(forbidden))
		}
		if strings.Contains(roleText, forbidden) {
			t.Errorf("Gate 4: config/rbac/role.yaml contains forbidden rule %q", strings.TrimSpace(forbidden))
		}
	}
	assertWriteOnlySecretsRBAC(t, "config/rbac/role.yaml", roleText)
	assertWriteOnlySecretsRBAC(t, "charts/training/templates/rbac.yaml", rbacText)
	if !strings.Contains(rbacText, ".Values.rbac.autoSSHSecret") {
		t.Errorf("Gate 4: charts/training/templates/rbac.yaml must guard secrets create RBAC with .Values.rbac.autoSSHSecret")
	}
	// Core nodes/pods must remain outside the enhancerEnabled conditional so default TrainTask installs work.
	if enhIdx := strings.Index(rbacText, "{{- if $enhancerEnabled }}"); enhIdx > 0 {
		commonPart := rbacText[:enhIdx]
		if !strings.Contains(commonPart, "- nodes\n") || !strings.Contains(commonPart, "- pods\n") {
			t.Errorf("Gate 4: charts/training/templates/rbac.yaml must grant nodes and pods outside $enhancerEnabled")
		}
	}
	metricsAuthBytes, err := os.ReadFile(filepath.Join("..", "..", "charts", "training", "templates", "metrics-auth-rbac.yaml"))
	if err != nil {
		t.Fatalf("read helm metrics-auth-rbac.yaml: %v", err)
	}
	if !strings.Contains(string(metricsAuthBytes), ".Values.metrics.secure") {
		t.Errorf("Gate 4: charts/training/templates/metrics-auth-rbac.yaml must guard cluster RBAC with .Values.metrics.secure")
	}

	// Gate 5: Metrics Service matches ServiceMonitor selector/port, and Kustomize leader election omits configmaps.
	svcBytes, err := os.ReadFile(filepath.Join("..", "..", "charts", "training", "templates", "services.yaml"))
	if err != nil {
		t.Fatalf("read helm services.yaml: %v", err)
	}
	smBytes, err := os.ReadFile(filepath.Join("..", "..", "charts", "training", "templates", "servicemonitor.yaml"))
	if err != nil {
		t.Fatalf("read helm servicemonitor.yaml: %v", err)
	}
	svcText, smText := string(svcBytes), string(smBytes)
	for _, token := range []string{"app.kubernetes.io/component: metrics", "port: metrics"} {
		if !strings.Contains(smText, token) {
			t.Errorf("Gate 5: servicemonitor.yaml missing expected token %q", token)
		}
	}
	for _, token := range []string{"app.kubernetes.io/component: metrics", "name: metrics"} {
		if !strings.Contains(svcText, token) {
			t.Errorf("Gate 5: services.yaml missing Metrics Service token %q matching ServiceMonitor", token)
		}
	}
	leBytes, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "leader_election_role.yaml"))
	if err != nil {
		t.Fatalf("read leader_election_role.yaml: %v", err)
	}
	if strings.Contains(string(leBytes), "configmaps") {
		t.Errorf("Gate 5: config/rbac/leader_election_role.yaml must not grant configmaps permission")
	}
}

func assertWriteOnlySecretsRBAC(t *testing.T, label, text string) {
	t.Helper()
	// Split rules at "- apiGroups:" boundaries and verify any rule mentioning secrets
	// grants ONLY "create" (never get/list/watch/update/patch/delete/*).
	blocks := strings.Split(text, "- apiGroups:")
	for _, blk := range blocks[1:] {
		if !strings.Contains(blk, "- secrets\n") {
			continue
		}
		verbsIdx := strings.Index(blk, "verbs:")
		if verbsIdx < 0 {
			t.Errorf("Gate 4: %s secrets rule missing verbs section", label)
			continue
		}
		verbsPart := blk[verbsIdx:]
		if endIdx := strings.Index(verbsPart, "---"); endIdx >= 0 {
			verbsPart = verbsPart[:endIdx]
		}
		if endIdx := strings.Index(verbsPart, "{{- end }}"); endIdx >= 0 {
			verbsPart = verbsPart[:endIdx]
		}
		for _, line := range strings.Split(verbsPart, "\n")[1:] {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" || !strings.HasPrefix(trimmed, "-") {
				continue
			}
			verb := strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
			if verb != "create" {
				t.Errorf("Gate 4: %s grants forbidden verb %q on secrets (only write-only 'create' is allowed)", label, verb)
			}
		}
	}
}
