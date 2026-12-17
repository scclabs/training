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

// Package nodehealth implements the optional core.FaultSink adapter that files
// cluster-scoped nodehealth.scclabs.dev/v1alpha1 Suspected NodeReports.
package nodehealth

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/scclabs/training/internal/core"
	"github.com/scclabs/training/internal/metrics"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

const maxEvidenceLen = 1024

// NodeReportGVK identifies the optional cluster-scoped nodehealth NodeReport resource.
var NodeReportGVK = schema.GroupVersionKind{
	Group: "nodehealth.scclabs.dev", Version: "v1alpha1", Kind: "NodeReport",
}

// +kubebuilder:rbac:groups=nodehealth.scclabs.dev,resources=nodereports,verbs=create

// Sink submits redacted Suspected NodeReports via unstructured client.
type Sink struct {
	Client client.Writer
}

// ReportSuspectedNode creates a redacted Suspected NodeReport, silently degrading
// if the NodeReport CRD is not installed or the report already exists.
func (s *Sink) ReportSuspectedNode(ctx context.Context, ev core.SuspectedNodeEvent) error {
	if s == nil || s.Client == nil || ev.NodeName == "" {
		return nil
	}
	if err := naming.ValidateResourceName(ev.NodeName); err != nil {
		return nil
	}
	// Always redact credentials BEFORE truncating so partial secrets at boundaries
	// can never survive into a cluster-scoped NodeReport object.
	evidence := truncateEvidence(naming.RedactSecrets(ev.Evidence))
	source := ev.Source
	if source == "" {
		source = "training"
	}
	reportName := naming.QualifiedName(
		fmt.Sprintf("%s-%s-r%d-%d", ev.TaskNamespace, ev.TaskName, ev.RunID, ev.Round),
		ev.NodeName,
	)
	report := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": NodeReportGVK.GroupVersion().String(),
		"kind":       NodeReportGVK.Kind,
		"metadata": map[string]any{
			"name": reportName,
			"labels": map[string]any{
				render.ManagedByLabel: render.ManagedByValue,
				render.TaskLabel:      ev.TaskName,
			},
		},
		"spec": map[string]any{
			"nodeName": ev.NodeName,
			"severity": "Suspected",
			"source":   source,
			"taskRef":  ev.TaskNamespace + "/" + ev.TaskName,
			"reason":   ev.Reason,
			"evidence": evidence,
		},
	}}
	if err := s.Client.Create(ctx, report); err != nil {
		if apierrors.IsAlreadyExists(err) {
			metrics.NodeReportsTotal.WithLabelValues(source, "exists").Inc()
			return nil
		}
		if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
			metrics.NodeReportsTotal.WithLabelValues(source, "skipped").Inc()
			return nil
		}
		metrics.NodeReportsTotal.WithLabelValues(source, "error").Inc()
		log.FromContext(ctx).V(1).Info("Failed to submit NodeReport",
			"trainTask", ev.TaskName, "node", ev.NodeName, "err", err)
		return err
	}
	metrics.NodeReportsTotal.WithLabelValues(source, "created").Inc()
	return nil
}

func truncateEvidence(msg string) string {
	if len(msg) <= maxEvidenceLen {
		return msg
	}
	cut := len(msg) - maxEvidenceLen
	for cut < len(msg) && !utf8.RuneStart(msg[cut]) {
		cut++
	}
	msg = msg[cut:]
	if idx := strings.IndexByte(msg, '\n'); idx >= 0 && idx < len(msg)-1 {
		msg = msg[idx+1:]
	}
	return "..." + msg
}
