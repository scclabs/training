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

package nodehealth

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/scclabs/training/internal/core"
)

func TestSinkRedactsSecretsAndAvoidsCrossNamespaceCollisions(t *testing.T) {
	s := runtime.NewScheme()
	s.AddKnownTypeWithName(NodeReportGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(NodeReportGVK.GroupVersion().WithKind("NodeReportList"), &unstructured.UnstructuredList{})
	c := fake.NewClientBuilder().WithScheme(s).Build()
	sink := &Sink{Client: c}

	rawEvidence := "NCCL error while downloading https://admin:s3cr3tPass@storage.internal/ckpt?token=hf_ABCDEFGHIJKLMNOPQRSTUVWX Authorization: Bearer super-secret-jwt"
	if err := sink.ReportSuspectedNode(context.Background(), core.SuspectedNodeEvent{
		TaskNamespace: "tenant-a",
		TaskName:      "train-1",
		RunID:         1,
		Round:         1,
		NodeName:      "gn-01",
		Source:        "training",
		Reason:        "NCCLFault",
		Evidence:      rawEvidence,
	}); err != nil {
		t.Fatalf("ReportSuspectedNode A: %v", err)
	}
	if err := sink.ReportSuspectedNode(context.Background(), core.SuspectedNodeEvent{
		TaskNamespace: "tenant-b",
		TaskName:      "train-1",
		RunID:         1,
		Round:         1,
		NodeName:      "gn-01",
		Source:        "training",
		Reason:        "NCCLFault",
		Evidence:      "Xid 79",
	}); err != nil {
		t.Fatalf("ReportSuspectedNode B: %v", err)
	}

	var list unstructured.UnstructuredList
	list.SetGroupVersionKind(NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	if err := c.List(context.Background(), &list); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(list.Items) != 2 {
		t.Fatalf("expected 2 distinct NodeReports across namespaces, got %d", len(list.Items))
	}
	for _, item := range list.Items {
		ev, _, _ := unstructured.NestedString(item.Object, "spec", "evidence")
		for _, leaked := range []string{"s3cr3tPass", "hf_ABCDEFGHIJKLMNOPQRSTUVWX", "super-secret-jwt"} {
			if strings.Contains(ev, leaked) {
				t.Fatalf("cluster-scoped NodeReport leaked secret %q in spec.evidence: %q", leaked, ev)
			}
		}
	}
}
