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

package v1alpha1

import (
	"context"
	"testing"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func TestWebhookSecurityGuardrails(t *testing.T) {
	ctx := context.Background()
	w := &TrainTaskWebhook{
		EnforceDefaultQueue:       true,
		AllowCustomServiceAccount: false,
		AllowHostNetwork:          true,
	}

	// Queue opt-out rejected when EnforceDefaultQueue=true.
	noQ := validTask()
	noQ.Labels = map[string]string{"kueue.x-k8s.io/queue-name": "none"}
	if _, err := w.ValidateCreate(ctx, noQ); err == nil {
		t.Fatal("expected queue opt-out rejected when EnforceDefaultQueue=true")
	}

	// Custom serviceAccount rejected unless operator opts in.
	saTask := validTask()
	saTask.Spec.ServiceAccountName = "custom-sa"
	if _, err := w.ValidateCreate(ctx, saTask); err == nil {
		t.Fatal("expected custom serviceAccount rejected when AllowCustomServiceAccount=false")
	}

	// Internal Kueue labels/annotations rejected.
	spoof := validTask()
	spoof.Labels = map[string]string{"kueue.x-k8s.io/workload": "hijack"}
	if _, err := w.ValidateCreate(ctx, spoof); err == nil {
		t.Fatal("expected internal Kueue control label rejected")
	}

	// hostNetwork RDMA + spreadPolicy=None rejected when AllowHostNetwork=true.
	badSpread := validTask()
	badSpread.Spec.Roles[0].RDMA = new(true)
	badSpread.Spec.Roles[0].SpreadPolicy = trainingv1alpha1.SpreadPolicyNone
	if _, err := w.ValidateCreate(ctx, badSpread); err == nil {
		t.Fatal("expected hostNetwork RDMA + spreadPolicy=None rejected")
	}
}
