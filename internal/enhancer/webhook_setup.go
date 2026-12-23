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

package enhancer

import (
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// SetupWebhooksWithManager registers JobSet and Pod mutating/validating webhooks
// on the shared controller-runtime webhook server.
func SetupWebhooksWithManager(mgr ctrl.Manager, opts Options) {
	SetupWebhooksWithOptions(mgr, opts, true)
}

// SetupWebhooksWithOptions registers JobSet webhooks and optionally Pod webhooks
// on the shared controller-runtime webhook server.
func SetupWebhooksWithOptions(mgr ctrl.Manager, opts Options, enablePodWebhooks bool) {
	srv := mgr.GetWebhookServer()
	reader := mgr.GetClient()
	apiReader := mgr.GetAPIReader()
	srv.Register(PathMutateJobSet, &admission.Webhook{
		Handler: &JobSetMutator{Client: reader, APIReader: apiReader, Options: opts},
	})
	srv.Register(PathValidateJobSet, &admission.Webhook{
		Handler: &JobSetValidator{Client: reader, APIReader: apiReader, Options: opts},
	})
	if enablePodWebhooks {
		srv.Register(PathMutatePod, &admission.Webhook{
			Handler: &PodMutator{Client: reader, APIReader: apiReader, Options: opts},
		})
		srv.Register(PathValidatePod, &admission.Webhook{
			Handler: &PodValidator{Client: reader, APIReader: apiReader, Options: opts},
		})
	}
}
