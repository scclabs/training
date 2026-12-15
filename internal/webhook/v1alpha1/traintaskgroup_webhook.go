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
	"reflect"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/batch"
	"github.com/scclabs/trainjob/pkg/validation"
)

// TrainTaskGroupWebhook validates TrainTaskGroup resources before persistence.
type TrainTaskGroupWebhook struct {
	EnforceDefaultQueue       bool
	AllowCustomServiceAccount bool
	AllowedDatasetSchemes     []string
	RequireDatasetCSIDriver   bool
	DatasetCSIDriver          string
}

var _ admission.Validator[*trainjobv1alpha1.TrainTaskGroup] = &TrainTaskGroupWebhook{}

var traintaskgrouplog = logf.Log.WithName("traintaskgroup-webhook")

// SetupTrainTaskGroupWebhookWithValidator registers a configured TrainTaskGroupWebhook.
func SetupTrainTaskGroupWebhookWithValidator(mgr ctrl.Manager, validator *TrainTaskGroupWebhook) error {
	if validator == nil {
		validator = &TrainTaskGroupWebhook{}
	}
	return ctrl.NewWebhookManagedBy(mgr, &trainjobv1alpha1.TrainTaskGroup{}).
		WithValidator(validator).
		Complete()
}

func (w *TrainTaskGroupWebhook) options() validation.Options {
	return validation.Options{
		EnforceDefaultQueue:       w.EnforceDefaultQueue,
		AllowCustomServiceAccount: w.AllowCustomServiceAccount,
		AllowedDatasetSchemes:     w.AllowedDatasetSchemes,
		RequireDatasetCSIDriver:   w.RequireDatasetCSIDriver,
		DatasetCSIDriver:          w.DatasetCSIDriver,
	}
}

// ValidateCreate implements admission.Validator.
func (w *TrainTaskGroupWebhook) ValidateCreate(
	_ context.Context,
	grp *trainjobv1alpha1.TrainTaskGroup,
) (admission.Warnings, error) {
	traintaskgrouplog.V(1).Info("Validating TrainTaskGroup create", "trainTaskGroup", grp.Name)
	return nil, w.validate(grp)
}

// ValidateUpdate implements admission.Validator.
func (w *TrainTaskGroupWebhook) ValidateUpdate(
	_ context.Context,
	oldGrp, newGrp *trainjobv1alpha1.TrainTaskGroup,
) (admission.Warnings, error) {
	if err := w.validate(newGrp); err != nil {
		return nil, err
	}
	return groupUpdateWarnings(oldGrp, newGrp), nil
}

func groupUpdateWarnings(oldGrp, newGrp *trainjobv1alpha1.TrainTaskGroup) admission.Warnings {
	if oldGrp == nil || newGrp == nil {
		return nil
	}
	var warnings admission.Warnings
	if !reflect.DeepEqual(oldGrp.Spec.Template, newGrp.Spec.Template) {
		warnings = append(warnings,
			"spec.template changes only affect newly created members and do not retroactively mutate existing child TrainTasks")
	}
	oldMembers := make(map[string]*trainjobv1alpha1.TrainTaskSpecOverride, len(oldGrp.Spec.Members))
	for i := range oldGrp.Spec.Members {
		oldMembers[oldGrp.Spec.Members[i].Name] = &oldGrp.Spec.Members[i].Spec
	}
	for i := range newGrp.Spec.Members {
		m := &newGrp.Spec.Members[i]
		if prev, exists := oldMembers[m.Name]; exists && !reflect.DeepEqual(prev, &m.Spec) {
			warnings = append(warnings,
				"changes to existing member "+m.Name+" spec do not retroactively mutate its already-created child TrainTask")
		}
	}
	return warnings
}

// ValidateDelete implements admission.Validator.
func (w *TrainTaskGroupWebhook) ValidateDelete(
	_ context.Context,
	_ *trainjobv1alpha1.TrainTaskGroup,
) (admission.Warnings, error) {
	return nil, nil
}

func (w *TrainTaskGroupWebhook) validate(grp *trainjobv1alpha1.TrainTaskGroup) error {
	if errs := batch.ValidateGroup(grp, w.options()); len(errs) > 0 {
		return apierrors.NewInvalid(schema.GroupKind{
			Group: trainjobv1alpha1.GroupVersion.Group,
			Kind:  "TrainTaskGroup",
		}, grp.Name, errs)
	}
	return nil
}
