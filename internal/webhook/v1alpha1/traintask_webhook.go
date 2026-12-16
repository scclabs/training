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

// Package v1alpha1 implements admission webhooks for TrainTask and TrainTaskGroup.
package v1alpha1

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/pkg/validation"
)

// TrainTaskWebhook validates TrainTask objects using the shared pkg/validation rules.
type TrainTaskWebhook struct {
	EnforceDefaultQueue       bool
	AllowCustomServiceAccount bool
	AllowedDatasetSchemes     []string
	RequireDatasetCSIDriver   bool
	DatasetCSIDriver          string
}

var _ admission.Validator[*trainingv1alpha1.TrainTask] = &TrainTaskWebhook{}

var traintasklog = logf.Log.WithName("traintask-webhook")

// SetupTrainTaskWebhookWithManager registers the TrainTask webhook with defaults.
func SetupTrainTaskWebhookWithManager(mgr ctrl.Manager) error {
	return SetupTrainTaskWebhookWithValidator(mgr, &TrainTaskWebhook{})
}

// SetupTrainTaskWebhookWithValidator registers a configured TrainTaskWebhook.
func SetupTrainTaskWebhookWithValidator(mgr ctrl.Manager, validator *TrainTaskWebhook) error {
	if validator == nil {
		validator = &TrainTaskWebhook{}
	}
	return ctrl.NewWebhookManagedBy(mgr, &trainingv1alpha1.TrainTask{}).
		WithValidator(validator).
		Complete()
}

func (w *TrainTaskWebhook) options() validation.Options {
	return validation.Options{
		EnforceDefaultQueue:       w.EnforceDefaultQueue,
		AllowCustomServiceAccount: w.AllowCustomServiceAccount,
		AllowedDatasetSchemes:     w.AllowedDatasetSchemes,
		RequireDatasetCSIDriver:   w.RequireDatasetCSIDriver,
		DatasetCSIDriver:          w.DatasetCSIDriver,
	}
}

// ValidateCreate implements admission.Validator.
func (w *TrainTaskWebhook) ValidateCreate(
	_ context.Context,
	task *trainingv1alpha1.TrainTask,
) (admission.Warnings, error) {
	traintasklog.V(1).Info("Validating TrainTask create", "trainTask", task.Name)
	if errs := validation.ValidateTrainTaskCreate(task, w.options()); len(errs) > 0 {
		return nil, apierrors.NewInvalid(schema.GroupKind{
			Group: trainingv1alpha1.GroupVersion.Group,
			Kind:  "TrainTask",
		}, task.Name, errs)
	}
	return nil, nil
}

// ValidateUpdate implements admission.Validator.
func (w *TrainTaskWebhook) ValidateUpdate(
	_ context.Context,
	oldTask, newTask *trainingv1alpha1.TrainTask,
) (admission.Warnings, error) {
	if errs := validation.ValidateTrainTaskUpdate(oldTask, newTask, w.options()); len(errs) > 0 {
		return nil, apierrors.NewInvalid(schema.GroupKind{
			Group: trainingv1alpha1.GroupVersion.Group,
			Kind:  "TrainTask",
		}, newTask.Name, errs)
	}
	return nil, nil
}

// ValidateDelete implements admission.Validator.
func (w *TrainTaskWebhook) ValidateDelete(
	_ context.Context,
	_ *trainingv1alpha1.TrainTask,
) (admission.Warnings, error) {
	return nil, nil
}
