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

// Package v1alpha1 implements admission webhooks for TrainTask.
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
	DefaultQueueName            string
	EnforceDefaultQueue         bool
	AllowCustomServiceAccount   bool
	AllowHostNetwork            bool
	RequireNonRoot              bool
	DisableAutoSSHSecret        bool
	RuntimeImageDisabled        bool
	DefaultPreflightMinReplicas int32
	DeniedPriorityClasses       []string
	AllowedRuntimeClasses       []string
	AllowedSchedulers           []string
	PassthroughLabelPrefixes    []string
	GPUResourceNames            []string
	RDMAResourceName            string
}

var _ admission.Validator[*trainingv1alpha1.TrainTask] = &TrainTaskWebhook{}

var traintasklog = logf.Log.WithName("traintask-webhook")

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
		DefaultQueueName:            w.DefaultQueueName,
		EnforceDefaultQueue:         w.EnforceDefaultQueue,
		AllowCustomServiceAccount:   w.AllowCustomServiceAccount,
		AllowHostNetwork:            w.AllowHostNetwork,
		RequireNonRoot:              w.RequireNonRoot,
		DisableAutoSSHSecret:        w.DisableAutoSSHSecret,
		RuntimeImageDisabled:        w.RuntimeImageDisabled,
		DefaultPreflightMinReplicas: w.DefaultPreflightMinReplicas,
		DeniedPriorityClasses:       w.DeniedPriorityClasses,
		AllowedRuntimeClasses:       w.AllowedRuntimeClasses,
		AllowedSchedulers:           w.AllowedSchedulers,
		PassthroughLabelPrefixes:    w.PassthroughLabelPrefixes,
		GPUResourceNames:            w.GPUResourceNames,
		RDMAResourceName:            w.RDMAResourceName,
	}
}

// ValidateCreate implements admission.Validator.
func (w *TrainTaskWebhook) ValidateCreate(
	_ context.Context,
	task *trainingv1alpha1.TrainTask,
) (admission.Warnings, error) {
	traintasklog.V(1).Info("Validating TrainTask create", "trainTask", task.Name)
	opts := w.options()
	if errs := validation.ValidateTrainTaskCreate(task, opts); len(errs) > 0 {
		return nil, apierrors.NewInvalid(schema.GroupKind{
			Group: trainingv1alpha1.GroupVersion.Group,
			Kind:  "TrainTask",
		}, task.Name, errs)
	}
	return validation.CollectWarnings(task, opts), nil
}

// ValidateUpdate implements admission.Validator.
func (w *TrainTaskWebhook) ValidateUpdate(
	_ context.Context,
	oldTask, newTask *trainingv1alpha1.TrainTask,
) (admission.Warnings, error) {
	opts := w.options()
	if errs := validation.ValidateTrainTaskUpdate(oldTask, newTask, opts); len(errs) > 0 {
		return nil, apierrors.NewInvalid(schema.GroupKind{
			Group: trainingv1alpha1.GroupVersion.Group,
			Kind:  "TrainTask",
		}, newTask.Name, errs)
	}
	return validation.CollectWarnings(newTask, opts), nil
}

// ValidateDelete implements admission.Validator.
func (w *TrainTaskWebhook) ValidateDelete(
	_ context.Context,
	_ *trainingv1alpha1.TrainTask,
) (admission.Warnings, error) {
	return nil, nil
}
