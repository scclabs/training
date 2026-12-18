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

package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
)

// ensureAutoSSHSecret blindly creates an immutable per-task Ed25519 SSH keypair
// Secret when spec.ssh is enabled without an explicit spec.ssh.secretName.
// It relies solely on write-only secrets create RBAC (no get/list/watch/update/patch/delete)
// and delegates cleanup to Kubernetes garbage collection via OwnerReferences.
func (r *TrainTaskReconciler) ensureAutoSSHSecret(
	ctx context.Context,
	task *trainingv1alpha1.TrainTask,
) error {
	if task == nil || task.Spec.SSH == nil || task.Spec.SSH.SecretName != "" {
		return nil
	}
	if r.DisableAutoSSHSecret {
		return fmt.Errorf("auto SSH secret generation is disabled; set spec.ssh.secretName")
	}

	privPEM, authorizedKey, err := runtimehelper.GenerateEd25519KeyPair()
	if err != nil {
		return fmt.Errorf("generate ssh keypair: %w", err)
	}
	hostPrivPEM, _, err := runtimehelper.GenerateEd25519KeyPair()
	if err != nil {
		return fmt.Errorf("generate ssh host key: %w", err)
	}

	secretName := render.EffectiveSSHSecretName(task)
	secret := &corev1.Secret{
		Name:      secretName,
		Namespace: task.Namespace,
		Labels:    render.TaskSSHSecretLabels(task.Name),
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion:         trainingv1alpha1.GroupVersion.String(),
			Kind:               "TrainTask",
			Name:               task.Name,
			UID:                task.UID,
			Controller:         new(true),
			BlockOwnerDeletion: new(false),
		}},
		Immutable: new(true),
		Type:      corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"id_rsa":               privPEM,
			"id_ed25519":           privPEM,
			"authorized_keys":      authorizedKey,
			"ssh_host_ed25519_key": hostPrivPEM,
		},
	}

	if err := r.Create(ctx, secret); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return fmt.Errorf("create auto SSH secret %s: %w", secretName, err)
	}
	log.FromContext(ctx).V(1).Info("Created auto-generated SSH Secret",
		"trainTask", task.Name, "secret", secretName)
	return nil
}
