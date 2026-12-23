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
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	"github.com/scclabs/training/internal/inject"
	"github.com/scclabs/training/internal/metrics"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/policy"
)

// PodMutator enhances non-JobSet, non-TrainTask training Pods (such as KubeRay RayJob,
// Volcano vcjob, legacy PyTorchJob/MPIJob, or standalone GPU Pods) on CREATE with
// zero third-party CRD coupling.
type PodMutator struct {
	Client  client.Reader
	Options Options
}

var _ admission.Handler = &PodMutator{}

// Handle implements admission.Handler for Pod CREATE mutation.
func (m *PodMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	if req.Operation != admissionv1.Create {
		return admission.Allowed("")
	}
	var pod corev1.Pod
	if err := json.Unmarshal(req.Object.Raw, &pod); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode Pod: %w", err))
	}
	// Never double-mutate TrainTask pods or JobSet-owned Pods (handled at the JobSet layer).
	if IsTrainTaskOwned(pod.ObjectMeta) ||
		(pod.Labels[jobsetv1alpha2.JobSetNameKey] != "" && HasJobOwnerReference(pod.ObjectMeta)) ||
		(pod.Labels[render.ManagedByLabel] == ManagedByValue && HasJobOwnerReference(pod.ObjectMeta)) {
		return admission.Allowed("already managed or handled at JobSet layer")
	}

	// Strip untrusted tenant-supplied internal enhancer markers on standalone Pods.
	strippedMarkers := stripInternalPodMarkers(&pod)

	nsLabels, err := loadNamespaceLabels(ctx, m.Client, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("lookup namespace %q: %w", req.Namespace, err))
	}
	pol, err := ResolvePolicy(pod.ObjectMeta, nsLabels, m.Options, true)
	if err != nil {
		return admission.Denied(fmt.Sprintf("invalid training enhancer configuration: %v", err))
	}
	if !pol.Enabled {
		if !strippedMarkers {
			return admission.Allowed("not opted in")
		}
		marshaled, marshalErr := json.Marshal(&pod)
		if marshalErr != nil {
			return admission.Errored(http.StatusInternalServerError, fmt.Errorf("marshal sanitized Pod: %w", marshalErr))
		}
		return admission.PatchResponseFromRaw(req.Object.Raw, marshaled)
	}

	warnings, err := m.mutatePod(&pod, pol)
	if err != nil {
		return admission.Denied(err.Error())
	}
	marshaled, err := json.Marshal(&pod)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("marshal mutated Pod: %w", err))
	}
	resp := admission.PatchResponseFromRaw(req.Object.Raw, marshaled)
	resp.Warnings = append(resp.Warnings, warnings...)
	return resp
}

func stripInternalPodMarkers(pod *corev1.Pod) bool {
	changed := false
	if pod.Labels != nil && pod.Labels[render.ManagedByLabel] == ManagedByValue {
		delete(pod.Labels, render.ManagedByLabel)
		changed = true
	}
	if pod.Annotations != nil {
		if _, ok := pod.Annotations[EnhancerAppliedAnnotation]; ok {
			delete(pod.Annotations, EnhancerAppliedAnnotation)
			changed = true
		}
	}
	return changed
}

func (m *PodMutator) mutatePod(pod *corev1.Pod, pol ResolvedPolicy) ([]string, error) {
	if pod.Labels == nil {
		pod.Labels = make(map[string]string, 2)
	}
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string, 4)
	}
	pod.Labels[render.ManagedByLabel] = ManagedByValue
	pod.Annotations[EnhancerAppliedAnnotation] = valTrue

	cIdx := TargetContainerIndex(pod.Spec.Containers, pol.ContainerName)
	if cIdx < 0 {
		if pol.ContainerName != "" {
			return []string{fmt.Sprintf(
				"Pod does not contain container %q specified by %s; skipped",
				pol.ContainerName, AnnContainer,
			)}, nil
		}
		return nil, nil
	}
	c := &pod.Spec.Containers[cIdx]
	pod.Annotations[TargetContainerAnnotation] = c.Name

	var warnings []string
	if pol.DebugHoldSeconds > 0 {
		if inject.WrapContainerWithDebugHold(c, pol.DebugHoldSeconds) {
			pod.Annotations[inject.DebugHoldAnnotation] = valTrue
			metrics.RecordEnhancerMutation("Pod", "debug_hold")
		} else {
			warnings = append(warnings,
				"Pod uses implicit image ENTRYPOINT (args-only); debug hold-on-failure skipped")
		}
	}

	runtimeImg := m.Options.EffectiveRuntimeImage()
	pfBoot, pfWarn := m.resolvePodPreflight(pod, c, pol, runtimeImg)
	if pfWarn != "" {
		warnings = append(warnings, pfWarn)
	}
	if pfBoot != nil {
		bootMounts, err := ensureRuntimeMounts(&pod.Spec, c, false, "")
		if err != nil {
			return nil, err
		}
		c.Command, c.Args = inject.WrapCommandWithPreflight(c.Command, c.Args, nil)
		c.StartupProbe = inject.BuildPreflightStartupProbeForContainer(pfBoot, c.StartupProbe, 0, c.Ports)
		c.Env = inject.MergeMissingEnv(c.Env, inject.DiscoveryEnvVars(
			true, false, "", false, false, m.Options.RelaxedWorkerSecurity,
		))
		if c.TerminationMessagePolicy == "" {
			c.TerminationMessagePolicy = corev1.TerminationMessageFallbackToLogsOnError
		}
		bootCfg := runtimehelper.BootstrapConfig{
			RuntimeDir:    naming.PlatformRuntimePath,
			BinDir:        runtimehelper.RuntimeBinDir,
			InstallBinary: true,
			Preflight:     pfBoot,
		}
		sysSecCtx := inject.HardenedSystemSecurityContext(m.Options.RelaxedWorkerSecurity)
		bootInit := inject.BuiltinBootstrapInitContainer(runtimeImg, c.ImagePullPolicy, bootCfg, bootMounts, sysSecCtx)
		prependInitContainer(&pod.Spec, bootInit)
		pod.Annotations[PreflightEnabledAnnotation] = valTrue
		metrics.RecordEnhancerMutation("Pod", "preflight")
	}

	return warnings, nil
}

func (m *PodMutator) resolvePodPreflight(
	pod *corev1.Pod,
	c *corev1.Container,
	pol ResolvedPolicy,
	runtimeImg string,
) (*runtimehelper.PreflightBootstrap, string) {
	if pol.PreflightMode == PreflightModeDisabled || runtimeImg == "" {
		return nil, ""
	}
	gpus := ExtractContainerGPUs(c, m.Options.GPUResourceNames)
	rdma := ContainerUsesRDMA(c, m.Options.RDMAResourceName)
	storageTargets := inject.CollectPVCStorageTargets(&pod.Spec, c)

	active := pol.PreflightMode == PreflightModeAuto || pol.PreflightMode == PreflightModeCustom
	if !active {
		return nil, ""
	}
	if len(c.Command) == 0 {
		return nil, "Pod uses implicit image ENTRYPOINT (args-only); in-place preflight skipped"
	}

	boot := &runtimehelper.PreflightBootstrap{
		RoleName:       c.Name,
		TimeoutSeconds: pol.PreflightTimeoutSeconds,
		ResultFilePath: runtimehelper.PreflightResultPath,
		PassedFilePath: runtimehelper.PreflightPassedPath,
		CustomScript:   pol.PreflightScript,
	}
	switch pol.PreflightMode {
	case PreflightModeCustom:
		boot.CheckGPU = pol.PreflightGPU
		if boot.CheckGPU {
			boot.ExpectedGPUs = gpus
		}
		boot.CheckRDMA = pol.PreflightRDMA || pol.PreflightMinRDMAPorts > 0 || pol.PreflightMinRDMARateGbps > 0
		boot.MinRDMAPorts = pol.PreflightMinRDMAPorts
		boot.MinRDMARateGbps = pol.PreflightMinRDMARateGbps
		boot.CheckStorage = pol.PreflightStorage
		if boot.CheckStorage {
			boot.StorageTargets = storageTargets
			boot.CheckShm = true
		}
	default:
		boot.CheckGPU = gpus > 0
		if boot.CheckGPU {
			boot.ExpectedGPUs = gpus
		}
		boot.CheckRDMA = rdma || pol.PreflightMinRDMAPorts > 0 || pol.PreflightMinRDMARateGbps > 0
		boot.MinRDMAPorts = pol.PreflightMinRDMAPorts
		boot.MinRDMARateGbps = pol.PreflightMinRDMARateGbps
		boot.CheckStorage = len(storageTargets) > 0
		boot.StorageTargets = storageTargets
		boot.CheckShm = hasShmMount(&pod.Spec, c)
	}
	if !boot.CheckGPU && !boot.CheckRDMA && !boot.CheckStorage && !boot.CheckShm && boot.CustomScript == "" {
		return nil, ""
	}
	return boot, ""
}

// PodValidator enforces cluster security guardrails on opted-in standalone Pods
// (skipping TrainTask pods and JobSet-owned pods already validated at JobSet admission).
type PodValidator struct {
	Client  client.Reader
	Options Options
}

var _ admission.Handler = &PodValidator{}

// Handle implements admission.Handler for Pod CREATE validation.
func (v *PodValidator) Handle(ctx context.Context, req admission.Request) admission.Response {
	if req.Operation != admissionv1.Create {
		return admission.Allowed("")
	}
	var pod corev1.Pod
	if err := json.Unmarshal(req.Object.Raw, &pod); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode Pod: %w", err))
	}
	if IsTrainTaskOwned(pod.ObjectMeta) {
		return admission.Allowed("TrainTask-managed Pod skipped")
	}
	if pod.Labels[render.TaskLabel] != "" || pod.Labels[render.ManagedByLabel] == render.ManagedByValue {
		return admission.Denied("reserved TrainTask ownership labels cannot be set on non-TrainTask Pods")
	}
	// Pods owned by an enhanced JobSet (backed by a batch/v1 Job) were validated at JobSet admission.
	if HasJobOwnerReference(pod.ObjectMeta) && pod.Labels[jobsetv1alpha2.JobSetNameKey] != "" {
		return admission.Allowed("JobSet-owned Pod handled at JobSet admission")
	}

	nsLabels, err := loadNamespaceLabels(ctx, v.Client, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("lookup namespace %q: %w", req.Namespace, err))
	}
	pol, err := ResolvePolicy(pod.ObjectMeta, nsLabels, v.Options, true)
	if err != nil {
		return admission.Denied(fmt.Sprintf("invalid training enhancer configuration: %v", err))
	}
	if !pol.EnforceGuardrails {
		return admission.Allowed("")
	}

	errs := policy.ValidatePodSpec(&pod.Spec, field.NewPath("spec"), v.Options.Guardrails)
	if len(errs) > 0 {
		metrics.RecordEnhancerMutation("Pod", "guardrails_denied")
		return admission.Denied(errs.ToAggregate().Error())
	}
	return admission.Allowed("")
}
