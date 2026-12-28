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
	"errors"
	"fmt"
	"net/http"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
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
	Client    client.Reader
	APIReader client.Reader
	Options   Options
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
	// Never double-mutate verified TrainTask pods or JobSet-owned Pods (handled at the JobSet layer).
	_, isJSPod := verifiedJobSetPod(ctx, m.Client, m.APIReader, req.Namespace, &pod)
	if isVerifiedTrainTaskPod(ctx, m.Client, m.APIReader, req.Namespace, &pod, m.Options) || isJSPod {
		return admission.Allowed("already managed or handled at JobSet layer")
	}

	// Strip untrusted tenant-supplied internal enhancer markers on standalone Pods.
	strippedMarkers := stripInternalPodMarkers(&pod)

	nsLabels, err := loadNamespaceLabels(ctx, m.Client, m.APIReader, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("lookup namespace %q: %w", req.Namespace, err))
	}
	pol, err := ResolvePolicyFor(pod.ObjectMeta, nsLabels, m.Options, true, m.Options.DisableTrainTaskOwnership && isTrainTaskOwnedInPureMode(pod.ObjectMeta))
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
		for _, k := range []string{EnhancerAppliedAnnotation, TargetContainerAnnotation, PreflightEnabledAnnotation, inject.DebugHoldAnnotation} {
			if _, ok := pod.Annotations[k]; ok {
				delete(pod.Annotations, k)
				changed = true
			}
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
	if pol.WorkloadGroup != "" && pod.Annotations[AnnWorkloadGroup] == "" && pod.Labels[AnnWorkloadGroup] == "" {
		pod.Annotations[AnnWorkloadGroup] = pol.WorkloadGroup
	}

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
	if c.TerminationMessagePolicy == "" {
		c.TerminationMessagePolicy = corev1.TerminationMessageFallbackToLogsOnError
	}

	var warnings []string
	debugWrapped := false
	if pol.DebugHoldSeconds > 0 {
		if inject.WrapContainerWithDebugHold(c, pol.DebugHoldSeconds) {
			pod.Annotations[inject.DebugHoldAnnotation] = valTrue
			metrics.RecordEnhancerMutation("Pod", "debug_hold")
			debugWrapped = true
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
		c.StartupProbe = inject.BuildStartupProbeForContainerWithOptions(pfBoot, c.StartupProbe, 0, c.Ports, debugWrapped)
		c.Env = inject.MergeMissingEnv(c.Env, inject.DiscoveryEnvVars(
			true, false, "", false, false, m.Options.RelaxedWorkerSecurity,
		))
		bootCfg := runtimehelper.BootstrapConfig{
			RuntimeDir:    naming.PlatformRuntimePath,
			BinDir:        runtimehelper.RuntimeBinDir,
			InstallBinary: true,
			Preflight:     pfBoot,
		}
		sysSecCtx := inject.HardenedSystemSecurityContext(m.Options.RelaxedWorkerSecurity)
		bootInit := inject.BuiltinBootstrapInitContainer(runtimeImg, c.ImagePullPolicy, bootCfg, bootMounts, sysSecCtx)
		if err := prependInitContainer(&pod.Spec, bootInit); err != nil {
			return nil, err
		}
		pod.Annotations[PreflightEnabledAnnotation] = valTrue
		metrics.RecordEnhancerMutation("Pod", "preflight")
	} else if debugWrapped && c.StartupProbe != nil && runtimeImg != "" {
		bootMounts, err := ensureRuntimeMounts(&pod.Spec, c, false, "")
		if err != nil {
			return nil, err
		}
		c.StartupProbe = inject.BuildStartupProbeForContainerWithOptions(nil, c.StartupProbe, 0, c.Ports, true)
		bootCfg := runtimehelper.BootstrapConfig{
			RuntimeDir:    naming.PlatformRuntimePath,
			BinDir:        runtimehelper.RuntimeBinDir,
			InstallBinary: true,
		}
		sysSecCtx := inject.HardenedSystemSecurityContext(m.Options.RelaxedWorkerSecurity)
		bootInit := inject.BuiltinBootstrapInitContainer(runtimeImg, c.ImagePullPolicy, bootCfg, bootMounts, sysSecCtx)
		if err := prependInitContainer(&pod.Spec, bootInit); err != nil {
			return nil, err
		}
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
// (skipping verified TrainTask pods and JobSet-owned pods already validated at JobSet admission),
// and prevents post-creation tampering with internal enhancer/ownership markers on UPDATE.
type PodValidator struct {
	Client    client.Reader
	APIReader client.Reader
	Options   Options
}

var _ admission.Handler = &PodValidator{}

// Handle implements admission.Handler for Pod CREATE and UPDATE validation.
func (v *PodValidator) Handle(ctx context.Context, req admission.Request) admission.Response {
	switch req.Operation {
	case admissionv1.Create:
		return v.handleCreate(ctx, req)
	case admissionv1.Update:
		return v.handleUpdate(ctx, req)
	default:
		return admission.Allowed("")
	}
}

func (v *PodValidator) handleCreate(ctx context.Context, req admission.Request) admission.Response {
	var pod corev1.Pod
	if err := json.Unmarshal(req.Object.Raw, &pod); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode Pod: %w", err))
	}
	if isVerifiedTrainTaskPod(ctx, v.Client, v.APIReader, req.Namespace, &pod, v.Options) {
		return admission.Allowed("TrainTask-managed Pod skipped")
	}
	if pod.Labels[render.TaskLabel] != "" || pod.Labels[render.ManagedByLabel] == render.ManagedByValue {
		return admission.Denied("reserved TrainTask ownership labels cannot be set on non-TrainTask Pods")
	}
	if js, ok := verifiedJobSetPod(ctx, v.Client, v.APIReader, req.Namespace, &pod); ok {
		if js == nil {
			return admission.Allowed("JobSet-owned Pod handled at JobSet admission")
		}
		nsLabels, err := loadNamespaceLabels(ctx, v.Client, v.APIReader, req.Namespace)
		if err != nil {
			return admission.Errored(http.StatusInternalServerError, fmt.Errorf("lookup namespace %q: %w", req.Namespace, err))
		}
		jsTrainTaskOwned := isVerifiedTrainTaskJobSet(ctx, v.Client, v.APIReader, req.Namespace, js.ObjectMeta, v.Options) ||
			(v.Options.DisableTrainTaskOwnership && isTrainTaskOwnedInPureMode(js.ObjectMeta))
		pol, err := ResolvePolicyFor(js.ObjectMeta, nsLabels, v.Options, false, jsTrainTaskOwned)
		if err != nil || !pol.EnforceGuardrails {
			return admission.Allowed("JobSet-owned Pod handled at JobSet admission")
		}
		if errs := policy.ValidatePodSpec(&pod.Spec, field.NewPath("spec"), v.Options.Guardrails); len(errs) > 0 {
			metrics.RecordEnhancerMutation("Pod", "guardrails_denied")
			return admission.Denied(errs.ToAggregate().Error())
		}
		return admission.Allowed("JobSet-owned Pod handled at JobSet admission")
	}
	if pod.Labels[jobsetv1alpha2.JobSetNameKey] != "" {
		return admission.Denied("jobset.sigs.k8s.io/jobset-name label cannot be spoofed on non-JobSet Pods")
	}
	if pod.Labels[render.ManagedByLabel] == ManagedByValue && pod.Annotations[EnhancerAppliedAnnotation] != valTrue {
		return admission.Denied("reserved training-enhancer managed-by label cannot be set without enhancer admission")
	}

	nsLabels, err := loadNamespaceLabels(ctx, v.Client, v.APIReader, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("lookup namespace %q: %w", req.Namespace, err))
	}
	pol, err := ResolvePolicyFor(pod.ObjectMeta, nsLabels, v.Options, true, v.Options.DisableTrainTaskOwnership && isTrainTaskOwnedInPureMode(pod.ObjectMeta))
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

func (v *PodValidator) handleUpdate(ctx context.Context, req admission.Request) admission.Response {
	if len(req.OldObject.Raw) == 0 {
		return admission.Allowed("")
	}
	var oldPod, newPod corev1.Pod
	if err := json.Unmarshal(req.OldObject.Raw, &oldPod); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode old Pod: %w", err))
	}
	if isVerifiedTrainTaskPod(ctx, v.Client, v.APIReader, req.Namespace, &oldPod, v.Options) {
		return admission.Allowed("TrainTask-managed Pod skipped")
	}
	if err := json.Unmarshal(req.Object.Raw, &newPod); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode new Pod: %w", err))
	}
	for _, k := range []string{render.TaskLabel, render.ManagedByLabel, jobsetv1alpha2.JobSetNameKey} {
		if newPod.Labels[k] != oldPod.Labels[k] {
			return admission.Denied(fmt.Sprintf("ownership label %q cannot be modified on Pod UPDATE", k))
		}
	}
	for _, k := range []string{EnhancerAppliedAnnotation, PreflightEnabledAnnotation, TargetContainerAnnotation, inject.DebugHoldAnnotation} {
		if newPod.Annotations[k] != oldPod.Annotations[k] {
			return admission.Denied(fmt.Sprintf("internal enhancer annotation %q cannot be modified on Pod UPDATE", k))
		}
	}
	if !newPod.DeletionTimestamp.IsZero() {
		return admission.Allowed("deleting Pod allowed")
	}

	nsLabels, err := loadNamespaceLabels(ctx, v.Client, v.APIReader, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("lookup namespace %q: %w", req.Namespace, err))
	}
	var pol ResolvedPolicy
	if js, ok := verifiedJobSetPod(ctx, v.Client, v.APIReader, req.Namespace, &oldPod); ok {
		if js == nil {
			return admission.Allowed("")
		}
		jsTrainTaskOwned := isVerifiedTrainTaskJobSet(ctx, v.Client, v.APIReader, req.Namespace, js.ObjectMeta, v.Options) ||
			(v.Options.DisableTrainTaskOwnership && isTrainTaskOwnedInPureMode(js.ObjectMeta))
		pol, err = ResolvePolicyFor(js.ObjectMeta, nsLabels, v.Options, false, jsTrainTaskOwned)
	} else {
		pol, err = ResolvePolicyFor(newPod.ObjectMeta, nsLabels, v.Options, true, v.Options.DisableTrainTaskOwnership && isTrainTaskOwnedInPureMode(newPod.ObjectMeta))
	}
	if err != nil {
		return admission.Denied(fmt.Sprintf("invalid training enhancer configuration: %v", err))
	}
	if !pol.EnforceGuardrails {
		return admission.Allowed("")
	}
	if errs := policy.ValidatePodSpec(&newPod.Spec, field.NewPath("spec"), v.Options.Guardrails); len(errs) > 0 {
		metrics.RecordEnhancerMutation("Pod", "guardrails_denied")
		return admission.Denied(errs.ToAggregate().Error())
	}
	return admission.Allowed("")
}

func isVerifiedTrainTaskPod(
	ctx context.Context,
	reader, apiReader client.Reader,
	namespace string,
	pod *corev1.Pod,
	opts Options,
) bool {
	if opts.DisableTrainTaskOwnership || !IsTrainTaskOwned(pod.ObjectMeta) {
		return false
	}
	if apiReader == nil || namespace == "" {
		return true
	}
	taskName := pod.Labels[render.TaskLabel]
	if taskName == "" {
		return false
	}
	var tt trainingv1alpha1.TrainTask
	if err := getWithDirectFallback(ctx, reader, apiReader, types.NamespacedName{Namespace: namespace, Name: taskName}, &tt); err != nil {
		return false
	}
	jsName := pod.Labels[jobsetv1alpha2.JobSetNameKey]
	if jsName == "" {
		return false
	}
	var js jobsetv1alpha2.JobSet
	if err := getWithDirectFallback(ctx, reader, apiReader, types.NamespacedName{Namespace: namespace, Name: jsName}, &js); err != nil {
		return false
	}
	if !metav1.IsControlledBy(&js, &tt) {
		return false
	}
	return podHasMatchingJobSetControllerRef(pod, &js)
}

func verifiedJobSetPod(
	ctx context.Context,
	reader, apiReader client.Reader,
	namespace string,
	pod *corev1.Pod,
) (*jobsetv1alpha2.JobSet, bool) {
	if !HasJobOwnerReference(pod.ObjectMeta) {
		return nil, false
	}
	jsName := pod.Labels[jobsetv1alpha2.JobSetNameKey]
	if jsName == "" {
		return nil, false
	}
	if apiReader == nil || namespace == "" {
		return nil, true
	}
	var js jobsetv1alpha2.JobSet
	if err := getWithDirectFallback(ctx, reader, apiReader, types.NamespacedName{Namespace: namespace, Name: jsName}, &js); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, false
		}
		return nil, false
	}
	if !podHasMatchingJobSetControllerRef(pod, &js) {
		return nil, false
	}
	return &js, true
}

func podHasMatchingJobSetControllerRef(pod *corev1.Pod, js *jobsetv1alpha2.JobSet) bool {
	if pod == nil || js == nil {
		return false
	}
	if uid := pod.Labels[jobsetv1alpha2.JobSetUIDKey]; uid != "" && string(js.UID) != uid {
		return false
	}
	for _, ref := range pod.OwnerReferences {
		if ref.Kind != "Job" ||
			(ref.APIVersion != "batch/v1" && !strings.HasPrefix(ref.APIVersion, "batch/")) ||
			ref.UID == "" || ref.Controller == nil || !*ref.Controller {
			continue
		}
		for i := range js.Spec.ReplicatedJobs {
			prefix := js.Name + "-" + js.Spec.ReplicatedJobs[i].Name + "-"
			if strings.HasPrefix(ref.Name, prefix) {
				return true
			}
		}
		if len(js.Spec.ReplicatedJobs) == 0 && strings.HasPrefix(ref.Name, js.Name+"-") {
			return true
		}
	}
	return false
}
