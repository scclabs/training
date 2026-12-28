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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path"
	"slices"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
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

var enhancerWebhookLog = logf.Log.WithName("enhancer-webhook")

// JobSetMutator mutates opted-in external JobSets (including those created by
// Kubeflow Trainer v2) on CREATE, and protects injected immutable fields against
// upstream Server-Side Apply drift on UPDATE.
type JobSetMutator struct {
	Client    client.Reader
	APIReader client.Reader
	Options   Options
}

var _ admission.Handler = &JobSetMutator{}

// Handle implements admission.Handler for JobSet CREATE and UPDATE.
func (m *JobSetMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	if req.Operation == admissionv1.Update {
		return m.handleUpdate(ctx, req)
	}
	if req.Operation != admissionv1.Create {
		return admission.Allowed("")
	}

	var js jobsetv1alpha2.JobSet
	if err := json.Unmarshal(req.Object.Raw, &js); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode JobSet: %w", err))
	}
	verifiedTT := isVerifiedTrainTaskJobSet(ctx, m.Client, m.APIReader, req.Namespace, js.ObjectMeta, m.Options)
	if verifiedTT {
		return admission.Allowed("TrainTask-managed JobSet skipped")
	}

	// Strip untrusted tenant-supplied internal controller markers before evaluating opt-in.
	strippedMarkers := stripInternalJobSetMarkers(&js)

	nsLabels, err := loadNamespaceLabels(ctx, m.Client, m.APIReader, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("lookup namespace %q: %w", req.Namespace, err))
	}
	pol, err := ResolvePolicyFor(js.ObjectMeta, nsLabels, m.Options, false, m.Options.DisableTrainTaskOwnership && isTrainTaskOwnedInPureMode(js.ObjectMeta))
	if err != nil {
		return admission.Denied(fmt.Sprintf("invalid training enhancer configuration: %v", err))
	}
	if !pol.Enabled {
		if !strippedMarkers {
			return admission.Allowed("not opted in")
		}
		marshaled, marshalErr := json.Marshal(&js)
		if marshalErr != nil {
			return admission.Errored(http.StatusInternalServerError, fmt.Errorf("marshal sanitized JobSet: %w", marshalErr))
		}
		return admission.PatchResponseFromRaw(req.Object.Raw, marshaled)
	}

	warnings, err := m.mutateJobSet(&js, req.Namespace, pol)
	if err != nil {
		return admission.Denied(err.Error())
	}

	marshaled, err := json.Marshal(&js)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("marshal mutated JobSet: %w", err))
	}
	resp := admission.PatchResponseFromRaw(req.Object.Raw, marshaled)
	resp.Warnings = append(resp.Warnings, warnings...)
	return resp
}

func isVerifiedTrainTaskJobSet(
	ctx context.Context,
	reader, apiReader client.Reader,
	namespace string,
	meta metav1.ObjectMeta,
	opts Options,
) bool {
	if opts.DisableTrainTaskOwnership || !IsTrainTaskJobSet(meta) {
		return false
	}
	// When an authoritative live APIReader is wired (production/envtest), confirm that the
	// referenced TrainTask actually exists in the same namespace with matching UID so tenants
	// cannot forge a fake TrainTask OwnerReference to bypass enhancer guardrails.
	if apiReader == nil || namespace == "" {
		return true
	}
	for _, ref := range meta.OwnerReferences {
		if ref.Kind != "TrainTask" || !strings.HasPrefix(ref.APIVersion, "training.scclabs.dev/") {
			continue
		}
		var tt trainingv1alpha1.TrainTask
		err := getWithDirectFallback(ctx, reader, apiReader, types.NamespacedName{Namespace: namespace, Name: ref.Name}, &tt)
		if err == nil && tt.UID == ref.UID &&
			meta.Labels[render.TaskLabel] == ref.Name &&
			meta.Labels[render.ManagedByLabel] == render.ManagedByValue {
			return true
		}
	}
	return false
}

// getWithDirectFallback reads from the informer cache reader when available and falls back to
// apiReader on any cache miss or namespace-scope error (such as multiNamespaceCache errors when
// --watch-namespaces restricts informers while cluster-scoped webhooks receive requests).
func getWithDirectFallback(
	ctx context.Context,
	reader, apiReader client.Reader,
	key types.NamespacedName,
	obj client.Object,
) error {
	if reader != nil {
		err := reader.Get(ctx, key, obj)
		if err == nil {
			return nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || apiReader == nil {
			return err
		}
	}
	if apiReader != nil {
		return apiReader.Get(ctx, key, obj)
	}
	return apierrors.NewNotFound(corev1.Resource("object"), key.Name)
}

func stripInternalJobSetMarkers(js *jobsetv1alpha2.JobSet) bool {
	changed := false
	if js.Labels != nil && js.Labels[render.ManagedByLabel] == ManagedByValue {
		delete(js.Labels, render.ManagedByLabel)
		changed = true
	}
	if js.Annotations != nil {
		for _, k := range []string{EnhancerAppliedAnnotation, AutoSSHSecretAnnotation} {
			if _, ok := js.Annotations[k]; ok {
				delete(js.Annotations, k)
				changed = true
			}
		}
	}
	for i := range js.Spec.ReplicatedJobs {
		podTpl := &js.Spec.ReplicatedJobs[i].Template.Spec.Template
		if podTpl.Labels != nil && podTpl.Labels[render.ManagedByLabel] == ManagedByValue {
			delete(podTpl.Labels, render.ManagedByLabel)
			changed = true
		}
		if podTpl.Annotations != nil {
			for _, k := range []string{TargetContainerAnnotation, PreflightEnabledAnnotation, inject.DebugHoldAnnotation} {
				if _, ok := podTpl.Annotations[k]; ok {
					delete(podTpl.Annotations, k)
					changed = true
				}
			}
		}
	}
	return changed
}

// handleUpdate preserves enhancer-injected immutable fields when an upstream controller
// (such as Kubeflow Trainer v2) re-applies the unmutated JobSet template via Server-Side Apply,
// while letting legitimate mutable changes (such as Kueue toggling spec.suspend) pass through.
func (m *JobSetMutator) handleUpdate(ctx context.Context, req admission.Request) admission.Response {
	if len(req.OldObject.Raw) == 0 {
		return admission.Allowed("")
	}
	var oldJS, newJS jobsetv1alpha2.JobSet
	if err := json.Unmarshal(req.OldObject.Raw, &oldJS); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode old JobSet: %w", err))
	}
	if oldJS.Annotations[EnhancerAppliedAnnotation] != valTrue ||
		isVerifiedTrainTaskJobSet(ctx, m.Client, m.APIReader, req.Namespace, oldJS.ObjectMeta, m.Options) {
		return admission.Allowed("")
	}
	if err := json.Unmarshal(req.Object.Raw, &newJS); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode new JobSet: %w", err))
	}

	if !restoreJobSetEnhancements(&oldJS, &newJS) {
		return admission.Allowed("")
	}

	marshaled, err := json.Marshal(&newJS)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("marshal restored JobSet: %w", err))
	}
	enhancerWebhookLog.V(1).Info("Preserved JobSet enhancements across upstream update",
		"jobSet", newJS.Name, "namespace", req.Namespace)
	return admission.PatchResponseFromRaw(req.Object.Raw, marshaled)
}

type roleMutationFlags struct {
	preflight bool
	ssh       bool
	hostfile  bool
	debug     bool
}

func (m *JobSetMutator) mutateJobSet(
	js *jobsetv1alpha2.JobSet,
	namespace string,
	pol ResolvedPolicy,
) ([]string, error) {
	if js.Labels == nil {
		js.Labels = make(map[string]string, 2)
	}
	if js.Annotations == nil {
		js.Annotations = make(map[string]string, 4)
	}
	js.Labels[render.ManagedByLabel] = ManagedByValue
	js.Annotations[EnhancerAppliedAnnotation] = valTrue

	runtimeImg := m.Options.EffectiveRuntimeImage()
	if err := m.validateRuntimePrereqs(pol, runtimeImg); err != nil {
		return nil, err
	}

	sshSecretName := resolveJobSetSSHSecret(js, namespace, pol)
	hostfileBoot, warnings := m.buildJobSetHostfile(js, pol)

	var used roleMutationFlags
	for i := range js.Spec.ReplicatedJobs {
		roleWarns, roleErr := m.mutateReplicatedJob(
			&js.Spec.ReplicatedJobs[i], js.Spec.ReplicatedJobs, pol, runtimeImg, sshSecretName, hostfileBoot, &used,
		)
		if roleErr != nil {
			return nil, roleErr
		}
		warnings = append(warnings, roleWarns...)
	}
	if !used.ssh {
		delete(js.Annotations, AutoSSHSecretAnnotation)
	}

	if len(pol.FastFailExitCodes) > 0 || pol.IgnorePreemptionRestarts {
		fpMutated, skipped := inject.InjectJobSetFailurePolicy(js, pol.FastFailExitCodes, pol.IgnorePreemptionRestarts)
		if skipped {
			warnings = append(warnings,
				"JobSet failurePolicy/PodFailurePolicy injection skipped because a ReplicatedJob sets restartPolicy != Never")
		} else if fpMutated {
			metrics.RecordEnhancerMutation("JobSet", "failure_policy")
		}
	}

	recordJobSetMutationMetrics(used)
	return warnings, nil
}

func (m *JobSetMutator) validateRuntimePrereqs(pol ResolvedPolicy, runtimeImg string) error {
	if pol.SSHBuiltin {
		if runtimeImg == "" {
			return fmt.Errorf("enhance.training.scclabs.dev/ssh=builtin requires operator --runtime-image")
		}
		if pol.SSHSecret == "" && !m.Options.AutoSSHSecret {
			return fmt.Errorf("auto SSH secret generation is disabled; set %s", AnnSSHSecret)
		}
	}
	if pol.HostfileFormat != "" && runtimeImg == "" {
		return fmt.Errorf("enhance.training.scclabs.dev/hostfile requires operator --runtime-image")
	}
	return nil
}

func resolveJobSetSSHSecret(js *jobsetv1alpha2.JobSet, namespace string, pol ResolvedPolicy) string {
	if !pol.SSHBuiltin {
		delete(js.Annotations, AutoSSHSecretAnnotation)
		return ""
	}
	if pol.SSHSecret != "" {
		delete(js.Annotations, AutoSSHSecretAnnotation)
		return pol.SSHSecret
	}
	prefix := js.Name
	if prefix == "" {
		prefix = naming.Sanitize(js.GenerateName)
	}
	if prefix == "" {
		prefix = "js"
	}
	seed := fmt.Sprintf("%s/%s/%s", namespace, prefix, randomHex8())
	secretName := naming.AutoSSHSecretName(prefix, seed)
	js.Annotations[AutoSSHSecretAnnotation] = secretName
	return secretName
}

func effectiveJobSetSubdomain(js *jobsetv1alpha2.JobSet) string {
	if js != nil && js.Spec.Network != nil && js.Spec.Network.Subdomain != "" {
		return js.Spec.Network.Subdomain
	}
	if js != nil {
		return js.Name
	}
	return ""
}

func (m *JobSetMutator) buildJobSetHostfile(
	js *jobsetv1alpha2.JobSet,
	pol ResolvedPolicy,
) (*runtimehelper.HostfileBootstrap, []string) {
	if pol.HostfileFormat == "" {
		return nil, nil
	}
	if js.Name == "" {
		return nil, []string{
			"enhance.training.scclabs.dev/hostfile skipped because JobSet uses generateName without a deterministic metadata.name",
		}
	}
	roles := make([]runtimehelper.HostfileRole, 0, len(js.Spec.ReplicatedJobs))
	for i := range js.Spec.ReplicatedJobs {
		rj := &js.Spec.ReplicatedJobs[i]
		if len(pol.HostfileRoles) > 0 && !slices.Contains(pol.HostfileRoles, rj.Name) {
			continue
		}
		roles = append(roles, runtimehelper.HostfileRole{
			Name:        rj.Name,
			Replicas:    replicatedJobCompletions(rj),
			JobReplicas: max(rj.Replicas, 1),
			Slots:       replicatedJobSlots(rj, pol.ContainerName, m.Options.GPUResourceNames),
		})
	}
	return &runtimehelper.HostfileBootstrap{
		JobSet:    js.Name,
		Subdomain: effectiveJobSetSubdomain(js),
		Format:    pol.HostfileFormat,
		Roles:     roles,
	}, nil
}

func (m *JobSetMutator) mutateReplicatedJob(
	rj *jobsetv1alpha2.ReplicatedJob,
	allRoles []jobsetv1alpha2.ReplicatedJob,
	pol ResolvedPolicy,
	runtimeImg, sshSecretName string,
	hostfileBoot *runtimehelper.HostfileBootstrap,
	used *roleMutationFlags,
) ([]string, error) {
	podTpl := &rj.Template.Spec.Template
	if podTpl.Labels == nil {
		podTpl.Labels = make(map[string]string, 2)
	}
	if podTpl.Annotations == nil {
		podTpl.Annotations = make(map[string]string, 4)
	}
	podTpl.Labels[render.ManagedByLabel] = ManagedByValue

	cIdx := TargetContainerIndex(podTpl.Spec.Containers, pol.ContainerName)
	if cIdx < 0 {
		if pol.ContainerName != "" {
			return []string{fmt.Sprintf(
				"replicatedJob %q does not contain container %q specified by %s; skipped",
				rj.Name, pol.ContainerName, AnnContainer,
			)}, nil
		}
		return nil, nil
	}
	c := &podTpl.Spec.Containers[cIdx]
	podTpl.Annotations[TargetContainerAnnotation] = c.Name
	if c.TerminationMessagePolicy == "" {
		c.TerminationMessagePolicy = corev1.TerminationMessageFallbackToLogsOnError
	}

	var warnings []string
	pfBoot, pfWarn := m.resolveRolePreflight(rj, c, pol, runtimeImg)
	if pfWarn != "" {
		warnings = append(warnings, pfWarn)
	}

	debugWrapped := false
	if pol.DebugHoldSeconds > 0 {
		if inject.WrapContainerWithDebugHold(c, pol.DebugHoldSeconds) {
			podTpl.Annotations[inject.DebugHoldAnnotation] = valTrue
			used.debug = true
			debugWrapped = true
		} else {
			warnings = append(warnings, fmt.Sprintf(
				"replicatedJob %q uses implicit image ENTRYPOINT (args-only); debug hold-on-failure skipped", rj.Name))
		}
	}

	isSSHServer := pol.SSHBuiltin && roleMatchesSSHServer(pol.SSHServerRoles, rj.Name, allRoles)
	isSSHClient := pol.SSHBuiltin && (len(pol.SSHClientRoles) == 0 || slices.Contains(pol.SSHClientRoles, rj.Name))
	if isSSHServer && len(c.Command) == 0 && ExtractContainerGPUs(c, m.Options.GPUResourceNames) > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"replicatedJob %q uses implicit image ENTRYPOINT (args-only) with built-in SSH; sidecar sshd runs in worker image without sharing main container GPU allocation",
			rj.Name))
	}
	needsDebugStartupProbe := debugWrapped && pfBoot == nil && c.StartupProbe != nil && runtimeImg != ""
	if pfBoot == nil && hostfileBoot == nil && !isSSHServer && !isSSHClient && !needsDebugStartupProbe {
		return warnings, nil
	}

	if err := m.injectRoleRuntime(
		podTpl, c, pol, runtimeImg, sshSecretName, hostfileBoot, pfBoot, isSSHServer, isSSHClient, debugWrapped,
	); err != nil {
		return nil, fmt.Errorf("replicatedJob %q: %w", rj.Name, err)
	}
	if pfBoot != nil {
		used.preflight = true
	}
	if isSSHServer || isSSHClient {
		used.ssh = true
	}
	if hostfileBoot != nil {
		used.hostfile = true
	}
	return warnings, nil
}

func (m *JobSetMutator) injectRoleRuntime(
	podTpl *corev1.PodTemplateSpec,
	c *corev1.Container,
	pol ResolvedPolicy,
	runtimeImg, sshSecretName string,
	hostfileBoot *runtimehelper.HostfileBootstrap,
	pfBoot *runtimehelper.PreflightBootstrap,
	isSSHServer, isSSHClient, debugHold bool,
) error {
	bootstrapMounts, err := ensureRuntimeMounts(&podTpl.Spec, c, isSSHServer || isSSHClient, sshSecretName)
	if err != nil {
		return err
	}
	inContainerSSHD := isSSHServer && len(c.Command) > 0
	var sshdArgs *inject.BuiltinSSHDArgs
	if isSSHServer {
		a := inject.DefaultBuiltinSSHDArgs(pol.SSHPort)
		sshdArgs = &a
	}

	installProbeBinary := false
	if pfBoot != nil {
		var wrapSSH *inject.BuiltinSSHDArgs
		var probeSSHPort int32
		if inContainerSSHD {
			wrapSSH = sshdArgs
			probeSSHPort = pol.SSHPort
		}
		c.Command, c.Args = inject.WrapCommandWithPreflight(c.Command, c.Args, wrapSSH)
		c.StartupProbe = inject.BuildStartupProbeForContainerWithOptions(pfBoot, c.StartupProbe, probeSSHPort, c.Ports, debugHold)
		podTpl.Annotations[PreflightEnabledAnnotation] = valTrue
	} else {
		var probeSSHPort int32
		if inContainerSSHD {
			c.Command, c.Args = inject.WrapCommandWithBuiltinSSHD(c.Command, c.Args, *sshdArgs)
			probeSSHPort = pol.SSHPort
			if c.StartupProbe == nil && !debugHold {
				c.StartupProbe = inject.SSHDStartupProbe(pol.SSHPort)
			}
		}
		if debugHold && (c.StartupProbe != nil || probeSSHPort > 0) {
			c.StartupProbe = inject.BuildStartupProbeForContainerWithOptions(nil, c.StartupProbe, probeSSHPort, c.Ports, true)
			installProbeBinary = true
		}
	}

	if inContainerSSHD {
		c.Ports = inject.AppendSSHDPortForPod(&podTpl.Spec, c.Ports, pol.SSHPort)
	}
	c.Env = inject.MergeMissingEnv(c.Env, inject.DiscoveryEnvVars(
		pfBoot != nil, hostfileBoot != nil, pol.HostfileFormat, isSSHClient, pol.SSHBuiltin, m.Options.RelaxedWorkerSecurity,
	))
	bootCfg := buildBootstrapConfig(pol, hostfileBoot, pfBoot, isSSHServer, isSSHClient, installProbeBinary)
	sysSecCtx := inject.HardenedSystemSecurityContext(m.Options.RelaxedWorkerSecurity)
	if err := prependInitContainer(&podTpl.Spec, inject.BuiltinBootstrapInitContainer(
		runtimeImg, c.ImagePullPolicy, bootCfg, bootstrapMounts, sysSecCtx,
	)); err != nil {
		return err
	}
	if isSSHServer && !inContainerSSHD {
		sidecarImg := strings.TrimSpace(c.Image)
		if sidecarImg == "" {
			sidecarImg = runtimeImg
		}
		sidecarSecCtx := sshdSidecarSecurityContext(podTpl.Spec.SecurityContext, c.SecurityContext, m.Options.RelaxedWorkerSecurity)
		sidecar := inject.BuiltinSSHDSidecar(
			sidecarImg, c.ImagePullPolicy, c.WorkingDir, *sshdArgs, c.VolumeMounts, c.Env, c.EnvFrom, sidecarSecCtx,
		)
		if len(sidecar.Ports) > 0 {
			sidecar.Ports[0].Name = inject.PickSSHPortName(&podTpl.Spec)
		}
		if err := appendInitContainerIfMissing(&podTpl.Spec, sidecar); err != nil {
			return err
		}
	}
	return nil
}

func sshdSidecarSecurityContext(
	podSec *corev1.PodSecurityContext,
	cSec *corev1.SecurityContext,
	relaxed bool,
) *corev1.SecurityContext {
	sc := inject.HardenedSystemSecurityContext(relaxed)
	if cSec != nil && cSec.RunAsUser != nil && *cSec.RunAsUser > 0 {
		sc.RunAsUser = new(*cSec.RunAsUser)
	} else if podSec != nil && podSec.RunAsUser != nil && *podSec.RunAsUser > 0 {
		sc.RunAsUser = new(*podSec.RunAsUser)
	}
	if cSec != nil && cSec.RunAsGroup != nil && *cSec.RunAsGroup > 0 {
		sc.RunAsGroup = new(*cSec.RunAsGroup)
	} else if podSec != nil && podSec.RunAsGroup != nil && *podSec.RunAsGroup > 0 {
		sc.RunAsGroup = new(*podSec.RunAsGroup)
	}
	return sc
}

func buildBootstrapConfig(
	pol ResolvedPolicy,
	hostfileBoot *runtimehelper.HostfileBootstrap,
	pfBoot *runtimehelper.PreflightBootstrap,
	isSSHServer, isSSHClient, installProbeBinary bool,
) runtimehelper.BootstrapConfig {
	cfg := runtimehelper.BootstrapConfig{
		RuntimeDir:    naming.PlatformRuntimePath,
		BinDir:        runtimehelper.RuntimeBinDir,
		InstallBinary: pfBoot != nil || pol.SSHBuiltin || installProbeBinary,
		Hostfile:      hostfileBoot,
		Preflight:     pfBoot,
	}
	if isSSHClient {
		cfg.SSHClient = &runtimehelper.SSHClientBootstrap{
			Port:           pol.SSHPort,
			PrivateKeyPath: inject.RuntimeSSHKeysDir + "/" + inject.DefaultSSHPrivateKeyFile,
			ConfigPath:     inject.RuntimeSSHConfigPath,
			HostKeyPath:    inject.RuntimeSSHKeysDir + "/" + inject.DefaultSSHHostKeyFile,
			KnownHostsPath: inject.RuntimeSSHKnownHostsPath,
		}
	}
	if isSSHServer {
		cfg.SSHServer = &runtimehelper.SSHServerBootstrap{
			Port:               pol.SSHPort,
			AuthorizedKeysPath: inject.RuntimeSSHKeysDir + "/" + inject.DefaultSSHAuthorizedKeysFile,
			HostKeyPath:        inject.RuntimeSSHKeysDir + "/" + inject.DefaultSSHHostKeyFile,
			ConfigPath:         inject.RuntimeSSHDConfigPath,
		}
	}
	return cfg
}

func recordJobSetMutationMetrics(used roleMutationFlags) {
	if used.preflight {
		metrics.RecordEnhancerMutation("JobSet", "preflight")
	}
	if used.ssh {
		metrics.RecordEnhancerMutation("JobSet", "ssh")
	}
	if used.hostfile {
		metrics.RecordEnhancerMutation("JobSet", "hostfile")
	}
	if used.debug {
		metrics.RecordEnhancerMutation("JobSet", "debug_hold")
	}
}

func (m *JobSetMutator) resolveRolePreflight(
	rj *jobsetv1alpha2.ReplicatedJob,
	c *corev1.Container,
	pol ResolvedPolicy,
	runtimeImg string,
) (*runtimehelper.PreflightBootstrap, string) {
	if pol.PreflightMode == PreflightModeDisabled || runtimeImg == "" {
		return nil, ""
	}
	roleApplies := len(pol.PreflightRoles) == 0 || slices.Contains(pol.PreflightRoles, rj.Name)
	cmdApplies := pol.PreflightScript != "" &&
		((len(pol.PreflightCommandRoles) > 0 && slices.Contains(pol.PreflightCommandRoles, rj.Name)) ||
			(len(pol.PreflightCommandRoles) == 0 && roleApplies))

	gpus := ExtractContainerGPUs(c, m.Options.GPUResourceNames)
	rdma := ContainerUsesRDMA(c, m.Options.RDMAResourceName)
	active := roleApplies || cmdApplies
	if pol.PreflightMode == PreflightModeOff {
		active = roleApplies &&
			m.Options.DefaultPreflightMinReplicas > 0 &&
			replicatedJobTotalPods(rj) >= m.Options.DefaultPreflightMinReplicas &&
			(gpus > 0 || rdma)
	}
	if !active {
		return nil, ""
	}
	if len(c.Command) == 0 {
		return nil, fmt.Sprintf(
			"replicatedJob %q uses implicit image ENTRYPOINT (args-only); in-place preflight skipped", rj.Name)
	}

	boot := &runtimehelper.PreflightBootstrap{
		RoleName:       rj.Name,
		TimeoutSeconds: pol.PreflightTimeoutSeconds,
		ResultFilePath: runtimehelper.PreflightResultPath,
		PassedFilePath: runtimehelper.PreflightPassedPath,
	}
	if roleApplies {
		storageTargets := inject.CollectPVCStorageTargets(&rj.Template.Spec.Template.Spec, c)
		populatePreflightChecks(boot, pol, gpus, rdma, storageTargets, hasShmMount(&rj.Template.Spec.Template.Spec, c))
	}
	if cmdApplies {
		boot.CustomScript = pol.PreflightScript
	}
	if !boot.CheckGPU && !boot.CheckRDMA && !boot.CheckStorage && !boot.CheckShm && boot.CustomScript == "" {
		return nil, ""
	}
	return boot, ""
}

func populatePreflightChecks(
	boot *runtimehelper.PreflightBootstrap,
	pol ResolvedPolicy,
	gpus int32,
	rdma bool,
	storageTargets []runtimehelper.PreflightStorageTarget,
	hasShm bool,
) {
	boot.MinRDMAPorts = pol.PreflightMinRDMAPorts
	boot.MinRDMARateGbps = pol.PreflightMinRDMARateGbps
	if pol.PreflightMode == PreflightModeCustom {
		boot.CheckGPU = pol.PreflightGPU
		if boot.CheckGPU {
			boot.ExpectedGPUs = gpus
		}
		boot.CheckRDMA = pol.PreflightRDMA || pol.PreflightMinRDMAPorts > 0 || pol.PreflightMinRDMARateGbps > 0
		boot.CheckStorage = pol.PreflightStorage
		if boot.CheckStorage {
			boot.StorageTargets = storageTargets
			boot.CheckShm = true
		}
		return
	}
	boot.CheckGPU = gpus > 0
	if boot.CheckGPU {
		boot.ExpectedGPUs = gpus
	}
	boot.CheckRDMA = rdma || pol.PreflightMinRDMAPorts > 0 || pol.PreflightMinRDMARateGbps > 0
	boot.CheckStorage = len(storageTargets) > 0
	boot.StorageTargets = storageTargets
	boot.CheckShm = hasShm
}

// restoreJobSetEnhancements repairs immutable enhancer-injected fields stripped by an upstream
// Server-Side Apply controller (e.g. Kubeflow Trainer v2) while keeping legitimate mutable updates
// such as spec.suspend, metadata.finalizers, or non-enhancer annotations intact.
func restoreJobSetEnhancements(oldJS, newJS *jobsetv1alpha2.JobSet) bool {
	changed := false
	if newJS.Labels == nil {
		newJS.Labels = make(map[string]string, 1)
	}
	// Only restore internal markers when omitted (upstream SSA drift). Explicit non-empty
	// modifications are left untouched so JobSetValidator.handleUpdate denies active tampering.
	if newJS.Labels[render.ManagedByLabel] == "" {
		newJS.Labels[render.ManagedByLabel] = ManagedByValue
		changed = true
	}
	if newJS.Annotations == nil {
		newJS.Annotations = make(map[string]string, 2)
	}
	if newJS.Annotations[EnhancerAppliedAnnotation] == "" {
		newJS.Annotations[EnhancerAppliedAnnotation] = valTrue
		changed = true
	}
	if v := oldJS.Annotations[AutoSSHSecretAnnotation]; v != "" {
		if newJS.Annotations[AutoSSHSecretAnnotation] == "" {
			newJS.Annotations[AutoSSHSecretAnnotation] = v
			changed = true
		}
	}

	// Restore immutable ReplicatedJobs spec from oldJS when an upstream SSA update dropped
	// enhancer-injected containers, volumes, probes, or PodTemplate labels/annotations,
	// while preserving legitimate mutable JobSet/Kueue fields.
	if len(oldJS.Spec.ReplicatedJobs) == len(newJS.Spec.ReplicatedJobs) {
		for i := range oldJS.Spec.ReplicatedJobs {
			oldRJ := &oldJS.Spec.ReplicatedJobs[i]
			newRJ := &newJS.Spec.ReplicatedJobs[i]
			if oldRJ.Name != newRJ.Name {
				continue
			}
			if !replicatedJobPreservesEnhancements(oldRJ, newRJ) {
				restoreReplicatedJobTemplate(oldRJ, newRJ)
				changed = true
			}
		}
	}

	// Preserve enhancer-injected immutable JobSet FailurePolicy in exact original order if dropped by SSA.
	if oldJS.Spec.FailurePolicy != nil && hasEnhancerFailurePolicyRules(oldJS.Spec.FailurePolicy.Rules) {
		if !apiequality.Semantic.DeepEqual(oldJS.Spec.FailurePolicy, newJS.Spec.FailurePolicy) {
			newJS.Spec.FailurePolicy = oldJS.Spec.FailurePolicy.DeepCopy()
			changed = true
		}
	}
	return changed
}

func restoreReplicatedJobTemplate(oldRJ, newRJ *jobsetv1alpha2.ReplicatedJob) {
	// Capture legitimate mutable JobSet / Kueue / ElasticJobSet fields from newRJ before restoring.
	newParallelism := newRJ.Template.Spec.Parallelism
	newCompletions := newRJ.Template.Spec.Completions
	newSuspend := newRJ.Template.Spec.Suspend
	newActiveDeadline := newRJ.Template.Spec.ActiveDeadlineSeconds
	newBackoffLimit := newRJ.Template.Spec.BackoffLimit
	newTTL := newRJ.Template.Spec.TTLSecondsAfterFinished
	newNodeSelector := newRJ.Template.Spec.Template.Spec.NodeSelector
	newTolerations := newRJ.Template.Spec.Template.Spec.Tolerations
	newSchedulingGates := newRJ.Template.Spec.Template.Spec.SchedulingGates
	newLabels := newRJ.Template.Spec.Template.Labels
	newAnns := newRJ.Template.Spec.Template.Annotations

	restored := oldRJ.Template.DeepCopy()
	restored.Spec.Parallelism = newParallelism
	restored.Spec.Completions = newCompletions
	restored.Spec.Suspend = newSuspend
	restored.Spec.ActiveDeadlineSeconds = newActiveDeadline
	restored.Spec.BackoffLimit = newBackoffLimit
	restored.Spec.TTLSecondsAfterFinished = newTTL
	// Always honor mutable scheduling fields from newRJ (including nil clears on Kueue eviction).
	restored.Spec.Template.Spec.NodeSelector = newNodeSelector
	restored.Spec.Template.Spec.Tolerations = newTolerations
	restored.Spec.Template.Spec.SchedulingGates = newSchedulingGates

	// Rebuild PodTemplate labels/annotations from newRJ while preserving internal enhancer markers
	// so keys removed by Kueue or upstream controllers are never resurrected from oldRJ.
	mergedLabels := make(map[string]string, len(newLabels)+1)
	maps.Copy(mergedLabels, newLabels)
	mergedLabels[render.ManagedByLabel] = ManagedByValue
	restored.Spec.Template.Labels = mergedLabels

	oldAnns := oldRJ.Template.Spec.Template.Annotations
	mergedAnns := make(map[string]string, len(newAnns)+3)
	maps.Copy(mergedAnns, newAnns)
	for _, k := range []string{TargetContainerAnnotation, PreflightEnabledAnnotation, inject.DebugHoldAnnotation} {
		if v := oldAnns[k]; v != "" {
			mergedAnns[k] = v
		}
	}
	if len(mergedAnns) > 0 {
		restored.Spec.Template.Annotations = mergedAnns
	} else {
		restored.Spec.Template.Annotations = nil
	}
	newRJ.Template = *restored
}

func hasEnhancerFailurePolicyRules(rules []jobsetv1alpha2.FailurePolicyRule) bool {
	return findFailurePolicyRule(rules, inject.FailurePolicyRuleFastFail) != nil ||
		findFailurePolicyRule(rules, inject.FailurePolicyRuleIgnorePreemption) != nil
}

func replicatedJobPreservesEnhancements(oldRJ, newRJ *jobsetv1alpha2.ReplicatedJob) bool {
	oldTpl := &oldRJ.Template.Spec.Template
	newTpl := &newRJ.Template.Spec.Template
	if newTpl.Labels[render.ManagedByLabel] != ManagedByValue {
		return false
	}
	for _, annKey := range []string{TargetContainerAnnotation, PreflightEnabledAnnotation, inject.DebugHoldAnnotation} {
		if v := oldTpl.Annotations[annKey]; v != "" && newTpl.Annotations[annKey] != v {
			return false
		}
	}
	for _, initName := range []string{naming.ReservedContainerBootstrap, naming.ReservedContainerSSHD} {
		oldInit := findContainer(oldTpl.Spec.InitContainers, initName)
		newInit := findContainer(newTpl.Spec.InitContainers, initName)
		if oldInit != nil && (newInit == nil || !apiequality.Semantic.DeepEqual(oldInit, newInit)) {
			return false
		}
	}
	for _, volName := range []string{naming.RuntimeVolumeName, naming.SSHKeyVolumeName} {
		oldVol := findVolume(oldTpl.Spec.Volumes, volName)
		newVol := findVolume(newTpl.Spec.Volumes, volName)
		if oldVol != nil && (newVol == nil || !apiequality.Semantic.DeepEqual(oldVol, newVol)) {
			return false
		}
	}
	if oldRJ.Template.Spec.PodFailurePolicy != nil &&
		!apiequality.Semantic.DeepEqual(oldRJ.Template.Spec.PodFailurePolicy, newRJ.Template.Spec.PodFailurePolicy) {
		return false
	}
	if oldTarget := oldTpl.Annotations[TargetContainerAnnotation]; oldTarget != "" {
		oldC := findContainer(oldTpl.Spec.Containers, oldTarget)
		newC := findContainer(newTpl.Spec.Containers, oldTarget)
		if oldC != nil {
			if newC == nil ||
				!slices.Equal(oldC.Command, newC.Command) ||
				!slices.Equal(oldC.Args, newC.Args) ||
				oldC.TerminationMessagePolicy != newC.TerminationMessagePolicy ||
				!apiequality.Semantic.DeepEqual(oldC.StartupProbe, newC.StartupProbe) ||
				!apiequality.Semantic.DeepEqual(oldC.ReadinessProbe, newC.ReadinessProbe) ||
				!apiequality.Semantic.DeepEqual(oldC.Ports, newC.Ports) ||
				!apiequality.Semantic.DeepEqual(oldC.Env, newC.Env) ||
				!apiequality.Semantic.DeepEqual(oldC.VolumeMounts, newC.VolumeMounts) {
				return false
			}
		}
	}
	return true
}

func findFailurePolicyRule(rules []jobsetv1alpha2.FailurePolicyRule, name string) *jobsetv1alpha2.FailurePolicyRule {
	for i := range rules {
		if rules[i].Name == name {
			return &rules[i]
		}
	}
	return nil
}

func findContainer(containers []corev1.Container, name string) *corev1.Container {
	for i := range containers {
		if containers[i].Name == name {
			return &containers[i]
		}
	}
	return nil
}

func hasInitContainer(inits []corev1.Container, name string) bool {
	return findContainer(inits, name) != nil
}

// JobSetValidator validates enhancer annotations and enforces cluster PodSpec security guardrails
// on opted-in external JobSets.
type JobSetValidator struct {
	Client    client.Reader
	APIReader client.Reader
	Options   Options
}

var _ admission.Handler = &JobSetValidator{}

// Handle implements admission.Handler for JobSet CREATE and UPDATE validation.
func (v *JobSetValidator) Handle(ctx context.Context, req admission.Request) admission.Response {
	switch req.Operation {
	case admissionv1.Create:
		return v.handleCreate(ctx, req)
	case admissionv1.Update:
		return v.handleUpdate(ctx, req)
	default:
		return admission.Allowed("")
	}
}

func (v *JobSetValidator) handleCreate(ctx context.Context, req admission.Request) admission.Response {
	var js jobsetv1alpha2.JobSet
	if err := json.Unmarshal(req.Object.Raw, &js); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode JobSet: %w", err))
	}
	if isVerifiedTrainTaskJobSet(ctx, v.Client, v.APIReader, req.Namespace, js.ObjectMeta, v.Options) {
		return admission.Allowed("TrainTask-managed JobSet skipped")
	}
	if js.Labels[render.TaskLabel] != "" || js.Labels[render.ManagedByLabel] == render.ManagedByValue {
		return admission.Denied("reserved TrainTask ownership labels cannot be set on non-TrainTask JobSets")
	}
	for i := range js.Spec.ReplicatedJobs {
		podLabels := js.Spec.ReplicatedJobs[i].Template.Spec.Template.Labels
		if podLabels[render.TaskLabel] != "" || podLabels[render.ManagedByLabel] == render.ManagedByValue {
			return admission.Denied("reserved TrainTask ownership labels cannot be set on non-TrainTask JobSet PodTemplates")
		}
	}

	nsLabels, err := loadNamespaceLabels(ctx, v.Client, v.APIReader, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("lookup namespace %q: %w", req.Namespace, err))
	}
	pol, err := ResolvePolicyFor(js.ObjectMeta, nsLabels, v.Options, false, v.Options.DisableTrainTaskOwnership && isTrainTaskOwnedInPureMode(js.ObjectMeta))
	if err != nil {
		return admission.Denied(fmt.Sprintf("invalid training enhancer configuration: %v", err))
	}
	if !pol.EnforceGuardrails {
		return admission.Allowed("")
	}

	var errs field.ErrorList
	for i := range js.Spec.ReplicatedJobs {
		rj := &js.Spec.ReplicatedJobs[i]
		p := field.NewPath("spec", "replicatedJobs").Index(i).Child("template", "spec", "template", "spec")
		errs = append(errs, policy.ValidatePodSpec(&rj.Template.Spec.Template.Spec, p, v.Options.Guardrails)...)
	}
	if len(errs) > 0 {
		metrics.RecordEnhancerMutation("JobSet", "guardrails_denied")
		return admission.Denied(errs.ToAggregate().Error())
	}
	return admission.Allowed("")
}

func (v *JobSetValidator) handleUpdate(ctx context.Context, req admission.Request) admission.Response {
	if len(req.OldObject.Raw) == 0 {
		return admission.Allowed("")
	}
	var oldJS, newJS jobsetv1alpha2.JobSet
	if err := json.Unmarshal(req.OldObject.Raw, &oldJS); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode old JobSet: %w", err))
	}
	if isVerifiedTrainTaskJobSet(ctx, v.Client, v.APIReader, req.Namespace, oldJS.ObjectMeta, v.Options) {
		return admission.Allowed("TrainTask-managed JobSet skipped")
	}
	if err := json.Unmarshal(req.Object.Raw, &newJS); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode new JobSet: %w", err))
	}
	if !newJS.DeletionTimestamp.IsZero() {
		return admission.Allowed("deleting JobSet allowed")
	}
	if IsTrainTaskJobSet(newJS.ObjectMeta) && !IsTrainTaskJobSet(oldJS.ObjectMeta) {
		return admission.Denied("TrainTask OwnerReference cannot be added on JobSet UPDATE")
	}
	if newJS.Labels[render.TaskLabel] != oldJS.Labels[render.TaskLabel] ||
		newJS.Labels[render.ManagedByLabel] != oldJS.Labels[render.ManagedByLabel] {
		return admission.Denied("training.scclabs.dev ownership labels cannot be modified on JobSet UPDATE")
	}
	for i := range newJS.Spec.ReplicatedJobs {
		podLabels := newJS.Spec.ReplicatedJobs[i].Template.Spec.Template.Labels
		if podLabels[render.TaskLabel] != "" || podLabels[render.ManagedByLabel] == render.ManagedByValue {
			return admission.Denied("reserved TrainTask ownership labels cannot be set on non-TrainTask JobSet PodTemplates")
		}
	}
	if newJS.Annotations[AutoSSHSecretAnnotation] != oldJS.Annotations[AutoSSHSecretAnnotation] ||
		newJS.Annotations[EnhancerAppliedAnnotation] != oldJS.Annotations[EnhancerAppliedAnnotation] {
		return admission.Denied("training.scclabs.dev internal enhancer annotations cannot be modified on JobSet UPDATE")
	}
	if raw := newJS.Annotations[AnnExposePorts]; raw != "" && raw != oldJS.Annotations[AnnExposePorts] {
		if _, err := ParseExposePorts(raw); err != nil {
			return admission.Denied(fmt.Sprintf("invalid %s: %v", AnnExposePorts, err))
		}
	}

	nsLabels, err := loadNamespaceLabels(ctx, v.Client, v.APIReader, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("lookup namespace %q: %w", req.Namespace, err))
	}
	pol, err := ResolvePolicyFor(newJS.ObjectMeta, nsLabels, v.Options, false, v.Options.DisableTrainTaskOwnership && isTrainTaskOwnedInPureMode(newJS.ObjectMeta))
	if err != nil {
		return admission.Denied(fmt.Sprintf("invalid training enhancer configuration: %v", err))
	}
	if !pol.EnforceGuardrails {
		return admission.Allowed("")
	}
	var errs field.ErrorList
	for i := range newJS.Spec.ReplicatedJobs {
		rj := &newJS.Spec.ReplicatedJobs[i]
		p := field.NewPath("spec", "replicatedJobs").Index(i).Child("template", "spec", "template", "spec")
		errs = append(errs, policy.ValidatePodSpec(&rj.Template.Spec.Template.Spec, p, v.Options.Guardrails)...)
	}
	if len(errs) > 0 {
		metrics.RecordEnhancerMutation("JobSet", "guardrails_denied")
		return admission.Denied(errs.ToAggregate().Error())
	}
	return admission.Allowed("")
}

func loadNamespaceLabels(ctx context.Context, r, apiReader client.Reader, namespace string) (map[string]string, error) {
	if (r == nil && apiReader == nil) || namespace == "" {
		return nil, nil
	}
	var ns corev1.Namespace
	if err := getWithDirectFallback(ctx, r, apiReader, types.NamespacedName{Name: namespace}, &ns); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return ns.Labels, nil
}

func replicatedJobCompletions(rj *jobsetv1alpha2.ReplicatedJob) int32 {
	if rj.Template.Spec.Completions != nil && *rj.Template.Spec.Completions > 0 {
		return *rj.Template.Spec.Completions
	}
	if rj.Template.Spec.Parallelism != nil && *rj.Template.Spec.Parallelism > 0 {
		return *rj.Template.Spec.Parallelism
	}
	return 1
}

func replicatedJobTotalPods(rj *jobsetv1alpha2.ReplicatedJob) int32 {
	return max(rj.Replicas, 1) * replicatedJobCompletions(rj)
}

func replicatedJobSlots(rj *jobsetv1alpha2.ReplicatedJob, explicitContainer string, gpuNames []string) int32 {
	cIdx := TargetContainerIndex(rj.Template.Spec.Template.Spec.Containers, explicitContainer)
	if cIdx < 0 {
		return 1
	}
	c := &rj.Template.Spec.Template.Spec.Containers[cIdx]
	if g := ExtractContainerGPUs(c, gpuNames); g > 0 {
		return g
	}
	if cpu, ok := ContainerResources(c)[corev1.ResourceCPU]; ok && cpu.Value() > 0 {
		return int32(cpu.Value())
	}
	return 1
}

func roleMatchesSSHServer(configured []string, roleName string, all []jobsetv1alpha2.ReplicatedJob) bool {
	if len(configured) > 0 {
		return slices.Contains(configured, roleName)
	}
	// Default: all roles except a dedicated "launcher" role when sibling worker roles exist.
	if roleName == "launcher" && len(all) > 1 {
		return false
	}
	return true
}

func ensureRuntimeMounts(
	podSpec *corev1.PodSpec,
	c *corev1.Container,
	withSSH bool,
	sshSecretName string,
) ([]corev1.VolumeMount, error) {
	if existing := findVolume(podSpec.Volumes, naming.RuntimeVolumeName); existing != nil {
		if existing.EmptyDir == nil {
			return nil, fmt.Errorf("volume %q already exists and is not an EmptyDir", naming.RuntimeVolumeName)
		}
	} else {
		podSpec.Volumes = append(podSpec.Volumes, inject.RuntimeEmptyDirVolume())
	}
	for _, vm := range c.VolumeMounts {
		if vm.MountPath == "" {
			continue
		}
		clean := path.Clean(vm.MountPath)
		if naming.PathOverlaps(clean, naming.PlatformRuntimePath) {
			if vm.Name == naming.RuntimeVolumeName && clean == naming.PlatformRuntimePath {
				continue
			}
			if withSSH && vm.Name == naming.SSHKeyVolumeName && clean == inject.RuntimeSSHKeysDir && vm.ReadOnly {
				continue
			}
			return nil, fmt.Errorf("volumeMount %q at %q conflicts with reserved %s",
				vm.Name, vm.MountPath, naming.PlatformRuntimePath)
		}
	}
	rtMount := inject.RuntimeVolumeMount()
	if !hasVolumeMount(c.VolumeMounts, naming.RuntimeVolumeName) {
		c.VolumeMounts = append(c.VolumeMounts, rtMount)
	}
	bootMounts := []corev1.VolumeMount{rtMount}

	if withSSH && sshSecretName != "" {
		if existing := findVolume(podSpec.Volumes, naming.SSHKeyVolumeName); existing != nil {
			if existing.Secret == nil || existing.Secret.SecretName != sshSecretName {
				return nil, fmt.Errorf("volume %q already exists with incompatible source", naming.SSHKeyVolumeName)
			}
		} else {
			podSpec.Volumes = append(podSpec.Volumes, inject.SSHSecretVolume(sshSecretName, 0o444))
		}
		sshMount := inject.SSHKeyVolumeMount()
		if !hasVolumeMount(c.VolumeMounts, naming.SSHKeyVolumeName) {
			c.VolumeMounts = append(c.VolumeMounts, sshMount)
		}
		bootMounts = append(bootMounts, sshMount)
	}
	return bootMounts, nil
}

func findVolume(vols []corev1.Volume, name string) *corev1.Volume {
	for i := range vols {
		if vols[i].Name == name {
			return &vols[i]
		}
	}
	return nil
}

func hasVolumeMount(mounts []corev1.VolumeMount, name string) bool {
	for i := range mounts {
		if mounts[i].Name == name {
			return true
		}
	}
	return false
}

func hasShmMount(podSpec *corev1.PodSpec, c *corev1.Container) bool {
	for _, vm := range c.VolumeMounts {
		if vm.MountPath == naming.PlatformShmPath {
			return true
		}
	}
	for i := range podSpec.Volumes {
		if podSpec.Volumes[i].EmptyDir != nil && podSpec.Volumes[i].EmptyDir.Medium == corev1.StorageMediumMemory {
			return true
		}
	}
	return false
}

func prependInitContainer(podSpec *corev1.PodSpec, initC corev1.Container) error {
	if hasInitContainer(podSpec.InitContainers, initC.Name) {
		return fmt.Errorf("reserved initContainer %q already exists", initC.Name)
	}
	podSpec.InitContainers = append([]corev1.Container{initC}, podSpec.InitContainers...)
	return nil
}

func appendInitContainerIfMissing(podSpec *corev1.PodSpec, initC corev1.Container) error {
	if hasInitContainer(podSpec.InitContainers, initC.Name) {
		return fmt.Errorf("reserved initContainer %q already exists", initC.Name)
	}
	podSpec.InitContainers = append(podSpec.InitContainers, initC)
	return nil
}

func randomHex8() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "00000000"
	}
	return hex.EncodeToString(b[:])
}
