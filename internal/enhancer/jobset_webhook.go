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
	"fmt"
	"net/http"
	"slices"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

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
	Client  client.Reader
	Options Options
}

var _ admission.Handler = &JobSetMutator{}

// Handle implements admission.Handler for JobSet CREATE and UPDATE.
func (m *JobSetMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	if req.Operation == admissionv1.Update {
		return m.handleUpdate(req)
	}
	if req.Operation != admissionv1.Create {
		return admission.Allowed("")
	}

	var js jobsetv1alpha2.JobSet
	if err := json.Unmarshal(req.Object.Raw, &js); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode JobSet: %w", err))
	}
	if IsTrainTaskOwned(js.ObjectMeta) {
		return admission.Allowed("TrainTask-managed JobSet skipped")
	}

	nsLabels := loadNamespaceLabels(ctx, m.Client, req.Namespace)
	pol, err := ResolvePolicy(js.ObjectMeta, nsLabels, m.Options, false)
	if err != nil {
		return admission.Denied(fmt.Sprintf("invalid training enhancer configuration: %v", err))
	}
	if !pol.Enabled {
		return admission.Allowed("not opted in")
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

// handleUpdate preserves enhancer-injected immutable fields when an upstream controller
// (such as Kubeflow Trainer v2) re-applies the unmutated JobSet template via Server-Side Apply,
// while letting legitimate mutable changes (such as Kueue toggling spec.suspend) pass through.
func (m *JobSetMutator) handleUpdate(req admission.Request) admission.Response {
	if len(req.OldObject.Raw) == 0 {
		return admission.Allowed("")
	}
	var oldJS, newJS jobsetv1alpha2.JobSet
	if err := json.Unmarshal(req.OldObject.Raw, &oldJS); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode old JobSet: %w", err))
	}
	if oldJS.Annotations[EnhancerAppliedAnnotation] != valTrue || IsTrainTaskOwned(oldJS.ObjectMeta) {
		return admission.Allowed("")
	}
	if err := json.Unmarshal(req.Object.Raw, &newJS); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode new JobSet: %w", err))
	}
	if IsTrainTaskOwned(newJS.ObjectMeta) {
		return admission.Allowed("")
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
		roleWarns := m.mutateReplicatedJob(
			&js.Spec.ReplicatedJobs[i], js.Spec.ReplicatedJobs, pol, runtimeImg, sshSecretName, hostfileBoot, &used,
		)
		warnings = append(warnings, roleWarns...)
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
		return ""
	}
	if pol.SSHSecret != "" {
		return pol.SSHSecret
	}
	seed := fmt.Sprintf("%s/%s/%s", namespace, js.Name, randomHex8())
	secretName := naming.AutoSSHSecretName(js.Name, seed)
	js.Annotations[AutoSSHSecretAnnotation] = secretName
	return secretName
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
			Name:     rj.Name,
			Replicas: replicatedJobCompletions(rj),
			Slots:    replicatedJobSlots(rj, pol.ContainerName, m.Options.GPUResourceNames),
		})
	}
	return &runtimehelper.HostfileBootstrap{
		JobSet: js.Name,
		Format: pol.HostfileFormat,
		Roles:  roles,
	}, nil
}

func (m *JobSetMutator) mutateReplicatedJob(
	rj *jobsetv1alpha2.ReplicatedJob,
	allRoles []jobsetv1alpha2.ReplicatedJob,
	pol ResolvedPolicy,
	runtimeImg, sshSecretName string,
	hostfileBoot *runtimehelper.HostfileBootstrap,
	used *roleMutationFlags,
) []string {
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
		return nil
	}
	c := &podTpl.Spec.Containers[cIdx]
	podTpl.Annotations[TargetContainerAnnotation] = c.Name

	var warnings []string
	pfBoot, pfWarn := m.resolveRolePreflight(rj, c, pol, runtimeImg)
	if pfWarn != "" {
		warnings = append(warnings, pfWarn)
	}

	if pol.DebugHoldSeconds > 0 {
		if inject.WrapContainerWithDebugHold(c, pol.DebugHoldSeconds) {
			podTpl.Annotations[inject.DebugHoldAnnotation] = valTrue
			used.debug = true
		} else {
			warnings = append(warnings, fmt.Sprintf(
				"replicatedJob %q uses implicit image ENTRYPOINT (args-only); debug hold-on-failure skipped", rj.Name))
		}
	}

	isSSHServer := pol.SSHBuiltin && roleMatchesSSHServer(pol.SSHServerRoles, rj.Name, allRoles)
	isSSHClient := pol.SSHBuiltin && (len(pol.SSHClientRoles) == 0 || slices.Contains(pol.SSHClientRoles, rj.Name))
	if pfBoot == nil && hostfileBoot == nil && !isSSHServer && !isSSHClient {
		return warnings
	}

	m.injectRoleRuntime(podTpl, c, pol, runtimeImg, sshSecretName, hostfileBoot, pfBoot, isSSHServer, isSSHClient)
	if pfBoot != nil {
		used.preflight = true
	}
	if isSSHServer || isSSHClient {
		used.ssh = true
	}
	if hostfileBoot != nil {
		used.hostfile = true
	}
	return warnings
}

func (m *JobSetMutator) injectRoleRuntime(
	podTpl *corev1.PodTemplateSpec,
	c *corev1.Container,
	pol ResolvedPolicy,
	runtimeImg, sshSecretName string,
	hostfileBoot *runtimehelper.HostfileBootstrap,
	pfBoot *runtimehelper.PreflightBootstrap,
	isSSHServer, isSSHClient bool,
) {
	bootstrapMounts := ensureRuntimeMounts(&podTpl.Spec, c, isSSHServer || isSSHClient, sshSecretName)
	inContainerSSHD := isSSHServer && len(c.Command) > 0
	var sshdArgs *inject.BuiltinSSHDArgs
	if isSSHServer {
		a := inject.DefaultBuiltinSSHDArgs(pol.SSHPort)
		sshdArgs = &a
	}

	if pfBoot != nil {
		var wrapSSH *inject.BuiltinSSHDArgs
		var probeSSHPort int32
		if inContainerSSHD {
			wrapSSH = sshdArgs
			probeSSHPort = pol.SSHPort
		}
		c.Command, c.Args = inject.WrapCommandWithPreflight(c.Command, c.Args, wrapSSH)
		c.StartupProbe = inject.BuildPreflightStartupProbeFromExisting(pfBoot, c.StartupProbe, probeSSHPort)
		podTpl.Annotations[PreflightEnabledAnnotation] = valTrue
	} else if inContainerSSHD {
		c.Command, c.Args = inject.WrapCommandWithBuiltinSSHD(c.Command, c.Args, *sshdArgs)
		if c.StartupProbe == nil {
			c.StartupProbe = inject.SSHDStartupProbe(pol.SSHPort)
		}
	}

	if inContainerSSHD {
		c.Ports = inject.AppendSSHDPort(c.Ports, pol.SSHPort)
	}
	c.Env = inject.MergeMissingEnv(c.Env, inject.DiscoveryEnvVars(
		pfBoot != nil, hostfileBoot != nil, pol.HostfileFormat, isSSHClient, pol.SSHBuiltin, m.Options.RelaxedWorkerSecurity,
	))
	if c.TerminationMessagePolicy == "" {
		c.TerminationMessagePolicy = corev1.TerminationMessageFallbackToLogsOnError
	}

	bootCfg := buildBootstrapConfig(pol, hostfileBoot, pfBoot, isSSHServer, isSSHClient)
	sysSecCtx := inject.HardenedSystemSecurityContext(m.Options.RelaxedWorkerSecurity)
	prependInitContainer(&podTpl.Spec, inject.BuiltinBootstrapInitContainer(
		runtimeImg, c.ImagePullPolicy, bootCfg, bootstrapMounts, sysSecCtx,
	))
	if isSSHServer && !inContainerSSHD {
		appendInitContainerIfMissing(&podTpl.Spec, inject.BuiltinSSHDSidecar(
			runtimeImg, c.ImagePullPolicy, c.WorkingDir, *sshdArgs, c.VolumeMounts, c.Env, c.EnvFrom, sysSecCtx,
		))
	}
}

func buildBootstrapConfig(
	pol ResolvedPolicy,
	hostfileBoot *runtimehelper.HostfileBootstrap,
	pfBoot *runtimehelper.PreflightBootstrap,
	isSSHServer, isSSHClient bool,
) runtimehelper.BootstrapConfig {
	cfg := runtimehelper.BootstrapConfig{
		RuntimeDir:    naming.PlatformRuntimePath,
		BinDir:        runtimehelper.RuntimeBinDir,
		InstallBinary: pfBoot != nil || pol.SSHBuiltin,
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
		active = m.Options.DefaultPreflightMinReplicas > 0 &&
			replicatedJobCompletions(rj) >= m.Options.DefaultPreflightMinReplicas &&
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
	if newJS.Labels[render.ManagedByLabel] != ManagedByValue {
		newJS.Labels[render.ManagedByLabel] = ManagedByValue
		changed = true
	}
	if newJS.Annotations == nil {
		newJS.Annotations = make(map[string]string, 2)
	}
	if newJS.Annotations[EnhancerAppliedAnnotation] != valTrue {
		newJS.Annotations[EnhancerAppliedAnnotation] = valTrue
		changed = true
	}
	if v := oldJS.Annotations[AutoSSHSecretAnnotation]; v != "" && newJS.Annotations[AutoSSHSecretAnnotation] != v {
		newJS.Annotations[AutoSSHSecretAnnotation] = v
		changed = true
	}

	// Restore immutable ReplicatedJobs spec from oldJS when an upstream SSA update dropped
	// enhancer-injected containers, volumes, or PodTemplate labels/annotations.
	if len(oldJS.Spec.ReplicatedJobs) == len(newJS.Spec.ReplicatedJobs) {
		for i := range oldJS.Spec.ReplicatedJobs {
			oldRJ := &oldJS.Spec.ReplicatedJobs[i]
			newRJ := &newJS.Spec.ReplicatedJobs[i]
			if oldRJ.Name != newRJ.Name {
				continue
			}
			if !replicatedJobPreservesEnhancements(oldRJ, newRJ) {
				newRJ.Template = *oldRJ.Template.DeepCopy()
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

func hasEnhancerFailurePolicyRules(rules []jobsetv1alpha2.FailurePolicyRule) bool {
	return findFailurePolicyRule(rules, inject.FailurePolicyRuleFastFail) != nil ||
		findFailurePolicyRule(rules, inject.FailurePolicyRuleIgnorePreemption) != nil
}

func replicatedJobPreservesEnhancements(oldRJ, newRJ *jobsetv1alpha2.ReplicatedJob) bool {
	if newRJ.Template.Spec.Template.Labels[render.ManagedByLabel] != ManagedByValue {
		return false
	}
	oldTarget := oldRJ.Template.Spec.Template.Annotations[TargetContainerAnnotation]
	if oldTarget != "" && newRJ.Template.Spec.Template.Annotations[TargetContainerAnnotation] != oldTarget {
		return false
	}
	if hasInitContainer(oldRJ.Template.Spec.Template.Spec.InitContainers, naming.ReservedContainerBootstrap) &&
		!hasInitContainer(newRJ.Template.Spec.Template.Spec.InitContainers, naming.ReservedContainerBootstrap) {
		return false
	}
	if hasInitContainer(oldRJ.Template.Spec.Template.Spec.InitContainers, naming.ReservedContainerSSHD) &&
		!hasInitContainer(newRJ.Template.Spec.Template.Spec.InitContainers, naming.ReservedContainerSSHD) {
		return false
	}
	if oldRJ.Template.Spec.PodFailurePolicy != nil && newRJ.Template.Spec.PodFailurePolicy == nil {
		return false
	}
	if oldTarget != "" {
		oldC := findContainer(oldRJ.Template.Spec.Template.Spec.Containers, oldTarget)
		newC := findContainer(newRJ.Template.Spec.Template.Spec.Containers, oldTarget)
		if oldC != nil && newC != nil && !slices.Equal(oldC.Command, newC.Command) {
			return false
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
	Client  client.Reader
	Options Options
}

var _ admission.Handler = &JobSetValidator{}

// Handle implements admission.Handler for JobSet CREATE validation.
func (v *JobSetValidator) Handle(ctx context.Context, req admission.Request) admission.Response {
	if req.Operation != admissionv1.Create {
		return admission.Allowed("")
	}
	var js jobsetv1alpha2.JobSet
	if err := json.Unmarshal(req.Object.Raw, &js); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode JobSet: %w", err))
	}
	if IsTrainTaskOwned(js.ObjectMeta) {
		return admission.Allowed("TrainTask-managed JobSet skipped")
	}

	nsLabels := loadNamespaceLabels(ctx, v.Client, req.Namespace)
	pol, err := ResolvePolicy(js.ObjectMeta, nsLabels, v.Options, false)
	if err != nil {
		return admission.Denied(fmt.Sprintf("invalid training enhancer configuration: %v", err))
	}
	if !pol.Enabled {
		return admission.Allowed("not opted in")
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

func loadNamespaceLabels(ctx context.Context, r client.Reader, namespace string) map[string]string {
	if r == nil || namespace == "" {
		return nil
	}
	var ns corev1.Namespace
	if err := r.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		if !apierrors.IsNotFound(err) {
			enhancerWebhookLog.V(1).Info("Namespace lookup skipped during admission",
				"namespace", namespace, "error", err.Error())
		}
		return nil
	}
	return ns.Labels
}

func replicatedJobCompletions(rj *jobsetv1alpha2.ReplicatedJob) int32 {
	if rj.Template.Spec.Completions != nil && *rj.Template.Spec.Completions > 0 {
		return *rj.Template.Spec.Completions
	}
	if rj.Template.Spec.Parallelism != nil && *rj.Template.Spec.Parallelism > 0 {
		return *rj.Template.Spec.Parallelism
	}
	return max(rj.Replicas, 1)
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
) []corev1.VolumeMount {
	if !hasVolume(podSpec.Volumes, naming.RuntimeVolumeName) {
		podSpec.Volumes = append(podSpec.Volumes, inject.RuntimeEmptyDirVolume())
	}
	rtMount := inject.RuntimeVolumeMount()
	if !hasVolumeMount(c.VolumeMounts, naming.RuntimeVolumeName) {
		c.VolumeMounts = append(c.VolumeMounts, rtMount)
	}
	bootMounts := []corev1.VolumeMount{rtMount}

	if withSSH && sshSecretName != "" {
		if !hasVolume(podSpec.Volumes, naming.SSHKeyVolumeName) {
			podSpec.Volumes = append(podSpec.Volumes, inject.SSHSecretVolume(sshSecretName, 0o444))
		}
		sshMount := inject.SSHKeyVolumeMount()
		if !hasVolumeMount(c.VolumeMounts, naming.SSHKeyVolumeName) {
			c.VolumeMounts = append(c.VolumeMounts, sshMount)
		}
		bootMounts = append(bootMounts, sshMount)
	}
	return bootMounts
}

func hasVolume(vols []corev1.Volume, name string) bool {
	for i := range vols {
		if vols[i].Name == name {
			return true
		}
	}
	return false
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

func prependInitContainer(podSpec *corev1.PodSpec, initC corev1.Container) {
	if hasInitContainer(podSpec.InitContainers, initC.Name) {
		return
	}
	podSpec.InitContainers = append([]corev1.Container{initC}, podSpec.InitContainers...)
}

func appendInitContainerIfMissing(podSpec *corev1.PodSpec, initC corev1.Container) {
	if hasInitContainer(podSpec.InitContainers, initC.Name) {
		return
	}
	podSpec.InitContainers = append(podSpec.InitContainers, initC)
}

func randomHex8() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "00000000"
	}
	return hex.EncodeToString(b[:])
}
