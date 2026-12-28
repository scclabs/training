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

// Package enhancer provides zero-CRD-coupling external enhancement webhooks and
// side-channel fault diagnosis for open-source Kubernetes training workloads
// (Kubeflow Trainer v2 / JobSet at the JobSet layer, and KubeRay / Volcano /
// PyTorchJob / MPIJob / standalone training Pods at the Pod layer).
package enhancer

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8svalidation "k8s.io/apimachinery/pkg/util/validation"

	"github.com/scclabs/training/internal/diagnosis"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
	"github.com/scclabs/training/pkg/policy"
	"github.com/scclabs/training/pkg/validation"
)

const (
	// ManagedByValue stamps enhanced external JobSets, Pods, and enhancer-owned Services
	// so Informer caches remain strictly scoped to training workloads without colliding
	// with TrainTask's training-controller managed-by value.
	ManagedByValue = "training-enhancer"

	// EnhancedJobSetLabel links enhancer-created Services and auto SSH Secrets to their owning JobSet.
	EnhancedJobSetLabel = "training.scclabs.dev/enhanced-jobset"

	// EnhancerAppliedAnnotation records that the JobSet or Pod completed initial webhook mutation.
	EnhancerAppliedAnnotation = "training.scclabs.dev/enhancer-applied"

	// AutoSSHSecretAnnotation records the auto-generated SSH Secret name to be blind-created
	// by EnhancerReconciler once the JobSet persists with an API-assigned UID.
	AutoSSHSecretAnnotation = "training.scclabs.dev/auto-ssh-secret"

	// TargetContainerAnnotation records the main container name inspected by preflight diagnosis.
	TargetContainerAnnotation = "training.scclabs.dev/enhanced-container"

	// PreflightEnabledAnnotation marks PodTemplates where in-place preflight was injected.
	PreflightEnabledAnnotation = "training.scclabs.dev/preflight-enabled"

	// Prefix is the namespace for all user/admin opt-in labels and annotations.
	Prefix = "enhance.training.scclabs.dev/"

	AnnEnabled                  = Prefix + "enabled"
	LabelPodEnabled             = Prefix + "pod-enabled"
	AnnPreflight                = Prefix + "preflight"
	AnnPreflightTimeout         = Prefix + "preflight-timeout"
	AnnPreflightMinRDMAPorts    = Prefix + "preflight-min-rdma-ports"
	AnnPreflightMinRDMARateGbps = Prefix + "preflight-min-rdma-rate-gbps"
	AnnPreflightRoles           = Prefix + "preflight-roles"
	AnnPreflightScript          = Prefix + "preflight-script"
	AnnPreflightCommandRoles    = Prefix + "preflight-command-roles"
	AnnHostfile                 = Prefix + "hostfile"
	AnnHostfileRoles            = Prefix + "hostfile-roles"
	AnnSSH                      = Prefix + "ssh"
	AnnSSHSecret                = Prefix + "ssh-secret"
	AnnSSHPort                  = Prefix + "ssh-port"
	AnnSSHServerRoles           = Prefix + "ssh-server-roles"
	AnnSSHClientRoles           = Prefix + "ssh-client-roles"
	AnnDebugHoldSeconds         = Prefix + "debug-hold-seconds"
	AnnFastFailExitCodes        = Prefix + "fast-fail-exit-codes"
	AnnIgnorePreemptionRestarts = Prefix + "ignore-preemption-restarts"
	AnnExposePorts              = Prefix + "expose-ports"
	AnnContainer                = Prefix + "container"
	AnnGuardrails               = Prefix + "guardrails"
	AnnWorkloadGroup            = Prefix + "workload-group"

	// Webhook paths served on the shared controller-runtime webhook server.
	PathMutateJobSet   = "/mutate-enhancer-training-scclabs-dev-jobset"
	PathValidateJobSet = "/validate-enhancer-training-scclabs-dev-jobset"
	PathMutatePod      = "/mutate-enhancer-training-scclabs-dev-pod"
	PathValidatePod    = "/validate-enhancer-training-scclabs-dev-pod"
)

// Options configures operator-wide defaults for external workload enhancement.
type Options struct {
	RuntimeImage                   string
	AutoSSHSecret                  bool
	DisableTrainTaskOwnership      bool
	RelaxedWorkerSecurity          bool
	GPUResourceNames               []string
	RDMAResourceName               string
	DefaultPreflight               bool
	DefaultPreflightMinReplicas    int32
	DefaultPreflightTimeoutSeconds int32
	PreflightSettleDuration        time.Duration
	EnforceGuardrails              bool
	Guardrails                     policy.GuardrailOptions
	UnhealthyNodeConditions        []diagnosis.NodeConditionRule
	UnhealthyNodeTaints            []diagnosis.NodeTaintRule
	ExtraNodeFaultPatterns         []*regexp.Regexp
}

// EffectiveRuntimeImage reports whether built-in /training-runtime injection is available.
func (o Options) EffectiveRuntimeImage() string {
	img := strings.TrimSpace(o.RuntimeImage)
	if img == "" || strings.EqualFold(img, "none") || strings.EqualFold(img, "disabled") {
		return ""
	}
	return img
}

// EffectivePreflightTimeout returns the cluster default preflight timeout in seconds.
func (o Options) EffectivePreflightTimeout() int32 {
	if o.DefaultPreflightTimeoutSeconds >= 10 && o.DefaultPreflightTimeoutSeconds <= 1800 {
		return o.DefaultPreflightTimeoutSeconds
	}
	return 180
}

// ExposedPortSpec describes one port exposed via an enhancer-managed ClusterIP Service.
type ExposedPortSpec struct {
	Role        string
	Port        int32
	Target      string // "Leader" (default) or "All"
	Name        string
	AppProtocol string
}

// PreflightMode selects how built-in preflight checks are configured on an external workload.
type PreflightMode string

const (
	PreflightModeOff      PreflightMode = ""
	PreflightModeAuto     PreflightMode = "auto"
	PreflightModeCustom   PreflightMode = "custom"
	PreflightModeDisabled PreflightMode = "disabled"

	valTrue      = "true"
	valFalse     = "false"
	valOff       = "off"
	valEnabled   = "enabled"
	valNone      = "none"
	targetLeader = "Leader"
)

// ResolvedPolicy holds the merged, validated enhancement policy for a JobSet or Pod.
type ResolvedPolicy struct {
	Enabled                  bool
	PreflightMode            PreflightMode
	PreflightGPU             bool
	PreflightRDMA            bool
	PreflightStorage         bool
	PreflightTimeoutSeconds  int32
	PreflightMinRDMAPorts    int32
	PreflightMinRDMARateGbps int32
	PreflightRoles           []string
	PreflightScript          string
	PreflightCommandRoles    []string
	HostfileFormat           string // "", "OpenMPI", "Plain", "Both"
	HostfileRoles            []string
	SSHBuiltin               bool
	SSHSecret                string
	SSHPort                  int32
	SSHServerRoles           []string
	SSHClientRoles           []string
	DebugHoldSeconds         int64
	FastFailExitCodes        []int32
	IgnorePreemptionRestarts bool
	ExposePorts              []ExposedPortSpec
	ContainerName            string
	EnforceGuardrails        bool
	WorkloadGroup            string
}

var knownEnhancerKeys = map[string]struct{}{
	AnnEnabled:                  {},
	LabelPodEnabled:             {},
	AnnPreflight:                {},
	AnnPreflightTimeout:         {},
	AnnPreflightMinRDMAPorts:    {},
	AnnPreflightMinRDMARateGbps: {},
	AnnPreflightRoles:           {},
	AnnPreflightScript:          {},
	AnnPreflightCommandRoles:    {},
	AnnHostfile:                 {},
	AnnHostfileRoles:            {},
	AnnSSH:                      {},
	AnnSSHSecret:                {},
	AnnSSHPort:                  {},
	AnnSSHServerRoles:           {},
	AnnSSHClientRoles:           {},
	AnnDebugHoldSeconds:         {},
	AnnFastFailExitCodes:        {},
	AnnIgnorePreemptionRestarts: {},
	AnnExposePorts:              {},
	AnnContainer:                {},
	AnnGuardrails:               {},
	AnnWorkloadGroup:            {},
}

// IsTrainTaskJobSet reports whether a JobSet is genuinely owned by a TrainTask controller
// via an authoritative OwnerReference (preventing tenant label spoofing on JobSet admission).
func IsTrainTaskJobSet(meta metav1.ObjectMeta) bool {
	for _, ref := range meta.OwnerReferences {
		if ref.Kind == "TrainTask" && strings.HasPrefix(ref.APIVersion, "training.scclabs.dev/") {
			return true
		}
	}
	return false
}

// HasJobOwnerReference reports whether a Pod is owned by a batch/v1 Job controller.
func HasJobOwnerReference(meta metav1.ObjectMeta) bool {
	for _, ref := range meta.OwnerReferences {
		if ref.Kind == "Job" &&
			(ref.APIVersion == "batch/v1" || strings.HasPrefix(ref.APIVersion, "batch/")) &&
			ref.UID != "" {
			return true
		}
	}
	return false
}

// IsTrainTaskOwned reports whether an object belongs to a TrainTask managed by TrainTaskReconciler.
func IsTrainTaskOwned(meta metav1.ObjectMeta) bool {
	if IsTrainTaskJobSet(meta) {
		return true
	}
	if HasJobOwnerReference(meta) &&
		(meta.Labels[render.TaskLabel] != "" || meta.Labels[render.ManagedByLabel] == render.ManagedByValue) {
		return true
	}
	return false
}

// isTrainTaskOwnedInPureMode reports whether an object carries both TrainTask ownership
// labels and ownership references when live TrainTask verification is disabled.
func isTrainTaskOwnedInPureMode(meta metav1.ObjectMeta) bool {
	return meta.Labels[render.TaskLabel] != "" && IsTrainTaskOwned(meta)
}

// lookupConfig returns the highest-precedence config value across object annotations,
// object labels, and namespace labels.
func lookupConfig(meta metav1.ObjectMeta, nsLabels map[string]string, key string) (string, bool) {
	if v, ok := meta.Annotations[key]; ok {
		return strings.TrimSpace(v), true
	}
	if v, ok := meta.Labels[key]; ok {
		return strings.TrimSpace(v), true
	}
	if v, ok := nsLabels[key]; ok {
		return strings.TrimSpace(v), true
	}
	return "", false
}

func isDisablingValue(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", valFalse, "0", valOff, string(PreflightModeDisabled), valNone:
		return true
	default:
		return false
	}
}

func isGuardrailsEnforced(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "enforce", valTrue, "on":
		return true
	default:
		return false
	}
}

func validateKnownEnhancerKeys(m map[string]string) error {
	for k := range m {
		if !strings.HasPrefix(k, Prefix) {
			continue
		}
		if _, ok := knownEnhancerKeys[k]; !ok {
			return fmt.Errorf("unknown enhancer key %q", k)
		}
	}
	return nil
}

func hasAnyActiveEnhancerKey(m map[string]string) bool {
	for k, v := range m {
		if !strings.HasPrefix(k, Prefix) {
			continue
		}
		if k == AnnEnabled || k == LabelPodEnabled {
			continue
		}
		if isDisablingValue(v) {
			continue
		}
		return true
	}
	return false
}

// ResolvePolicy merges object annotations/labels, namespace labels, and operator defaults.
// When forPod is true, namespace label enhance.training.scclabs.dev/pod-enabled=true also opts in.
func ResolvePolicy(
	meta metav1.ObjectMeta,
	nsLabels map[string]string,
	opts Options,
	forPod bool,
) (ResolvedPolicy, error) {
	return ResolvePolicyFor(meta, nsLabels, opts, forPod, IsTrainTaskOwned(meta))
}

// ResolvePolicyFor is ResolvePolicy with an explicit trainTaskOwned decision supplied by the
// caller after authoritative ownership verification, so a forged TrainTask OwnerReference
// cannot bypass enhancer guardrails.
func ResolvePolicyFor(
	meta metav1.ObjectMeta,
	nsLabels map[string]string,
	opts Options,
	forPod bool,
	trainTaskOwned bool,
) (ResolvedPolicy, error) {
	if trainTaskOwned {
		return ResolvedPolicy{}, nil
	}
	if err := validateKnownEnhancerKeys(meta.Annotations); err != nil {
		return ResolvedPolicy{}, err
	}
	if err := validateKnownEnhancerKeys(meta.Labels); err != nil {
		return ResolvedPolicy{}, err
	}

	nsOptedIn := isTruthy(nsLabels[AnnEnabled]) ||
		(forPod && isTruthy(nsLabels[LabelPodEnabled])) ||
		hasAnyActiveEnhancerKey(nsLabels)
	nsOrOpGuardrails := opts.EnforceGuardrails || isGuardrailsEnforced(nsLabels[AnnGuardrails])

	// Explicit enabled=false on object disables mutations, but cannot disable cluster/namespace
	// guardrails when the namespace itself opted into enhancement.
	// Note: for Pod admission, a namespace opting out JobSets via enabled=false does not override
	// namespace pod-enabled=true unless the Pod itself explicitly sets enabled=false.
	var enabledRaw string
	var hasEnabled bool
	if v, ok := meta.Annotations[AnnEnabled]; ok {
		enabledRaw, hasEnabled = strings.TrimSpace(v), true
	} else if v, ok := meta.Labels[AnnEnabled]; ok {
		enabledRaw, hasEnabled = strings.TrimSpace(v), true
	} else if !forPod || !isTruthy(nsLabels[LabelPodEnabled]) {
		if v, ok := nsLabels[AnnEnabled]; ok {
			enabledRaw, hasEnabled = strings.TrimSpace(v), true
		}
	}
	if hasEnabled {
		switch strings.ToLower(enabledRaw) {
		case valFalse, "0", valOff, string(PreflightModeDisabled):
			return ResolvedPolicy{
				Enabled:           false,
				EnforceGuardrails: nsOrOpGuardrails,
			}, nil
		case valTrue, "1", "on", valEnabled:
		default:
			return ResolvedPolicy{}, fmt.Errorf("%s must be true or false, got %q", AnnEnabled, enabledRaw)
		}
	}

	optedIn := nsOptedIn ||
		isTruthy(meta.Annotations[AnnEnabled]) ||
		isTruthy(meta.Labels[AnnEnabled]) ||
		hasAnyActiveEnhancerKey(meta.Annotations) ||
		hasAnyActiveEnhancerKey(meta.Labels)
	if !optedIn {
		return ResolvedPolicy{}, nil
	}

	p := ResolvedPolicy{
		Enabled:                 true,
		PreflightTimeoutSeconds: opts.EffectivePreflightTimeout(),
		SSHPort:                 runtimehelper.DefaultSSHPort,
		EnforceGuardrails:       nsOrOpGuardrails,
	}

	if err := resolvePreflightPolicy(&p, meta, nsLabels, opts); err != nil {
		return ResolvedPolicy{}, err
	}
	if !forPod {
		if err := resolveJobSetOnlyPolicy(&p, meta, nsLabels); err != nil {
			return ResolvedPolicy{}, err
		}
	}
	if err := resolveCommonPolicy(&p, meta, nsLabels, nsOrOpGuardrails); err != nil {
		return ResolvedPolicy{}, err
	}
	return p, nil
}

func resolvePreflightPolicy(
	p *ResolvedPolicy,
	meta metav1.ObjectMeta,
	nsLabels map[string]string,
	opts Options,
) error {
	if err := parsePreflightMode(p, meta, nsLabels, opts); err != nil {
		return err
	}
	if err := parsePreflightBounds(p, meta, nsLabels); err != nil {
		return err
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnPreflightRoles); ok && raw != "" {
		p.PreflightRoles = splitCSV(raw)
	}
	if raw, ok := meta.Annotations[AnnPreflightScript]; ok && raw != "" {
		if len(raw) > 32768 {
			return fmt.Errorf("%s exceeds 32768 bytes", AnnPreflightScript)
		}
		if strings.ContainsRune(raw, '\x00') {
			return fmt.Errorf("%s must not contain NUL bytes", AnnPreflightScript)
		}
		p.PreflightScript = raw
		if p.PreflightMode == PreflightModeOff {
			p.PreflightMode = PreflightModeAuto
		}
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnPreflightCommandRoles); ok && raw != "" {
		p.PreflightCommandRoles = splitCSV(raw)
	}
	return nil
}

func parsePreflightMode(
	p *ResolvedPolicy,
	meta metav1.ObjectMeta,
	nsLabels map[string]string,
	opts Options,
) error {
	raw, ok := lookupConfig(meta, nsLabels, AnnPreflight)
	if !ok || raw == "" {
		if opts.DefaultPreflight {
			p.PreflightMode = PreflightModeAuto
		}
		return nil
	}
	lower := strings.ToLower(raw)
	switch lower {
	case string(PreflightModeDisabled), valFalse, valOff, valNone:
		p.PreflightMode = PreflightModeDisabled
		return nil
	case string(PreflightModeAuto), valTrue, "on", valEnabled:
		p.PreflightMode = PreflightModeAuto
		return nil
	}
	p.PreflightMode = PreflightModeCustom
	for part := range strings.SplitSeq(lower, ",") {
		tok := strings.TrimSpace(part)
		switch tok {
		case "":
		case "gpu":
			p.PreflightGPU = true
		case "rdma":
			p.PreflightRDMA = true
		case "storage":
			p.PreflightStorage = true
		default:
			return fmt.Errorf("%s has unsupported check %q (allowed: auto, disabled, gpu, rdma, storage)",
				AnnPreflight, tok)
		}
	}
	return nil
}

func parsePreflightBounds(p *ResolvedPolicy, meta metav1.ObjectMeta, nsLabels map[string]string) error {
	if raw, ok := lookupConfig(meta, nsLabels, AnnPreflightTimeout); ok && raw != "" {
		v, err := parseIntInRange(raw, 10, 1800)
		if err != nil {
			return fmt.Errorf("%s must be an integer between 10 and 1800, got %q", AnnPreflightTimeout, raw)
		}
		p.PreflightTimeoutSeconds = int32(v)
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnPreflightMinRDMAPorts); ok && raw != "" {
		v, err := parseIntInRange(raw, 1, 32)
		if err != nil {
			return fmt.Errorf("%s must be an integer between 1 and 32, got %q", AnnPreflightMinRDMAPorts, raw)
		}
		p.PreflightMinRDMAPorts = int32(v)
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnPreflightMinRDMARateGbps); ok && raw != "" {
		v, err := parseIntInRange(raw, 1, 1600)
		if err != nil {
			return fmt.Errorf("%s must be an integer between 1 and 1600, got %q", AnnPreflightMinRDMARateGbps, raw)
		}
		p.PreflightMinRDMARateGbps = int32(v)
	}
	return nil
}

func parseIntInRange(raw string, minVal, maxVal int) (int, error) {
	v, err := strconv.Atoi(raw)
	if err != nil || v < minVal || v > maxVal {
		return 0, fmt.Errorf("out of range")
	}
	return v, nil
}

func resolveJobSetOnlyPolicy(
	p *ResolvedPolicy,
	meta metav1.ObjectMeta,
	nsLabels map[string]string,
) error {
	if err := resolveHostfileAndSSHPolicy(p, meta, nsLabels); err != nil {
		return err
	}
	return resolveFailureAndPortPolicy(p, meta, nsLabels)
}

func resolveHostfileAndSSHPolicy(
	p *ResolvedPolicy,
	meta metav1.ObjectMeta,
	nsLabels map[string]string,
) error {
	if raw, ok := lookupConfig(meta, nsLabels, AnnHostfile); ok && raw != "" {
		switch strings.ToLower(raw) {
		case "openmpi", valTrue, "on":
			p.HostfileFormat = "OpenMPI"
		case "plain":
			p.HostfileFormat = "Plain"
		case "both":
			p.HostfileFormat = "Both"
		case valFalse, valOff, string(PreflightModeDisabled), valNone:
			p.HostfileFormat = ""
		default:
			return fmt.Errorf("%s must be OpenMPI, Plain, or Both, got %q", AnnHostfile, raw)
		}
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnHostfileRoles); ok && raw != "" {
		p.HostfileRoles = splitCSV(raw)
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnSSH); ok && raw != "" {
		switch strings.ToLower(raw) {
		case "builtin", valTrue, "on":
			p.SSHBuiltin = true
		case valFalse, valOff, string(PreflightModeDisabled), valNone:
			p.SSHBuiltin = false
		default:
			return fmt.Errorf("%s must be builtin or disabled, got %q", AnnSSH, raw)
		}
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnSSHSecret); ok && raw != "" {
		if err := naming.ValidateResourceName(raw); err != nil {
			return fmt.Errorf("%s: %w", AnnSSHSecret, err)
		}
		p.SSHSecret = raw
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnSSHPort); ok && raw != "" {
		v, err := parseIntInRange(raw, 1024, 65535)
		if err != nil {
			return fmt.Errorf("%s must be an integer between 1024 and 65535, got %q", AnnSSHPort, raw)
		}
		p.SSHPort = int32(v)
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnSSHServerRoles); ok && raw != "" {
		p.SSHServerRoles = splitCSV(raw)
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnSSHClientRoles); ok && raw != "" {
		p.SSHClientRoles = splitCSV(raw)
	}
	return nil
}

func resolveFailureAndPortPolicy(
	p *ResolvedPolicy,
	meta metav1.ObjectMeta,
	nsLabels map[string]string,
) error {
	if raw, ok := lookupConfig(meta, nsLabels, AnnFastFailExitCodes); ok && raw != "" {
		codes, err := parseExitCodes(raw)
		if err != nil {
			return fmt.Errorf("%s: %w", AnnFastFailExitCodes, err)
		}
		p.FastFailExitCodes = codes
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnIgnorePreemptionRestarts); ok && raw != "" {
		switch strings.ToLower(raw) {
		case valTrue, "1", "on":
			p.IgnorePreemptionRestarts = true
		case valFalse, "0", valOff:
			p.IgnorePreemptionRestarts = false
		default:
			return fmt.Errorf("%s must be true or false, got %q", AnnIgnorePreemptionRestarts, raw)
		}
	}
	if raw, ok := meta.Annotations[AnnExposePorts]; ok && strings.TrimSpace(raw) != "" {
		ports, err := ParseExposePorts(raw)
		if err != nil {
			return fmt.Errorf("%s: %w", AnnExposePorts, err)
		}
		p.ExposePorts = ports
	}
	return nil
}

func resolveCommonPolicy(
	p *ResolvedPolicy,
	meta metav1.ObjectMeta,
	nsLabels map[string]string,
	nsOrOpGuardrails bool,
) error {
	if raw, ok := lookupConfig(meta, nsLabels, AnnDebugHoldSeconds); ok && raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || (v != 0 && (v < 60 || v > 14400)) {
			return fmt.Errorf("%s must be 0 or between 60 and 14400, got %q", AnnDebugHoldSeconds, raw)
		}
		p.DebugHoldSeconds = v
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnContainer); ok && raw != "" {
		if errs := k8svalidation.IsDNS1123Label(raw); len(errs) > 0 {
			return fmt.Errorf("%s invalid container name %q: %s", AnnContainer, raw, strings.Join(errs, "; "))
		}
		p.ContainerName = raw
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnGuardrails); ok && raw != "" {
		switch strings.ToLower(raw) {
		case "enforce", valTrue, "on":
			p.EnforceGuardrails = true
		case valOff, valFalse, string(PreflightModeDisabled):
			if nsOrOpGuardrails {
				return fmt.Errorf("%s cannot disable guardrails enforced by operator or namespace policy", AnnGuardrails)
			}
			p.EnforceGuardrails = false
		default:
			return fmt.Errorf("%s must be enforce or off, got %q", AnnGuardrails, raw)
		}
	}
	if raw, ok := lookupConfig(meta, nsLabels, AnnWorkloadGroup); ok && raw != "" {
		if len(raw) > 128 || naming.HasControlOrNUL(raw) {
			return fmt.Errorf("%s invalid workload group %q", AnnWorkloadGroup, raw)
		}
		p.WorkloadGroup = raw
	}
	return nil
}

// ParseExposePorts parses comma-separated "<role>:<port>[:Leader|All[:<name>[:<appProtocol>]]]" specs.
func ParseExposePorts(raw string) ([]ExposedPortSpec, error) {
	entries := splitCSV(raw)
	if len(entries) > 16 {
		return nil, fmt.Errorf("at most 16 exposed ports are allowed, got %d", len(entries))
	}
	out := make([]ExposedPortSpec, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	seenNames := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		parts := strings.Split(entry, ":")
		if len(parts) < 2 || len(parts) > 5 {
			return nil, fmt.Errorf("entry %q must match <role>:<port>[:Leader|All[:<name>[:<appProtocol>]]]", entry)
		}
		role := strings.TrimSpace(parts[0])
		if errs := k8svalidation.IsDNS1123Label(role); len(errs) > 0 {
			return nil, fmt.Errorf("invalid role %q: %s", role, strings.Join(errs, "; "))
		}
		portNum, err := strconv.Atoi(strings.TrimSpace(parts[1]))
		if err != nil || portNum < 1 || portNum > 65535 {
			return nil, fmt.Errorf("invalid port in %q: must be 1-65535", entry)
		}
		target := targetLeader
		if len(parts) >= 3 && strings.TrimSpace(parts[2]) != "" {
			switch strings.ToLower(strings.TrimSpace(parts[2])) {
			case "leader":
				target = targetLeader
			case "all":
				target = "All"
			default:
				return nil, fmt.Errorf("invalid target in %q: must be Leader or All", entry)
			}
		}
		portName := fmt.Sprintf("p%d", portNum)
		if len(parts) >= 4 && strings.TrimSpace(parts[3]) != "" {
			portName = strings.TrimSpace(parts[3])
			if errs := k8svalidation.IsValidPortName(portName); len(errs) > 0 {
				return nil, fmt.Errorf("invalid port name %q: %s", portName, strings.Join(errs, "; "))
			}
		}
		appProto := ""
		if len(parts) == 5 {
			appProto = strings.TrimSpace(parts[4])
			if appProto != "" {
				if errs := k8svalidation.IsQualifiedName(appProto); len(errs) > 0 || naming.HasControlOrNUL(appProto) {
					return nil, fmt.Errorf("invalid appProtocol %q", appProto)
				}
			}
		}
		dedupKey := fmt.Sprintf("%s/%s/%d", role, target, portNum)
		if _, dup := seen[dedupKey]; dup {
			return nil, fmt.Errorf("duplicate exposed port %s", dedupKey)
		}
		seen[dedupKey] = struct{}{}
		nameKey := fmt.Sprintf("%s/%s/%s", role, target, portName)
		if _, dup := seenNames[nameKey]; dup {
			return nil, fmt.Errorf("duplicate exposed port name %s", nameKey)
		}
		seenNames[nameKey] = struct{}{}
		out = append(out, ExposedPortSpec{
			Role:        role,
			Port:        int32(portNum),
			Target:      target,
			Name:        portName,
			AppProtocol: appProto,
		})
	}
	return out, nil
}

func parseExitCodes(raw string) ([]int32, error) {
	parts := splitCSV(raw)
	if len(parts) > 16 {
		return nil, fmt.Errorf("at most 16 exit codes are allowed, got %d", len(parts))
	}
	out := make([]int32, 0, len(parts))
	for _, p := range parts {
		v, err := strconv.Atoi(p)
		if err != nil || v < 1 || v > 255 {
			return nil, fmt.Errorf("exit code %q must be between 1 and 255", p)
		}
		c := int32(v)
		if !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	slices.Sort(out)
	return out, nil
}

func splitCSV(v string) []string {
	var out []string
	for part := range strings.SplitSeq(v, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func isTruthy(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case valTrue, "1", "on", valEnabled:
		return true
	default:
		return false
	}
}

// TargetContainerIndex selects the main training container in a PodSpec:
// explicit name if set, otherwise "node" if present, otherwise containers[0].
func TargetContainerIndex(containers []corev1.Container, explicit string) int {
	if len(containers) == 0 {
		return -1
	}
	if explicit != "" {
		for i := range containers {
			if containers[i].Name == explicit {
				return i
			}
		}
		return -1
	}
	for i := range containers {
		if containers[i].Name == naming.ReservedContainerNode {
			return i
		}
	}
	return 0
}

// ContainerResources returns the merged effective resource map (Limits override Requests per key).
func ContainerResources(c *corev1.Container) corev1.ResourceList {
	if c == nil {
		return nil
	}
	if len(c.Resources.Limits) == 0 {
		return c.Resources.Requests
	}
	if len(c.Resources.Requests) == 0 {
		return c.Resources.Limits
	}
	merged := make(corev1.ResourceList, len(c.Resources.Requests)+len(c.Resources.Limits))
	maps.Copy(merged, c.Resources.Requests)
	maps.Copy(merged, c.Resources.Limits)
	return merged
}

// ExtractContainerGPUs counts configured accelerator resources requested by container c.
func ExtractContainerGPUs(c *corev1.Container, gpuResourceNames []string) int32 {
	res := ContainerResources(c)
	if len(res) == 0 {
		return 0
	}
	for _, name := range gpuResourceNames {
		if qty, ok := res[corev1.ResourceName(name)]; ok && qty.Sign() > 0 {
			return int32(qty.Value())
		}
	}
	for k, qty := range res {
		if qty.Sign() > 0 && validation.IsAcceleratorResourceName(k, gpuResourceNames) {
			return int32(qty.Value())
		}
	}
	return 0
}

// ContainerUsesRDMA reports whether container c declares any RDMA extended resource.
func ContainerUsesRDMA(c *corev1.Container, rdmaResourceName string) bool {
	res := ContainerResources(c)
	for k, qty := range res {
		if qty.Sign() > 0 && validation.IsRDMAResourceName(k, rdmaResourceName) {
			return true
		}
	}
	return false
}
