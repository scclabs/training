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

package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"

	"github.com/scclabs/training/internal/render"
)

// managerFlags holds operator configuration loadable from either a structured
// YAML file (--config) or CLI flags (explicit CLI flags override config values).
type managerFlags struct {
	ConfigFile                      string                       `json:"-"`
	MetricsAddr                     string                       `json:"metricsBindAddress,omitempty"`
	MetricsCertPath                 string                       `json:"metricsCertPath,omitempty"`
	MetricsCertName                 string                       `json:"metricsCertName,omitempty"`
	MetricsCertKey                  string                       `json:"metricsCertKey,omitempty"`
	WebhookCertPath                 string                       `json:"webhookCertPath,omitempty"`
	WebhookCertName                 string                       `json:"webhookCertName,omitempty"`
	WebhookCertKey                  string                       `json:"webhookCertKey,omitempty"`
	WebhookPort                     int                          `json:"webhookPort,omitempty"`
	EnableLeaderElection            bool                         `json:"leaderElect,omitempty"`
	ProbeAddr                       string                       `json:"healthProbeBindAddress,omitempty"`
	SecureMetrics                   bool                         `json:"metricsSecure,omitempty"`
	EnableHTTP2                     bool                         `json:"enableHTTP2,omitempty"`
	GPULabels                       string                       `json:"gpuNodeLabels,omitempty"`
	GPUResourceNames                string                       `json:"gpuResourceNames,omitempty"`
	TolerationByResource            string                       `json:"tolerationByResource,omitempty"`
	DefaultEnvByResource            map[string]map[string]string `json:"defaultEnvByResource,omitempty"`
	DefaultWorkerCPU                string                       `json:"defaultWorkerCPU,omitempty"`
	DefaultWorkerMemory             string                       `json:"defaultWorkerMemory,omitempty"`
	DefaultSchedulerName            string                       `json:"defaultSchedulerName,omitempty"`
	RuntimeImage                    string                       `json:"runtimeImage,omitempty"`
	AutoSSHSecret                   bool                         `json:"autoSSHSecret,omitempty"`
	BootstrapImage                  string                       `json:"bootstrapImage,omitempty"`
	SSHDImage                       string                       `json:"sshdImage,omitempty"`
	SharedMemoryRatio               float64                      `json:"sharedMemoryRatio,omitempty"`
	DefaultSharedMemorySize         string                       `json:"defaultSharedMemorySize,omitempty"`
	WorkerServiceAccount            string                       `json:"workerServiceAccount,omitempty"`
	AllowCustomServiceAccount       bool                         `json:"allowCustomServiceAccount,omitempty"`
	DefaultQueueName                string                       `json:"defaultQueueName,omitempty"`
	EnforceDefaultQueue             bool                         `json:"enforceDefaultQueue,omitempty"`
	RecoveryPriorityClass           string                       `json:"recoveryPriorityClass,omitempty"`
	AllowHostNetwork                bool                         `json:"allowHostNetwork,omitempty"`
	AllowRDMAIPCLock                bool                         `json:"allowRDMAIPCLock,omitempty"`
	StrictWorkerSecurity            bool                         `json:"strictWorkerSecurity,omitempty"`
	RequireNonRoot                  bool                         `json:"requireNonRoot,omitempty"`
	DeniedPriorityClasses           string                       `json:"deniedPriorityClasses,omitempty"`
	AllowedRuntimeClasses           string                       `json:"allowedRuntimeClasses,omitempty"`
	AllowedSchedulers               string                       `json:"allowedSchedulers,omitempty"`
	PassthroughLabelPrefixes        string                       `json:"passthroughLabelPrefixes,omitempty"`
	RDMAResourceName                string                       `json:"rdmaResourceName,omitempty"`
	RDMAPerWorker                   int                          `json:"rdmaPerWorker,omitempty"`
	DefaultMasterPort               int                          `json:"defaultMasterPort,omitempty"`
	DefaultCheckpointGraceSeconds   int64                        `json:"defaultCheckpointGraceSeconds,omitempty"`
	DefaultTTLSeconds               int                          `json:"defaultTTLSecondsAfterFinished,omitempty"`
	DeleteFinishedTasksAfterSeconds int                          `json:"deleteFinishedTasksAfterSeconds,omitempty"`
	UnhealthyNodeConditions         string                       `json:"unhealthyNodeConditions,omitempty"`
	UnhealthyNodeTaints             string                       `json:"unhealthyNodeTaints,omitempty"`
	ExtraNodeFaultPatterns          []string                     `json:"extraNodeFaultPatterns,omitempty"`
	DefaultPreflightMinReplicas     int                          `json:"defaultPreflightMinReplicas,omitempty"`
	DefaultPreflightTimeoutSeconds  int                          `json:"defaultPreflightTimeoutSeconds,omitempty"`
	PreflightSettleSeconds          int                          `json:"preflightSettleSeconds,omitempty"`
	WatchNamespaces                 string                       `json:"watchNamespaces,omitempty"`
	EnableWebhook                   bool                         `json:"enableWebhook,omitempty"`
	EnableTrainTask                 bool                         `json:"enableTrainTask,omitempty"`
	EnableEnhancer                  bool                         `json:"enableEnhancer,omitempty"`
	EnhancerDefaultPreflight        bool                         `json:"enhancerDefaultPreflight,omitempty"`
	EnhancerEnforceGuardrails       bool                         `json:"enhancerEnforceGuardrails,omitempty"`
	EnhancerPodWebhook              bool                         `json:"enhancerPodWebhook,omitempty"`
	KubeAPIQPS                      float64                      `json:"kubeAPIQPS,omitempty"`
	KubeAPIBurst                    int                          `json:"kubeAPIBurst,omitempty"`
	ConcurrentTrainTaskReconciles   int                          `json:"concurrentTrainTaskReconciles,omitempty"`
	ConcurrentEnhancerReconciles    int                          `json:"concurrentEnhancerReconciles,omitempty"`
}

func defaultManagerFlags() *managerFlags {
	return &managerFlags{
		MetricsAddr:          "0",
		ProbeAddr:            ":8081",
		SecureMetrics:        false,
		WebhookCertName:      "tls.crt",
		WebhookCertKey:       "tls.key",
		WebhookPort:          9443,
		MetricsCertName:      "tls.crt",
		MetricsCertKey:       "tls.key",
		GPULabels:            render.GPULabel,
		GPUResourceNames:     string(render.GPUKey),
		TolerationByResource: "nvidia.com/gpu=nvidia.com/gpu",
		DefaultEnvByResource: map[string]map[string]string{
			"nvidia.com/gpu": {"TORCH_NCCL_ASYNC_ERROR_HANDLING": "1"},
		},
		DefaultWorkerCPU:                "4",
		DefaultWorkerMemory:             "16Gi",
		AutoSSHSecret:                   true,
		SharedMemoryRatio:               0.5,
		AllowHostNetwork:                false,
		AllowRDMAIPCLock:                true,
		StrictWorkerSecurity:            true,
		RequireNonRoot:                  false,
		DeniedPriorityClasses:           "system-cluster-critical,system-node-critical",
		RDMAResourceName:                "",
		RDMAPerWorker:                   1,
		DefaultMasterPort:               29500,
		DefaultCheckpointGraceSeconds:   render.DefaultCheckpointGraceSeconds,
		DefaultTTLSeconds:               -1,
		DeleteFinishedTasksAfterSeconds: -1,
		DefaultPreflightMinReplicas:     0,
		DefaultPreflightTimeoutSeconds:  180,
		PreflightSettleSeconds:          3,
		EnableWebhook:                   false,
		EnableTrainTask:                 true,
		EnableEnhancer:                  false,
		EnhancerDefaultPreflight:        false,
		EnhancerEnforceGuardrails:       false,
		EnhancerPodWebhook:              true,
		KubeAPIQPS:                      50,
		KubeAPIBurst:                    100,
		ConcurrentTrainTaskReconciles:   16,
		ConcurrentEnhancerReconciles:    8,
	}
}

type envByResourceFlag struct {
	target *map[string]map[string]string
}

func (e *envByResourceFlag) String() string {
	if e.target == nil || len(*e.target) == 0 {
		return "{}"
	}
	raw, err := json.Marshal(*e.target)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func (e *envByResourceFlag) Set(val string) error {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" || trimmed == "{}" {
		*e.target = nil
		return nil
	}
	var parsed map[string]map[string]string
	if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
		return fmt.Errorf("parse JSON map: %w", err)
	}
	*e.target = parsed
	return nil
}

type patternListFlag struct {
	target *[]string
	seen   bool
}

func (p *patternListFlag) String() string {
	if p.target == nil || len(*p.target) == 0 {
		return ""
	}
	raw, err := json.Marshal(*p.target)
	if err != nil {
		return ""
	}
	return string(raw)
}

func (p *patternListFlag) Set(val string) error {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" || trimmed == "[]" {
		*p.target = nil
		p.seen = true
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []string
		if err := json.Unmarshal([]byte(trimmed), &list); err == nil {
			*p.target = list
			p.seen = true
			return nil
		} else if strings.HasPrefix(trimmed, `["`) {
			return fmt.Errorf("parse JSON string array: %w", err)
		}
	}
	if !p.seen {
		*p.target = nil
		p.seen = true
	}
	*p.target = append(*p.target, trimmed)
	return nil
}

func bindFlags(fs *flag.FlagSet) *managerFlags {
	f := defaultManagerFlags()
	bindFlagsInto(fs, f)
	return f
}

func bindFlagsInto(fs *flag.FlagSet, f *managerFlags) {
	fs.StringVar(&f.ConfigFile, "config", f.ConfigFile,
		"Optional path to a structured YAML config file (explicit CLI flags take precedence).")
	fs.StringVar(&f.MetricsAddr, "metrics-bind-address", f.MetricsAddr,
		"The address the metrics endpoint binds to (:8443 HTTPS, :8080 HTTP, or 0 to disable).")
	fs.StringVar(&f.ProbeAddr, "health-probe-bind-address", f.ProbeAddr, "The address the probe endpoint binds to.")
	fs.BoolVar(&f.EnableLeaderElection, "leader-elect", f.EnableLeaderElection,
		"Enable leader election for controller manager.")
	fs.BoolVar(&f.SecureMetrics, "metrics-secure", f.SecureMetrics, "Serve the metrics endpoint securely via HTTPS.")
	fs.StringVar(&f.WebhookCertPath, "webhook-cert-path", f.WebhookCertPath,
		"Directory containing the webhook TLS certificate.")
	fs.StringVar(&f.WebhookCertName, "webhook-cert-name", f.WebhookCertName, "Webhook TLS certificate file name.")
	fs.StringVar(&f.WebhookCertKey, "webhook-cert-key", f.WebhookCertKey, "Webhook TLS key file name.")
	fs.IntVar(&f.WebhookPort, "webhook-port", f.WebhookPort, "Port the webhook server listens on (-1 to disable).")
	fs.StringVar(&f.MetricsCertPath, "metrics-cert-path", f.MetricsCertPath,
		"Directory containing the metrics TLS certificate.")
	fs.StringVar(&f.MetricsCertName, "metrics-cert-name", f.MetricsCertName, "Metrics TLS certificate file name.")
	fs.StringVar(&f.MetricsCertKey, "metrics-cert-key", f.MetricsCertKey, "Metrics TLS key file name.")
	fs.BoolVar(&f.EnableHTTP2, "enable-http2", f.EnableHTTP2, "Enable HTTP/2 for the metrics and webhook servers.")
	fs.StringVar(&f.GPULabels, "gpu-node-labels", f.GPULabels,
		"Comma-separated nodeSelector label keys carrying GPU model names (read-only observation).")
	fs.StringVar(&f.GPUResourceNames, "gpu-resource-names", f.GPUResourceNames,
		"Comma-separated extended accelerator resource names.")
	fs.StringVar(&f.TolerationByResource, "toleration-by-resource", f.TolerationByResource,
		"Comma-separated resourceName=taintKey[:NoSchedule|PreferNoSchedule|NoExecute] "+
			"pairs injected on roles requesting that resource.")
	fs.Var(&envByResourceFlag{target: &f.DefaultEnvByResource}, "default-env-by-resource",
		"JSON map of resourceName -> {ENV: value} defaults injected on roles requesting that resource.")
	fs.StringVar(&f.DefaultWorkerCPU, "default-worker-cpu", f.DefaultWorkerCPU,
		"Default CPU request/limit when role resources omit cpu (empty disables default injection).")
	fs.StringVar(&f.DefaultWorkerMemory, "default-worker-memory", f.DefaultWorkerMemory,
		"Default memory request/limit when role resources omit memory (empty disables default injection).")
	fs.StringVar(&f.DefaultSchedulerName, "default-scheduler-name", f.DefaultSchedulerName,
		"Optional default Kubernetes schedulerName applied when spec.schedulerName is unset.")
	fs.StringVar(&f.RuntimeImage, "runtime-image", f.RuntimeImage,
		"Image carrying /training-runtime for built-in zero-OpenSSH ssh/sshd & pure-Go bootstrap (empty or 'none' disables).")
	fs.BoolVar(&f.AutoSSHSecret, "auto-ssh-secret", f.AutoSSHSecret,
		"Auto-create an immutable per-task Ed25519 Secret when spec.ssh.secretName is omitted (requires secrets create).")
	fs.StringVar(&f.BootstrapImage, "bootstrap-image", f.BootstrapImage,
		"Optional image for the system training-bootstrap initContainer (empty reuses role image).")
	fs.StringVar(&f.SSHDImage, "sshd-image", f.SSHDImage,
		"Optional default image for the system training-sshd native sidecar (empty reuses role image).")
	fs.Float64Var(&f.SharedMemoryRatio, "shared-memory-ratio", f.SharedMemoryRatio,
		"Fraction of memory limit mounted as /dev/shm (0 < ratio <= 1).")
	fs.StringVar(&f.DefaultSharedMemorySize, "default-shared-memory-size", f.DefaultSharedMemorySize,
		"Fallback /dev/shm sizeLimit when role memory is unset (e.g. '8Gi' for external webhooks; empty omits sizeLimit).")
	fs.StringVar(&f.WorkerServiceAccount, "worker-service-account", f.WorkerServiceAccount,
		"Default ServiceAccount for worker pods.")
	fs.BoolVar(&f.AllowCustomServiceAccount, "allow-custom-service-account", f.AllowCustomServiceAccount,
		"Allow TrainTasks to specify custom spec.serviceAccountName.")
	fs.StringVar(&f.DefaultQueueName, "default-queue-name", f.DefaultQueueName,
		"Default Kueue LocalQueue when label is unset.")
	fs.BoolVar(&f.EnforceDefaultQueue, "enforce-default-queue", f.EnforceDefaultQueue,
		"Reject kueue.x-k8s.io/queue-name=none opt-out when --default-queue-name is set.")
	fs.StringVar(&f.RecoveryPriorityClass, "recovery-priority-class", f.RecoveryPriorityClass,
		"Optional Kueue WorkloadPriorityClass applied to queued JobSets recovering from NodeFailure.")
	fs.BoolVar(&f.AllowHostNetwork, "allow-host-network", f.AllowHostNetwork,
		"Allow hostNetwork for RDMA worker pods.")
	fs.BoolVar(&f.AllowRDMAIPCLock, "allow-rdma-ipc-lock", f.AllowRDMAIPCLock,
		"Add IPC_LOCK capability to RDMA worker containers (disable under PSA baseline).")
	fs.BoolVar(&f.StrictWorkerSecurity, "strict-worker-security", f.StrictWorkerSecurity,
		"Drop all capabilities (keeping IPC_LOCK for RDMA when allowed) and disallow privilege escalation.")
	fs.BoolVar(&f.RequireNonRoot, "require-non-root", f.RequireNonRoot,
		"Require worker, init, and sidecar containers to run as non-root.")
	fs.StringVar(&f.DeniedPriorityClasses, "denied-priority-classes", f.DeniedPriorityClasses,
		"Comma-separated PriorityClassNames disallowed on TrainTasks.")
	fs.StringVar(&f.AllowedRuntimeClasses, "allowed-runtime-classes", f.AllowedRuntimeClasses,
		"Optional comma-separated RuntimeClassName allowlist for TrainTasks (empty allows any).")
	fs.StringVar(&f.AllowedSchedulers, "allowed-schedulers", f.AllowedSchedulers,
		"Optional comma-separated schedulerName allowlist for TrainTasks (empty allows any).")
	fs.StringVar(&f.PassthroughLabelPrefixes, "passthrough-label-prefixes", f.PassthroughLabelPrefixes,
		"Comma-separated non-Kueue label key prefixes propagated to rendered child objects.")
	fs.StringVar(&f.RDMAResourceName, "rdma-resource-name", f.RDMAResourceName,
		"Optional RDMA extended resource name auto-filled when rdma: true (empty disables auto-fill).")
	fs.IntVar(&f.RDMAPerWorker, "rdma-per-worker", f.RDMAPerWorker, "Default RDMA devices requested per worker.")
	fs.IntVar(&f.DefaultMasterPort, "default-master-port", f.DefaultMasterPort,
		"Default rendezvous port for MASTER_PORT.")
	fs.Int64Var(&f.DefaultCheckpointGraceSeconds, "default-checkpoint-grace-seconds", f.DefaultCheckpointGraceSeconds,
		"Default terminationGracePeriodSeconds when checkpoint or preStopCommand is set.")
	fs.IntVar(&f.DefaultTTLSeconds, "default-ttl-seconds-after-finished", f.DefaultTTLSeconds,
		"Default seconds after completion before round resources are cleaned up (-1 disables).")
	fs.IntVar(&f.DeleteFinishedTasksAfterSeconds, "delete-finished-tasks-after-seconds",
		f.DeleteFinishedTasksAfterSeconds,
		"Optional seconds after completion before terminal TrainTask CRs are garbage collected (-1 disables).")
	fs.StringVar(&f.UnhealthyNodeConditions, "unhealthy-node-conditions", f.UnhealthyNodeConditions,
		"Comma-separated NodeConditions marking a node unhealthy (e.g. 'GPUXidError,GPUHealthy=False').")
	fs.StringVar(&f.UnhealthyNodeTaints, "unhealthy-node-taints", f.UnhealthyNodeTaints,
		"Comma-separated Node taint keys or key=value pairs marking a node unhealthy.")
	fs.Var(&patternListFlag{target: &f.ExtraNodeFaultPatterns}, "extra-node-fault-patterns",
		"Extra regex patterns (repeatable or JSON array) triggering suspected node isolation.")
	fs.IntVar(&f.DefaultPreflightMinReplicas, "default-preflight-min-replicas", f.DefaultPreflightMinReplicas,
		"Optional replica threshold to auto-enable built-in GPU/RDMA/storage preflight (0 disables).")
	fs.IntVar(&f.DefaultPreflightTimeoutSeconds, "default-preflight-timeout-seconds", f.DefaultPreflightTimeoutSeconds,
		"Default timeout in seconds for in-place preflight checks (10-1800).")
	fs.IntVar(&f.PreflightSettleSeconds, "preflight-settle-seconds", f.PreflightSettleSeconds,
		"Seconds to aggregate multi-replica preflight failures before isolating minority nodes (0-30).")
	fs.StringVar(&f.WatchNamespaces, "watch-namespaces", f.WatchNamespaces,
		"Optional comma-separated namespace list restricting informer watches for unitized deployments.")
	fs.BoolVar(&f.EnableWebhook, "enable-webhook", f.EnableWebhook,
		"Serve admission webhooks (TrainTask and/or Enhancer depending on enabled tracks).")
	fs.BoolVar(&f.EnableTrainTask, "enable-traintask", f.EnableTrainTask,
		"Enable the TrainTask CRD controller and validation webhook.")
	fs.BoolVar(&f.EnableEnhancer, "enable-enhancer", f.EnableEnhancer,
		"Enable the external workload Enhancer (JobSet/Kubeflow Trainer v2 and Pod webhooks + side-channel diagnosis).")
	fs.BoolVar(&f.EnhancerDefaultPreflight, "enhancer-default-preflight", f.EnhancerDefaultPreflight,
		"Auto-enable built-in GPU/RDMA/storage preflight on opted-in enhanced external workloads when annotation is omitted.")
	fs.BoolVar(&f.EnhancerEnforceGuardrails, "enhancer-enforce-guardrails", f.EnhancerEnforceGuardrails,
		"Enforce cluster PodSpec security guardrails on opted-in enhanced external workloads by default.")
	fs.BoolVar(&f.EnhancerPodWebhook, "enhancer-pod-webhook", f.EnhancerPodWebhook,
		"Enable Pod-layer enhancer webhooks and standalone PodGroupReconciler for non-JobSet training Pods.")
	fs.Float64Var(&f.KubeAPIQPS, "kube-api-qps", f.KubeAPIQPS, "QPS limit for Kubernetes API client calls.")
	fs.IntVar(&f.KubeAPIBurst, "kube-api-burst", f.KubeAPIBurst, "Burst limit for Kubernetes API client calls.")
	fs.IntVar(&f.ConcurrentTrainTaskReconciles, "concurrent-traintask-reconciles", f.ConcurrentTrainTaskReconciles,
		"Maximum concurrent reconciles for TrainTask.")
	fs.IntVar(&f.ConcurrentEnhancerReconciles, "concurrent-enhancer-reconciles", f.ConcurrentEnhancerReconciles,
		"Maximum concurrent reconciles for the external workload Enhancer.")
}

// applyConfigFile loads an optional YAML config file into f while preserving
// any flags that were explicitly supplied on fs.
func applyConfigFile(fs *flag.FlagSet, f *managerFlags) error {
	path := strings.TrimSpace(f.ConfigFile)
	if path == "" {
		return nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config file %q: %w", path, err)
	}
	explicit := map[string]string{}
	fs.Visit(func(fl *flag.Flag) {
		explicit[fl.Name] = fl.Value.String()
	})
	loaded := defaultManagerFlags()
	var rawKeys map[string]any
	if err := yaml.Unmarshal(raw, &rawKeys); err == nil {
		if _, hasEnvMap := rawKeys["defaultEnvByResource"]; hasEnvMap {
			loaded.DefaultEnvByResource = nil
		}
	}
	if err := yaml.UnmarshalStrict(raw, loaded); err != nil {
		return fmt.Errorf("parse config file %q: %w", path, err)
	}
	loaded.ConfigFile = path
	*f = *loaded

	// Re-apply explicit CLI overrides on top of config file values.
	for name, val := range explicit {
		if name == "config" {
			continue
		}
		if fl := fs.Lookup(name); fl != nil {
			if err := fl.Value.Set(val); err != nil {
				return fmt.Errorf("re-apply flag --%s: %w", name, err)
			}
		}
	}
	return nil
}

func splitList(v string) []string {
	out := []string{}
	for part := range strings.SplitSeq(v, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func validateManagerFlags(f *managerFlags) error {
	if math.IsNaN(f.SharedMemoryRatio) || math.IsInf(f.SharedMemoryRatio, 0) ||
		f.SharedMemoryRatio <= 0 || f.SharedMemoryRatio > 1 {
		return fmt.Errorf("invalid --shared-memory-ratio %v: must be in (0, 1]", f.SharedMemoryRatio)
	}
	if f.WebhookPort < -1 || f.WebhookPort > 65535 {
		return fmt.Errorf("invalid --webhook-port %d: must be -1 or in [0, 65535]", f.WebhookPort)
	}
	if f.DefaultMasterPort < 1024 || f.DefaultMasterPort > 65535 {
		return fmt.Errorf("invalid --default-master-port %d: must be in [1024, 65535]", f.DefaultMasterPort)
	}
	if f.RDMAPerWorker < 1 || f.RDMAPerWorker > math.MaxInt32 {
		return fmt.Errorf(
			"invalid --rdma-per-worker %d: must be in [1, %d]", f.RDMAPerWorker, math.MaxInt32)
	}
	if f.DefaultTTLSeconds > math.MaxInt32 {
		return fmt.Errorf(
			"invalid --default-ttl-seconds-after-finished %d: exceeds int32 maximum", f.DefaultTTLSeconds)
	}
	if f.DeleteFinishedTasksAfterSeconds > math.MaxInt32 {
		return fmt.Errorf(
			"invalid --delete-finished-tasks-after-seconds %d: exceeds int32 maximum",
			f.DeleteFinishedTasksAfterSeconds)
	}
	if f.DefaultCheckpointGraceSeconds < 0 {
		return fmt.Errorf(
			"invalid --default-checkpoint-grace-seconds %d: must be >= 0", f.DefaultCheckpointGraceSeconds)
	}
	if math.IsNaN(f.KubeAPIQPS) || math.IsInf(f.KubeAPIQPS, 0) || f.KubeAPIQPS <= 0 {
		return fmt.Errorf("invalid --kube-api-qps %v: must be finite and > 0", f.KubeAPIQPS)
	}
	if f.KubeAPIBurst <= 0 {
		return fmt.Errorf("invalid --kube-api-burst %d: must be > 0", f.KubeAPIBurst)
	}
	if !f.EnableTrainTask && !f.EnableEnhancer {
		return fmt.Errorf("at least one of --enable-traintask or --enable-enhancer must be true")
	}
	if f.ConcurrentTrainTaskReconciles < 1 {
		return fmt.Errorf(
			"invalid --concurrent-traintask-reconciles %d: must be >= 1", f.ConcurrentTrainTaskReconciles)
	}
	if f.ConcurrentEnhancerReconciles < 1 {
		return fmt.Errorf(
			"invalid --concurrent-enhancer-reconciles %d: must be >= 1", f.ConcurrentEnhancerReconciles)
	}
	if f.DefaultPreflightMinReplicas < 0 || f.DefaultPreflightMinReplicas > 256 {
		return fmt.Errorf(
			"invalid --default-preflight-min-replicas %d: must be in [0, 256]", f.DefaultPreflightMinReplicas)
	}
	if f.DefaultPreflightTimeoutSeconds < 10 || f.DefaultPreflightTimeoutSeconds > 1800 {
		return fmt.Errorf(
			"invalid --default-preflight-timeout-seconds %d: must be in [10, 1800]", f.DefaultPreflightTimeoutSeconds)
	}
	if f.PreflightSettleSeconds < 0 || f.PreflightSettleSeconds > 30 {
		return fmt.Errorf(
			"invalid --preflight-settle-seconds %d: must be in [0, 30]", f.PreflightSettleSeconds)
	}
	return nil
}

func buildRenderOptions(f *managerFlags) (render.Options, bool, error) {
	tolerationMap, err := parseResourceTolerationMap(f.TolerationByResource)
	if err != nil {
		return render.Options{}, false, fmt.Errorf("invalid --toleration-by-resource: %w", err)
	}
	defaultWorkerCPU, err := parseOptionalPositiveQuantity(f.DefaultWorkerCPU)
	if err != nil {
		return render.Options{}, false, fmt.Errorf("invalid --default-worker-cpu: %w", err)
	}
	defaultWorkerMemory, err := parseOptionalPositiveQuantity(f.DefaultWorkerMemory)
	if err != nil {
		return render.Options{}, false, fmt.Errorf("invalid --default-worker-memory: %w", err)
	}
	defaultShmSize, err := parseOptionalPositiveQuantity(f.DefaultSharedMemorySize)
	if err != nil {
		return render.Options{}, false, fmt.Errorf("invalid --default-shared-memory-size: %w", err)
	}
	if err := validateManagerFlags(f); err != nil {
		return render.Options{}, false, err
	}

	recoveryPriorityClass := strings.TrimSpace(f.RecoveryPriorityClass)
	if recoveryPriorityClass != "" {
		if errs := validation.IsDNS1123Subdomain(recoveryPriorityClass); len(errs) > 0 {
			return render.Options{}, false, fmt.Errorf(
				"invalid --recovery-priority-class %q: %s", recoveryPriorityClass, strings.Join(errs, "; "))
		}
	}

	enforceQueue := f.EnforceDefaultQueue && f.DefaultQueueName != "" && f.DefaultQueueName != render.NoQueue
	opts := render.Options{
		GPULabels:                      splitList(f.GPULabels),
		GPUResourceNames:               splitList(f.GPUResourceNames),
		TolerationByResource:           tolerationMap,
		DefaultEnvByResource:           f.DefaultEnvByResource,
		DefaultWorkerCPU:               defaultWorkerCPU,
		DefaultWorkerMemory:            defaultWorkerMemory,
		DefaultSchedulerName:           strings.TrimSpace(f.DefaultSchedulerName),
		RuntimeImage:                   strings.TrimSpace(f.RuntimeImage),
		BootstrapImage:                 strings.TrimSpace(f.BootstrapImage),
		SSHDImage:                      strings.TrimSpace(f.SSHDImage),
		SharedMemoryRatio:              f.SharedMemoryRatio,
		DefaultSharedMemorySize:        defaultShmSize,
		ServiceAccountName:             f.WorkerServiceAccount,
		AllowCustomServiceAccount:      f.AllowCustomServiceAccount,
		DefaultQueueName:               f.DefaultQueueName,
		EnforceDefaultQueue:            enforceQueue,
		RecoveryPriorityClass:          recoveryPriorityClass,
		RDMAResourceName:               strings.TrimSpace(f.RDMAResourceName),
		RDMAPerWorker:                  int32(f.RDMAPerWorker),
		DefaultMasterPort:              int32(f.DefaultMasterPort),
		DefaultCheckpointGraceSeconds:  f.DefaultCheckpointGraceSeconds,
		DisallowHostNetwork:            !f.AllowHostNetwork,
		DisallowRDMAIPCLock:            !f.AllowRDMAIPCLock,
		RelaxedWorkerSecurity:          !f.StrictWorkerSecurity,
		PassthroughLabelPrefixes:       splitList(f.PassthroughLabelPrefixes),
		DefaultPreflightMinReplicas:    int32(f.DefaultPreflightMinReplicas),
		DefaultPreflightTimeoutSeconds: int32(f.DefaultPreflightTimeoutSeconds),
	}
	opts.Compile()
	return opts, enforceQueue, nil
}

func parseOptionalPositiveQuantity(v string) (string, error) {
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return "", nil
	}
	q, err := resource.ParseQuantity(trimmed)
	if err != nil {
		return "", fmt.Errorf("parse quantity %q: %w", trimmed, err)
	}
	if q.Sign() <= 0 {
		return "", fmt.Errorf("quantity %q must be positive", trimmed)
	}
	return trimmed, nil
}

func parseResourceTolerationMap(v string) (map[string]string, error) {
	entries := splitList(v)
	if len(entries) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(entries))
	for _, entry := range entries {
		resKey, taintTarget, hasEq := strings.Cut(entry, "=")
		resKey = strings.TrimSpace(resKey)
		if resKey == "" {
			return nil, fmt.Errorf("toleration mapping %q has empty resource key", entry)
		}
		if !hasEq {
			taintTarget = resKey
		} else {
			taintTarget = strings.TrimSpace(taintTarget)
		}
		if _, _, err := render.ParseTolerationTarget(taintTarget); err != nil {
			return nil, fmt.Errorf("toleration mapping %q: %w", entry, err)
		}
		out[resKey] = taintTarget
	}
	return out, nil
}
