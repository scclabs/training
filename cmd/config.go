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
	"flag"
	"fmt"
	"os"
	"strings"

	"sigs.k8s.io/yaml"

	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
)

// managerFlags holds operator configuration loadable from either a structured
// YAML file (--config) or CLI flags (explicit CLI flags override config values).
type managerFlags struct {
	ConfigFile                      string  `json:"-"`
	MetricsAddr                     string  `json:"metricsBindAddress,omitempty"`
	MetricsCertPath                 string  `json:"metricsCertPath,omitempty"`
	MetricsCertName                 string  `json:"metricsCertName,omitempty"`
	MetricsCertKey                  string  `json:"metricsCertKey,omitempty"`
	WebhookCertPath                 string  `json:"webhookCertPath,omitempty"`
	WebhookCertName                 string  `json:"webhookCertName,omitempty"`
	WebhookCertKey                  string  `json:"webhookCertKey,omitempty"`
	WebhookPort                     int     `json:"webhookPort,omitempty"`
	EnableLeaderElection            bool    `json:"leaderElect,omitempty"`
	ProbeAddr                       string  `json:"healthProbeBindAddress,omitempty"`
	SecureMetrics                   bool    `json:"metricsSecure,omitempty"`
	EnableHTTP2                     bool    `json:"enableHTTP2,omitempty"`
	GPULabel                        string  `json:"gpuNodeLabel,omitempty"`
	GPUResourceName                 string  `json:"gpuResourceName,omitempty"`
	GPUTolerationKeys               string  `json:"gpuTolerationKeys,omitempty"`
	SpotTolerationKeys              string  `json:"spotTolerationKeys,omitempty"`
	SpotPriorityClass               string  `json:"spotPriorityClass,omitempty"`
	GuaranteedPriorityClass         string  `json:"guaranteedPriorityClass,omitempty"`
	SharedMemoryRatio               float64 `json:"sharedMemoryRatio,omitempty"`
	WorkerServiceAccount            string  `json:"workerServiceAccount,omitempty"`
	AllowCustomServiceAccount       bool    `json:"allowCustomServiceAccount,omitempty"`
	DefaultQueueName                string  `json:"defaultQueueName,omitempty"`
	EnforceDefaultQueue             bool    `json:"enforceDefaultQueue,omitempty"`
	AllowHostNetwork                bool    `json:"allowHostNetwork,omitempty"`
	AllowRDMAIPCLock                bool    `json:"allowRDMAIPCLock,omitempty"`
	AllowPreflightInitDevices       bool    `json:"allowPreflightInitDevices,omitempty"`
	StrictWorkerSecurity            bool    `json:"strictWorkerSecurity,omitempty"`
	EnableTaskNetworkPolicy         bool    `json:"enableTaskNetworkPolicy,omitempty"`
	ExposedPortIngressNamespaces    string  `json:"exposedPortIngressNamespaces,omitempty"`
	PassthroughLabelPrefixes        string  `json:"passthroughLabelPrefixes,omitempty"`
	AllowedModelNamespaces          string  `json:"allowedModelNamespaces,omitempty"`
	RDMAResourceName                string  `json:"rdmaResourceName,omitempty"`
	RDMAPerWorker                   int     `json:"rdmaPerWorker,omitempty"`
	DatasetCSIDriver                string  `json:"datasetCSIDriver,omitempty"`
	AllowedDatasetURISchemes        string  `json:"allowedDatasetURISchemes,omitempty"`
	DefaultMasterPort               int     `json:"defaultMasterPort,omitempty"`
	DefaultCheckpointGraceSeconds   int64   `json:"defaultCheckpointGraceSeconds,omitempty"`
	DefaultTTLSeconds               int     `json:"defaultTTLSecondsAfterFinished,omitempty"`
	DeleteFinishedTasksAfterSeconds int     `json:"deleteFinishedTasksAfterSeconds,omitempty"`
	CompactWorkerStatus             bool    `json:"compactWorkerStatus,omitempty"`
	ExecutionBackend                string  `json:"executionBackend,omitempty"`
	UnhealthyNodeConditions         string  `json:"unhealthyNodeConditions,omitempty"`
	UnhealthyNodeTaints             string  `json:"unhealthyNodeTaints,omitempty"`
	EnableNodeReporting             bool    `json:"enableNodeReporting,omitempty"`
	EnableWorkspaceIntegration      bool    `json:"enableWorkspaceIntegration,omitempty"`
	EnableModelHubIntegration       bool    `json:"enableModelHubIntegration,omitempty"`
	PrometheusURL                   string  `json:"prometheusURL,omitempty"`
	GPUUtilMetric                   string  `json:"gpuUtilMetric,omitempty"`
	PrometheusCAFile                string  `json:"prometheusCAFile,omitempty"`
	PrometheusBearerTokenFile       string  `json:"prometheusBearerTokenFile,omitempty"`
	EnablePerTaskMetrics            bool    `json:"enablePerTaskMetrics,omitempty"`
	WatchNamespaces                 string  `json:"watchNamespaces,omitempty"`
	ShardCount                      int     `json:"shardCount,omitempty"`
	ShardID                         int     `json:"shardID,omitempty"`
	ShardLabelSelector              string  `json:"shardLabelSelector,omitempty"`
	EnableWebhook                   bool    `json:"enableWebhook,omitempty"`
	KubeAPIQPS                      float64 `json:"kubeAPIQPS,omitempty"`
	KubeAPIBurst                    int     `json:"kubeAPIBurst,omitempty"`
	ConcurrentTrainTaskReconciles   int     `json:"concurrentTrainTaskReconciles,omitempty"`
}

func defaultManagerFlags() *managerFlags {
	return &managerFlags{
		MetricsAddr:                     "0",
		ProbeAddr:                       ":8081",
		SecureMetrics:                   true,
		WebhookCertName:                 "tls.crt",
		WebhookCertKey:                  "tls.key",
		WebhookPort:                     9443,
		MetricsCertName:                 "tls.crt",
		MetricsCertKey:                  "tls.key",
		GPULabel:                        render.GPULabel,
		GPUResourceName:                 string(render.GPUKey),
		GPUTolerationKeys:               "nvidia.com/gpu",
		SharedMemoryRatio:               0.5,
		AllowHostNetwork:                true,
		AllowRDMAIPCLock:                true,
		AllowPreflightInitDevices:       true,
		StrictWorkerSecurity:            true,
		RDMAResourceName:                string(render.RDMAKey),
		RDMAPerWorker:                   1,
		AllowedDatasetURISchemes:        strings.Join(naming.DefaultAllowedDatasetSchemes, ","),
		DefaultMasterPort:               29500,
		DefaultCheckpointGraceSeconds:   render.DefaultCheckpointGraceSeconds,
		DefaultTTLSeconds:               -1,
		DeleteFinishedTasksAfterSeconds: -1,
		ExecutionBackend:                controller.ExecutionBackendTrainer,
		GPUUtilMetric:                   controller.DefaultGPUUtilMetric,
		ShardCount:                      1,
		EnableWebhook:                   true,
		KubeAPIQPS:                      50,
		KubeAPIBurst:                    100,
		ConcurrentTrainTaskReconciles:   16,
	}
}

func bindFlags(fs *flag.FlagSet) *managerFlags {
	f := defaultManagerFlags()
	bindFlagsInto(fs, f)
	return f
}

func bindFlagsInto(fs *flag.FlagSet, f *managerFlags) {
	fs.StringVar(&f.ConfigFile, "config", f.ConfigFile,
		"Optional path to a structured YAML configuration file (explicit CLI flags take precedence).")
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
	fs.StringVar(&f.GPULabel, "gpu-node-label", f.GPULabel, "Node label carrying the GPU model.")
	fs.StringVar(&f.GPUResourceName, "gpu-resource-name", f.GPUResourceName, "Default GPU extended resource name.")
	fs.StringVar(&f.GPUTolerationKeys, "gpu-toleration-keys", f.GPUTolerationKeys, "Comma-separated GPU taint keys.")
	fs.StringVar(&f.SpotTolerationKeys, "spot-toleration-keys", f.SpotTolerationKeys,
		"Comma-separated taint keys for Spot tasks.")
	fs.StringVar(&f.SpotPriorityClass, "spot-priority-class", f.SpotPriorityClass,
		"Kueue WorkloadPriorityClass for Spot tasks.")
	fs.StringVar(&f.GuaranteedPriorityClass, "guaranteed-priority-class", f.GuaranteedPriorityClass,
		"Kueue WorkloadPriorityClass for Guaranteed tasks.")
	fs.Float64Var(&f.SharedMemoryRatio, "shared-memory-ratio", f.SharedMemoryRatio,
		"Fraction of memory limit mounted as /dev/shm.")
	fs.StringVar(&f.WorkerServiceAccount, "worker-service-account", f.WorkerServiceAccount,
		"Default ServiceAccount for worker pods.")
	fs.BoolVar(&f.AllowCustomServiceAccount, "allow-custom-service-account", f.AllowCustomServiceAccount,
		"Allow TrainTasks to specify custom spec.serviceAccountName.")
	fs.StringVar(&f.DefaultQueueName, "default-queue-name", f.DefaultQueueName,
		"Default Kueue LocalQueue when label is unset.")
	fs.BoolVar(&f.EnforceDefaultQueue, "enforce-default-queue", f.EnforceDefaultQueue,
		"Reject kueue.x-k8s.io/queue-name=none opt-out when --default-queue-name is set.")
	fs.BoolVar(&f.AllowHostNetwork, "allow-host-network", f.AllowHostNetwork,
		"Allow hostNetwork when RDMA mode is HostNetwork.")
	fs.BoolVar(&f.AllowRDMAIPCLock, "allow-rdma-ipc-lock", f.AllowRDMAIPCLock,
		"Add IPC_LOCK capability to RDMA worker containers (disable when PSA baseline enforces node RLIMIT_MEMLOCK).")
	fs.BoolVar(&f.AllowPreflightInitDevices, "allow-preflight-init-devices", f.AllowPreflightInitDevices,
		"Allow preflight initContainer to request GPU/RDMA devices "+
			"(disable to run hardware preflight inside the main container).")
	fs.BoolVar(&f.StrictWorkerSecurity, "strict-worker-security", f.StrictWorkerSecurity,
		"Drop all capabilities (keeping IPC_LOCK for RDMA when allowed) and disallow privilege escalation.")
	fs.BoolVar(&f.EnableTaskNetworkPolicy, "enable-task-network-policy", f.EnableTaskNetworkPolicy,
		"Create per-TrainTask NetworkPolicy isolating ingress and blocking metadata egress.")
	fs.StringVar(&f.ExposedPortIngressNamespaces, "exposed-port-ingress-namespaces", f.ExposedPortIngressNamespaces,
		"Comma-separated additional namespaces allowed to reach exposed task service ports.")
	fs.StringVar(&f.PassthroughLabelPrefixes, "passthrough-label-prefixes", f.PassthroughLabelPrefixes,
		"Comma-separated non-Kueue label key prefixes propagated to rendered child objects.")
	fs.StringVar(&f.AllowedModelNamespaces, "allowed-model-namespaces", f.AllowedModelNamespaces,
		"Comma-separated namespaces permitted for cross-namespace model catalog mounts.")
	fs.StringVar(&f.RDMAResourceName, "rdma-resource-name", f.RDMAResourceName, "Default RDMA extended resource name.")
	fs.IntVar(&f.RDMAPerWorker, "rdma-per-worker", f.RDMAPerWorker, "Default RDMA devices requested per worker.")
	fs.StringVar(&f.DatasetCSIDriver, "dataset-csi-driver", f.DatasetCSIDriver,
		"CSI driver name used when rendering spec.datasetMounts[].uri volumes (empty disables CSI URI mounts).")
	fs.StringVar(&f.AllowedDatasetURISchemes, "allowed-dataset-uri-schemes", f.AllowedDatasetURISchemes,
		"Comma-separated URI schemes permitted in spec.datasetMounts[].uri.")
	fs.IntVar(&f.DefaultMasterPort, "default-master-port", f.DefaultMasterPort, "Default rendezvous port for MASTER_PORT.")
	fs.Int64Var(&f.DefaultCheckpointGraceSeconds, "default-checkpoint-grace-seconds", f.DefaultCheckpointGraceSeconds,
		"Default terminationGracePeriodSeconds when checkpoint is set.")
	fs.IntVar(&f.DefaultTTLSeconds, "default-ttl-seconds-after-finished", f.DefaultTTLSeconds,
		"Default seconds after completion before round resources are cleaned up (-1 disables).")
	fs.IntVar(&f.DeleteFinishedTasksAfterSeconds, "delete-finished-tasks-after-seconds", f.DeleteFinishedTasksAfterSeconds,
		"Optional seconds after completion before terminal TrainTask CRs are garbage collected (-1 disables).")
	fs.BoolVar(&f.CompactWorkerStatus, "compact-worker-status", f.CompactWorkerStatus,
		"Omit healthy Ready workers from status.workers[] while keeping full counts in status.workerSummary.")
	fs.StringVar(&f.ExecutionBackend, "execution-backend", f.ExecutionBackend,
		"Workload execution backend: trainer (Kubeflow Trainer v2, default) or jobset (standalone native JobSet).")
	fs.StringVar(&f.UnhealthyNodeConditions, "unhealthy-node-conditions", f.UnhealthyNodeConditions,
		"Comma-separated NodeConditions marking a node unhealthy (e.g. 'GPUXidError,GPUHealthy=False').")
	fs.StringVar(&f.UnhealthyNodeTaints, "unhealthy-node-taints", f.UnhealthyNodeTaints,
		"Comma-separated Node taint keys or key=value pairs marking a node unhealthy.")
	fs.BoolVar(&f.EnableNodeReporting, "enable-node-reporting", f.EnableNodeReporting,
		"Enable optional external nodehealth.scclabs.dev NodeReport submission.")
	fs.BoolVar(&f.EnableWorkspaceIntegration, "enable-workspace-integration", f.EnableWorkspaceIntegration,
		"Enable optional external workspace.scclabs.dev InstanceType resolution and watch.")
	fs.BoolVar(&f.EnableModelHubIntegration, "enable-modelhub-integration", f.EnableModelHubIntegration,
		"Enable optional external modelhub.scclabs.dev ModelCache resolution and watch.")
	fs.StringVar(&f.PrometheusURL, "prometheus-url", f.PrometheusURL,
		"Optional Prometheus/VictoriaMetrics HTTP base URL for batch GPU utilization idle detection.")
	fs.StringVar(&f.GPUUtilMetric, "gpu-util-metric", f.GPUUtilMetric,
		"Prometheus metric name queried for GPU/NPU utilization idle detection (default DCGM_FI_DEV_GPU_UTIL).")
	fs.StringVar(&f.PrometheusCAFile, "prometheus-ca-file", f.PrometheusCAFile,
		"Optional PEM CA bundle file for --prometheus-url.")
	fs.StringVar(&f.PrometheusBearerTokenFile, "prometheus-bearer-token-file", f.PrometheusBearerTokenFile,
		"Optional bearer token file for --prometheus-url (auto-reloads on rotation).")
	fs.BoolVar(&f.EnablePerTaskMetrics, "enable-per-task-metrics", f.EnablePerTaskMetrics,
		"Expose per-task metered gauges (disabled by default to keep Prometheus cardinality O(namespaces)).")
	fs.StringVar(&f.WatchNamespaces, "watch-namespaces", f.WatchNamespaces,
		"Optional comma-separated namespace list restricting informer watches for unitized deployments.")
	fs.IntVar(&f.ShardCount, "shard-count", f.ShardCount,
		"Total number of horizontal controller shards (1 disables sharding).")
	fs.IntVar(&f.ShardID, "shard-id", f.ShardID, "Zero-based shard index owned by this replica when --shard-count > 1.")
	fs.StringVar(&f.ShardLabelSelector, "shard-label-selector", f.ShardLabelSelector,
		"Optional label selector (e.g. 'training.scclabs.dev/shard=0') applied to TrainTask caches.")
	fs.BoolVar(&f.EnableWebhook, "enable-webhook", f.EnableWebhook,
		"Serve TrainTask admission webhook.")
	fs.Float64Var(&f.KubeAPIQPS, "kube-api-qps", f.KubeAPIQPS, "QPS limit for Kubernetes API client calls.")
	fs.IntVar(&f.KubeAPIBurst, "kube-api-burst", f.KubeAPIBurst, "Burst limit for Kubernetes API client calls.")
	fs.IntVar(&f.ConcurrentTrainTaskReconciles, "concurrent-traintask-reconciles", f.ConcurrentTrainTaskReconciles,
		"Maximum concurrent reconciles for TrainTask.")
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
