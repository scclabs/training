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
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"strings"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	modelhubadapter "github.com/scclabs/trainjob/internal/adapters/modelhub"
	nodehealthadapter "github.com/scclabs/trainjob/internal/adapters/nodehealth"
	workspaceadapter "github.com/scclabs/trainjob/internal/adapters/workspace"
	"github.com/scclabs/trainjob/internal/controller"
	"github.com/scclabs/trainjob/internal/core"
	"github.com/scclabs/trainjob/internal/metrics"
	"github.com/scclabs/trainjob/internal/render"
	webhookv1alpha1 "github.com/scclabs/trainjob/internal/webhook/v1alpha1"
	"github.com/scclabs/trainjob/pkg/naming"
	"github.com/scclabs/trainjob/pkg/validation"
	// +kubebuilder:scaffold:imports
)

const lastAppliedConfigAnnotation = "kubectl.kubernetes.io/last-applied-configuration"

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(trainjobv1alpha1.AddToScheme(scheme))
	utilruntime.Must(trainerv1alpha1.AddToScheme(scheme))
	utilruntime.Must(jobsetv1alpha2.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

type managerFlags struct {
	metricsAddr                   string
	metricsCertPath               string
	metricsCertName               string
	metricsCertKey                string
	webhookCertPath               string
	webhookCertName               string
	webhookCertKey                string
	webhookPort                   int
	enableLeaderElection          bool
	probeAddr                     string
	secureMetrics                 bool
	enableHTTP2                   bool
	gpuLabel                      string
	gpuResourceName               string
	gpuTolerationKeys             string
	spotTolerationKeys            string
	spotPriorityClass             string
	guaranteedPriorityClass       string
	sharedMemoryRatio             float64
	workerServiceAccount          string
	allowCustomServiceAccount     bool
	defaultQueueName              string
	enforceDefaultQueue           bool
	allowHostNetwork              bool
	strictWorkerSecurity          bool
	enableTaskNetworkPolicy       bool
	exposedPortIngressNamespaces  string
	passthroughLabelPrefixes      string
	allowedModelNamespaces        string
	rdmaResourceName              string
	rdmaPerWorker                 int
	datasetCSIDriver              string
	allowedDatasetURISchemes      string
	defaultMasterPort             int
	defaultCheckpointGraceSeconds int64
	defaultTTLSeconds             int
	compactWorkerStatus           bool
	unhealthyNodeConditions       string
	unhealthyNodeTaints           string
	enableNodeReporting           bool
	enableWorkspaceIntegration    bool
	enableModelHubIntegration     bool
	prometheusURL                 string
	prometheusCAFile              string
	prometheusBearerTokenFile     string
	enablePerTaskMetrics          bool
	watchNamespaces               string
	shardCount                    int
	shardID                       int
	shardLabelSelector            string
	enableWebhook                 bool
	kubeAPIQPS                    float64
	kubeAPIBurst                  int
	concurrentTrainTaskReconciles int
	concurrentGroupReconciles     int
	groupCreateQPS                float64
}

func bindFlags(fs *flag.FlagSet) *managerFlags {
	f := &managerFlags{}
	fs.StringVar(&f.metricsAddr, "metrics-bind-address", "0",
		"The address the metrics endpoint binds to (:8443 HTTPS, :8080 HTTP, or 0 to disable).")
	fs.StringVar(&f.probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	fs.BoolVar(&f.enableLeaderElection, "leader-elect", false, "Enable leader election for controller manager.")
	fs.BoolVar(&f.secureMetrics, "metrics-secure", true, "Serve the metrics endpoint securely via HTTPS.")
	fs.StringVar(&f.webhookCertPath, "webhook-cert-path", "", "Directory containing the webhook TLS certificate.")
	fs.StringVar(&f.webhookCertName, "webhook-cert-name", "tls.crt", "Webhook TLS certificate file name.")
	fs.StringVar(&f.webhookCertKey, "webhook-cert-key", "tls.key", "Webhook TLS key file name.")
	fs.IntVar(&f.webhookPort, "webhook-port", 9443, "Port the webhook server listens on (-1 to disable).")
	fs.StringVar(&f.metricsCertPath, "metrics-cert-path", "", "Directory containing the metrics TLS certificate.")
	fs.StringVar(&f.metricsCertName, "metrics-cert-name", "tls.crt", "Metrics TLS certificate file name.")
	fs.StringVar(&f.metricsCertKey, "metrics-cert-key", "tls.key", "Metrics TLS key file name.")
	fs.BoolVar(&f.enableHTTP2, "enable-http2", false, "Enable HTTP/2 for the metrics and webhook servers.")
	fs.StringVar(&f.gpuLabel, "gpu-node-label", render.GPULabel, "Node label carrying the GPU model.")
	fs.StringVar(&f.gpuResourceName, "gpu-resource-name", string(render.GPUKey), "Default GPU extended resource name.")
	fs.StringVar(&f.gpuTolerationKeys, "gpu-toleration-keys", "nvidia.com/gpu", "Comma-separated GPU taint keys.")
	fs.StringVar(&f.spotTolerationKeys, "spot-toleration-keys", "", "Comma-separated taint keys for Spot tasks.")
	fs.StringVar(&f.spotPriorityClass, "spot-priority-class", "", "Kueue WorkloadPriorityClass for Spot tasks.")
	fs.StringVar(&f.guaranteedPriorityClass, "guaranteed-priority-class", "",
		"Kueue WorkloadPriorityClass for Guaranteed tasks.")
	fs.Float64Var(&f.sharedMemoryRatio, "shared-memory-ratio", 0.5, "Fraction of memory limit mounted as /dev/shm.")
	fs.StringVar(&f.workerServiceAccount, "worker-service-account", "", "Default ServiceAccount for worker pods.")
	fs.BoolVar(&f.allowCustomServiceAccount, "allow-custom-service-account", false,
		"Allow TrainTasks to specify custom spec.serviceAccountName.")
	fs.StringVar(&f.defaultQueueName, "default-queue-name", "", "Default Kueue LocalQueue when label is unset.")
	fs.BoolVar(&f.enforceDefaultQueue, "enforce-default-queue", false,
		"Reject kueue.x-k8s.io/queue-name=none opt-out when --default-queue-name is set.")
	fs.BoolVar(&f.allowHostNetwork, "allow-host-network", true, "Allow hostNetwork when RDMA mode is HostNetwork.")
	fs.BoolVar(&f.strictWorkerSecurity, "strict-worker-security", true,
		"Drop all capabilities (keeping IPC_LOCK for RDMA) and disallow privilege escalation.")
	fs.BoolVar(&f.enableTaskNetworkPolicy, "enable-task-network-policy", false,
		"Create per-TrainTask NetworkPolicy isolating ingress and blocking metadata egress.")
	fs.StringVar(&f.exposedPortIngressNamespaces, "exposed-port-ingress-namespaces", "",
		"Comma-separated additional namespaces allowed to reach exposed task service ports.")
	fs.StringVar(&f.passthroughLabelPrefixes, "passthrough-label-prefixes", "",
		"Comma-separated non-Kueue label key prefixes propagated to rendered child objects.")
	fs.StringVar(&f.allowedModelNamespaces, "allowed-model-namespaces", "",
		"Comma-separated namespaces permitted for cross-namespace model catalog mounts.")
	fs.StringVar(&f.rdmaResourceName, "rdma-resource-name", string(render.RDMAKey), "Default RDMA extended resource name.")
	fs.IntVar(&f.rdmaPerWorker, "rdma-per-worker", 1, "Default RDMA devices requested per worker.")
	fs.StringVar(&f.datasetCSIDriver, "dataset-csi-driver", "",
		"CSI driver name used when rendering spec.datasetMounts[].uri volumes (empty disables CSI URI mounts).")
	fs.StringVar(&f.allowedDatasetURISchemes, "allowed-dataset-uri-schemes",
		strings.Join(naming.DefaultAllowedDatasetSchemes, ","),
		"Comma-separated URI schemes permitted in spec.datasetMounts[].uri.")
	fs.IntVar(&f.defaultMasterPort, "default-master-port", 29500, "Default rendezvous port for MASTER_PORT.")
	fs.Int64Var(&f.defaultCheckpointGraceSeconds, "default-checkpoint-grace-seconds",
		render.DefaultCheckpointGraceSeconds, "Default terminationGracePeriodSeconds when checkpoint is set.")
	fs.IntVar(&f.defaultTTLSeconds, "default-ttl-seconds-after-finished", -1,
		"Default seconds after completion before round resources are cleaned up (-1 disables).")
	fs.BoolVar(&f.compactWorkerStatus, "compact-worker-status", false,
		"Omit healthy Ready workers from status.workers[] while keeping full counts in status.workerSummary.")
	fs.StringVar(&f.unhealthyNodeConditions, "unhealthy-node-conditions", "",
		"Comma-separated NodeConditions marking a node unhealthy (e.g. 'GPUXidError,GPUHealthy=False').")
	fs.StringVar(&f.unhealthyNodeTaints, "unhealthy-node-taints", "",
		"Comma-separated Node taint keys or key=value pairs marking a node unhealthy.")
	fs.BoolVar(&f.enableNodeReporting, "enable-node-reporting", false,
		"Enable optional external nodehealth.scclabs.dev NodeReport submission.")
	fs.BoolVar(&f.enableWorkspaceIntegration, "enable-workspace-integration", false,
		"Enable optional external workspace.scclabs.dev InstanceType resolution and watch.")
	fs.BoolVar(&f.enableModelHubIntegration, "enable-modelhub-integration", false,
		"Enable optional external modelhub.scclabs.dev ModelCache resolution and watch.")
	fs.StringVar(&f.prometheusURL, "prometheus-url", "",
		"Optional Prometheus/VictoriaMetrics HTTP base URL for batch DCGM_FI_DEV_GPU_UTIL idle detection.")
	fs.StringVar(&f.prometheusCAFile, "prometheus-ca-file", "", "Optional PEM CA bundle file for --prometheus-url.")
	fs.StringVar(&f.prometheusBearerTokenFile, "prometheus-bearer-token-file", "",
		"Optional bearer token file for --prometheus-url.")
	fs.BoolVar(&f.enablePerTaskMetrics, "enable-per-task-metrics", false,
		"Expose per-task metered gauges (disabled by default to keep Prometheus cardinality O(namespaces)).")
	fs.StringVar(&f.watchNamespaces, "watch-namespaces", "",
		"Optional comma-separated namespace list restricting informer watches for unitized deployments.")
	fs.IntVar(&f.shardCount, "shard-count", 1, "Total number of horizontal controller shards (1 disables sharding).")
	fs.IntVar(&f.shardID, "shard-id", 0, "Zero-based shard index owned by this replica when --shard-count > 1.")
	fs.StringVar(&f.shardLabelSelector, "shard-label-selector", "",
		"Optional label selector (e.g. 'trainjob.scclabs.dev/shard=0') applied to TrainTask/TrainTaskGroup caches.")
	fs.BoolVar(&f.enableWebhook, "enable-webhook", true, "Serve TrainTask and TrainTaskGroup admission webhooks.")
	fs.Float64Var(&f.kubeAPIQPS, "kube-api-qps", 50, "QPS limit for Kubernetes API client calls.")
	fs.IntVar(&f.kubeAPIBurst, "kube-api-burst", 100, "Burst limit for Kubernetes API client calls.")
	fs.IntVar(&f.concurrentTrainTaskReconciles, "concurrent-traintask-reconciles", 16,
		"Maximum concurrent reconciles for TrainTask.")
	fs.IntVar(&f.concurrentGroupReconciles, "concurrent-group-reconciles", 4,
		"Maximum concurrent reconciles for TrainTaskGroup.")
	fs.Float64Var(&f.groupCreateQPS, "group-create-qps", 20,
		"Maximum child TrainTask creations per second per TrainTaskGroup reconciler (0 disables limit).")
	return f
}

// nolint:gocyclo
func main() {
	f := bindFlags(flag.CommandLine)
	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if f.shardCount < 1 || f.shardID < 0 || f.shardID >= f.shardCount {
		setupLog.Error(fmt.Errorf("invalid shard configuration"), "Invalid shard flags",
			"shardCount", f.shardCount, "shardID", f.shardID)
		os.Exit(1)
	}
	if err := controller.ValidatePrometheusURL(f.prometheusURL); err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "prometheus-url")
		os.Exit(1)
	}

	var tlsOpts []func(*tls.Config)
	if !f.enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			setupLog.Info("Disabling HTTP/2")
			c.NextProtos = []string{"http/1.1"}
		})
	}

	var webhookServer webhook.Server
	if f.enableWebhook && f.webhookPort >= 0 {
		webhookServerOptions := webhook.Options{TLSOpts: tlsOpts, Port: f.webhookPort}
		if len(f.webhookCertPath) > 0 {
			webhookServerOptions.CertDir = f.webhookCertPath
			webhookServerOptions.CertName = f.webhookCertName
			webhookServerOptions.KeyName = f.webhookCertKey
		}
		webhookServer = webhook.NewServer(webhookServerOptions)
	}

	metricsServerOptions := metricsserver.Options{
		BindAddress:   f.metricsAddr,
		SecureServing: f.secureMetrics,
		TLSOpts:       tlsOpts,
	}
	if f.secureMetrics {
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	if len(f.metricsCertPath) > 0 {
		metricsServerOptions.CertDir = f.metricsCertPath
		metricsServerOptions.CertName = f.metricsCertName
		metricsServerOptions.KeyName = f.metricsCertKey
	}

	cacheOpts, err := buildManagerCacheOptions(splitList(f.watchNamespaces), strings.TrimSpace(f.shardLabelSelector))
	if err != nil {
		setupLog.Error(err, "Invalid cache configuration")
		os.Exit(1)
	}

	restCfg := ctrl.GetConfigOrDie()
	if f.kubeAPIQPS > 0 {
		restCfg.QPS = float32(f.kubeAPIQPS)
	}
	if f.kubeAPIBurst > 0 {
		restCfg.Burst = f.kubeAPIBurst
	}

	leaderID := "trainjob.scclabs.dev"
	if f.shardCount > 1 {
		leaderID = fmt.Sprintf("trainjob.scclabs.dev-shard-%d", f.shardID)
	}

	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsServerOptions,
		WebhookServer:                 webhookServer,
		HealthProbeBindAddress:        f.probeAddr,
		LeaderElection:                f.enableLeaderElection,
		LeaderElectionID:              leaderID,
		LeaderElectionReleaseOnCancel: true,
		Cache:                         cacheOpts,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	enforceQueue := f.enforceDefaultQueue && f.defaultQueueName != "" && f.defaultQueueName != render.NoQueue
	metricsStore := metrics.NewStore(!f.enablePerTaskMetrics)
	if f.shardCount > 1 {
		metricsStore.ShardFilter = func(ns, name string) bool {
			return controller.OwnsShard(ns, name, f.shardCount, f.shardID)
		}
	}
	metrics.RegisterWithCollector(metricsStore)

	taskInformer, infErr := mgr.GetCache().GetInformer(context.Background(), &trainjobv1alpha1.TrainTask{})
	if infErr != nil {
		setupLog.Error(infErr, "Failed to get TrainTask informer for incremental metrics store")
		os.Exit(1)
	}
	if _, err := taskInformer.AddEventHandler(metricsStore.EventHandler()); err != nil {
		setupLog.Error(err, "Failed to attach metrics store handler to TrainTask informer")
		os.Exit(1)
	}

	var defaultTTLPtr *int32
	if f.defaultTTLSeconds >= 0 {
		v := int32(f.defaultTTLSeconds)
		defaultTTLPtr = &v
	}

	unhealthyConditionRules, err := controller.ParseNodeConditionRules(splitList(f.unhealthyNodeConditions))
	if err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "unhealthy-node-conditions")
		os.Exit(1)
	}
	unhealthyTaintRules, err := controller.ParseNodeTaintRules(splitList(f.unhealthyNodeTaints))
	if err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "unhealthy-node-taints")
		os.Exit(1)
	}

	// Enable Protobuf wire format on built-in Kubernetes clientset to reduce CPU & allocations.
	kubeCfg := *mgr.GetConfig()
	kubeCfg.ContentType = "application/vnd.kubernetes.protobuf"
	kubeClient, err := kubernetes.NewForConfig(&kubeCfg)
	if err != nil {
		setupLog.Error(err, "Failed to create kubernetes clientset")
		os.Exit(1)
	}

	var gpuReader controller.GPUUtilizationReader
	if strings.TrimSpace(f.prometheusURL) != "" {
		gpuReader = &controller.PrometheusGPUReader{
			BaseURL:         strings.TrimSpace(f.prometheusURL),
			CAFile:          strings.TrimSpace(f.prometheusCAFile),
			BearerTokenFile: strings.TrimSpace(f.prometheusBearerTokenFile),
		}
	}

	telemetryCh := make(chan event.GenericEvent, 1024)
	prober := &controller.TelemetryProber{
		Client:     mgr.GetClient(),
		LogReader:  &controller.KubeLogTimestampReader{Client: kubeClient},
		GPUReader:  gpuReader,
		Events:     telemetryCh,
		ShardCount: f.shardCount,
		ShardID:    f.shardID,
	}
	if err := mgr.Add(prober); err != nil {
		setupLog.Error(err, "Failed to register telemetry prober")
		os.Exit(1)
	}

	// Wire optional external ecosystem adapters ONLY when explicitly enabled.
	var flavorResolver core.FlavorResolver
	if f.enableWorkspaceIntegration {
		flavorResolver = &workspaceadapter.Resolver{Client: mgr.GetClient()}
	}
	var modelResolver core.ModelMountResolver
	if f.enableModelHubIntegration {
		modelResolver = &modelhubadapter.Resolver{
			Client:            mgr.GetClient(),
			AllowedNamespaces: splitList(f.allowedModelNamespaces),
		}
	}
	var faultSink core.FaultSink = core.NoopFaultSink{}
	if f.enableNodeReporting {
		faultSink = &nodehealthadapter.Sink{Client: mgr.GetClient()}
	}

	passthroughPrefixes := splitList(f.passthroughLabelPrefixes)
	allowedSchemes := splitList(f.allowedDatasetURISchemes)
	datasetCSI := strings.TrimSpace(f.datasetCSIDriver)

	if err := (&controller.TrainTaskReconciler{
		Client:                         mgr.GetClient(),
		Scheme:                         mgr.GetScheme(),
		GPULabel:                       f.gpuLabel,
		GPUResourceName:                f.gpuResourceName,
		GPUTolerationKeys:              splitList(f.gpuTolerationKeys),
		SpotTolerationKeys:             splitList(f.spotTolerationKeys),
		SpotPriorityClass:              strings.TrimSpace(f.spotPriorityClass),
		GuaranteedPriorityClass:        strings.TrimSpace(f.guaranteedPriorityClass),
		SharedMemoryRatio:              f.sharedMemoryRatio,
		ServiceAccountName:             f.workerServiceAccount,
		AllowCustomServiceAccount:      f.allowCustomServiceAccount,
		RDMAResourceName:               f.rdmaResourceName,
		RDMAPerWorker:                  int32(f.rdmaPerWorker),
		DatasetCSIDriver:               datasetCSI,
		AllowedDatasetSchemes:          allowedSchemes,
		DefaultMasterPort:              int32(f.defaultMasterPort),
		DefaultCheckpointGraceSeconds:  f.defaultCheckpointGraceSeconds,
		DefaultQueueName:               f.defaultQueueName,
		EnforceDefaultQueue:            enforceQueue,
		DisallowHostNetwork:            !f.allowHostNetwork,
		RelaxedWorkerSecurity:          !f.strictWorkerSecurity,
		EnableTaskNetworkPolicy:        f.enableTaskNetworkPolicy,
		ExposedPortIngressNamespaces:   splitList(f.exposedPortIngressNamespaces),
		PassthroughLabelPrefixes:       passthroughPrefixes,
		DefaultTTLSecondsAfterFinished: defaultTTLPtr,
		CompactWorkerStatus:            f.compactWorkerStatus,
		UnhealthyNodeConditions:        unhealthyConditionRules,
		UnhealthyNodeTaints:            unhealthyTaintRules,
		FlavorResolver:                 flavorResolver,
		ModelMountResolver:             modelResolver,
		FaultSink:                      faultSink,
		ShardCount:                     f.shardCount,
		ShardID:                        f.shardID,
		TelemetryProber:                prober,
		TelemetryEvents:                telemetryCh,
		MaxConcurrentReconciles:        f.concurrentTrainTaskReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "traintask")
		os.Exit(1)
	}

	valOpts := validation.Options{
		EnforceDefaultQueue:       enforceQueue,
		AllowCustomServiceAccount: f.allowCustomServiceAccount,
		AllowedDatasetSchemes:     allowedSchemes,
		RequireDatasetCSIDriver:   true,
		DatasetCSIDriver:          datasetCSI,
	}

	if err := (&controller.TrainTaskGroupReconciler{
		Client:                   mgr.GetClient(),
		Scheme:                   mgr.GetScheme(),
		PassthroughLabelPrefixes: passthroughPrefixes,
		ValidationOptions:        valOpts,
		MaxConcurrentReconciles:  f.concurrentGroupReconciles,
		ShardCount:               f.shardCount,
		ShardID:                  f.shardID,
		GroupCreateQPS:           f.groupCreateQPS,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "traintaskgroup")
		os.Exit(1)
	}

	if f.enableWebhook {
		if err := webhookv1alpha1.SetupTrainTaskWebhookWithValidator(mgr, &webhookv1alpha1.TrainTaskWebhook{
			EnforceDefaultQueue:       enforceQueue,
			AllowCustomServiceAccount: f.allowCustomServiceAccount,
			AllowedDatasetSchemes:     allowedSchemes,
			RequireDatasetCSIDriver:   true,
			DatasetCSIDriver:          datasetCSI,
		}); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "TrainTask")
			os.Exit(1)
		}
		if err := webhookv1alpha1.SetupTrainTaskGroupWebhookWithValidator(mgr, &webhookv1alpha1.TrainTaskGroupWebhook{
			EnforceDefaultQueue:       enforceQueue,
			AllowCustomServiceAccount: f.allowCustomServiceAccount,
			AllowedDatasetSchemes:     allowedSchemes,
			RequireDatasetCSIDriver:   true,
			DatasetCSIDriver:          datasetCSI,
		}); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "TrainTaskGroup")
			os.Exit(1)
		}
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager", "gpuLabel", f.gpuLabel, "webhook", f.enableWebhook,
		"shardCount", f.shardCount, "shardID", f.shardID)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

func managerCacheOptions() cache.Options {
	opts, _ := buildManagerCacheOptions(nil, "")
	return opts
}

func buildManagerCacheOptions(watchNamespaces []string, shardSelectorRaw string) (cache.Options, error) {
	managedSel := labels.SelectorFromSet(labels.Set{render.ManagedByLabel: render.ManagedByValue})
	byObj := map[client.Object]cache.ByObject{
		&corev1.Pod{}: {
			Label:     managedSel,
			Transform: transformPod,
		},
		&corev1.Service{}: {
			Label:     managedSel,
			Transform: transformService,
		},
		&networkingv1.NetworkPolicy{}: {
			Label:     managedSel,
			Transform: transformNetworkPolicy,
		},
		&corev1.Node{}: {
			Transform: transformNode,
		},
		&batchv1.Job{}: {
			Label:     managedSel,
			Transform: transformJob,
		},
		&jobsetv1alpha2.JobSet{}: {
			Label:     managedSel,
			Transform: transformJobSet,
		},
		&trainerv1alpha1.TrainingRuntime{}: {
			Label:     managedSel,
			Transform: transformTrainingRuntime,
		},
		&trainerv1alpha1.TrainJob{}: {
			Label:     managedSel,
			Transform: transformTrainJob,
		},
	}

	if shardSelectorRaw != "" {
		sel, err := labels.Parse(shardSelectorRaw)
		if err != nil {
			return cache.Options{}, fmt.Errorf("parse --shard-label-selector: %w", err)
		}
		byObj[&trainjobv1alpha1.TrainTask{}] = cache.ByObject{Label: sel}
		byObj[&trainjobv1alpha1.TrainTaskGroup{}] = cache.ByObject{Label: sel}
	}

	opts := cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject:         byObj,
	}
	if len(watchNamespaces) > 0 {
		nsMap := make(map[string]cache.Config, len(watchNamespaces))
		for _, ns := range watchNamespaces {
			nsMap[ns] = cache.Config{}
		}
		opts.DefaultNamespaces = nsMap
	}
	return opts, nil
}

func stripReadOnlyMetadata(obj any) (any, error) {
	if acc, err := meta.Accessor(obj); err == nil {
		acc.SetManagedFields(nil)
		if anns := acc.GetAnnotations(); len(anns) > 0 {
			delete(anns, lastAppliedConfigAnnotation)
			if len(anns) == 0 {
				acc.SetAnnotations(nil)
			}
		}
	}
	return obj, nil
}

func transformNode(obj any) (any, error) {
	n, ok := obj.(*corev1.Node)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	n.ManagedFields = nil
	n.Annotations = nil
	n.Labels = nil
	n.Spec = corev1.NodeSpec{Taints: n.Spec.Taints}
	n.Status = corev1.NodeStatus{Conditions: n.Status.Conditions}
	return n, nil
}

func transformPod(obj any) (any, error) {
	p, ok := obj.(*corev1.Pod)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	p.ManagedFields = nil
	keepAnns := make(map[string]string, 2)
	if idx, exists := p.Annotations["batch.kubernetes.io/job-completion-index"]; exists {
		keepAnns["batch.kubernetes.io/job-completion-index"] = idx
	}
	if dh, exists := p.Annotations[render.DebugHoldAnnotation]; exists {
		keepAnns[render.DebugHoldAnnotation] = dh
	}
	if len(keepAnns) > 0 {
		p.Annotations = keepAnns
	} else {
		p.Annotations = nil
	}
	p.Spec = corev1.PodSpec{NodeName: p.Spec.NodeName}
	for i := range p.Status.ContainerStatuses {
		p.Status.ContainerStatuses[i].LastTerminationState = corev1.ContainerState{}
	}
	for i := range p.Status.InitContainerStatuses {
		p.Status.InitContainerStatuses[i].LastTerminationState = corev1.ContainerState{}
	}
	p.Status = corev1.PodStatus{
		Phase:                 p.Status.Phase,
		Reason:                p.Status.Reason,
		StartTime:             p.Status.StartTime,
		Conditions:            p.Status.Conditions,
		ContainerStatuses:     p.Status.ContainerStatuses,
		InitContainerStatuses: p.Status.InitContainerStatuses,
	}
	return p, nil
}

func transformService(obj any) (any, error) {
	s, ok := obj.(*corev1.Service)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	s.ManagedFields = nil
	s.Annotations = nil
	s.Spec = corev1.ServiceSpec{
		Type:     s.Spec.Type,
		Selector: s.Spec.Selector,
		Ports:    s.Spec.Ports,
	}
	s.Status = corev1.ServiceStatus{}
	return s, nil
}

func transformNetworkPolicy(obj any) (any, error) {
	np, ok := obj.(*networkingv1.NetworkPolicy)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	np.ManagedFields = nil
	np.Annotations = nil
	return np, nil
}

func transformJob(obj any) (any, error) {
	j, ok := obj.(*batchv1.Job)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	j.ManagedFields = nil
	j.Annotations = nil
	j.Spec = batchv1.JobSpec{}
	j.Status = batchv1.JobStatus{}
	return j, nil
}

func transformJobSet(obj any) (any, error) {
	js, ok := obj.(*jobsetv1alpha2.JobSet)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	js.ManagedFields = nil
	js.Annotations = nil
	js.Spec = jobsetv1alpha2.JobSetSpec{}
	js.Status = jobsetv1alpha2.JobSetStatus{}
	return js, nil
}

func transformTrainingRuntime(obj any) (any, error) {
	rt, ok := obj.(*trainerv1alpha1.TrainingRuntime)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	rt.ManagedFields = nil
	rt.Annotations = nil
	rt.Spec = trainerv1alpha1.TrainingRuntimeSpec{}
	return rt, nil
}

func transformTrainJob(obj any) (any, error) {
	tj, ok := obj.(*trainerv1alpha1.TrainJob)
	if !ok {
		return stripReadOnlyMetadata(obj)
	}
	tj.ManagedFields = nil
	tj.Annotations = nil
	tj.Spec = trainerv1alpha1.TrainJobSpec{Suspend: tj.Spec.Suspend}
	tj.Status = trainerv1alpha1.TrainJobStatus{Conditions: tj.Status.Conditions}
	return tj, nil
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
