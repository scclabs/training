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
	"os"
	"strings"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/controller"
	"github.com/scclabs/trainjob/internal/metrics"
	"github.com/scclabs/trainjob/internal/render"
	webhookv1alpha1 "github.com/scclabs/trainjob/internal/webhook/v1alpha1"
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

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var webhookPort int
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var gpuLabel string
	var gpuResourceName string
	var gpuTolerationKeys string
	var spotTolerationKeys string
	var spotPriorityClass string
	var guaranteedPriorityClass string
	var sharedMemoryRatio float64
	var workerServiceAccount string
	var allowCustomServiceAccount bool
	var defaultQueueName string
	var enforceDefaultQueue bool
	var allowHostNetwork bool
	var strictWorkerSecurity bool
	var enableTaskNetworkPolicy bool
	var passthroughLabelPrefixes string
	var allowedModelNamespaces string
	var rdmaResourceName string
	var rdmaPerWorker int
	var datasetCSIDriver string
	var defaultMasterPort int
	var defaultCheckpointGraceSeconds int64
	var defaultTTLSeconds int
	var unhealthyNodeConditions string
	var unhealthyNodeTaints string
	var enableNodeReporting bool
	var enableWorkspaceIntegration bool
	var enableModelHubIntegration bool
	var prometheusURL string
	var enablePerTaskMetrics bool
	var shardCount int
	var shardID int
	var enableWebhook bool
	var kubeAPIQPS float64
	var kubeAPIBurst int
	var concurrentTrainTaskReconciles int
	var concurrentGroupReconciles int
	var tlsOpts []func(*tls.Config)

	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.IntVar(&webhookPort, "webhook-port", 9443, "Port the webhook server listens on. Set -1 to disable.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	flag.StringVar(&gpuLabel, "gpu-node-label", "nvidia.com/gpu.product",
		"Node label that carries the GPU type; used for worker node selection.")
	flag.StringVar(&gpuResourceName, "gpu-resource-name", string(render.GPUKey),
		"Extended resource name requested for GPUs when not overridden by InstanceType.")
	flag.StringVar(&gpuTolerationKeys, "gpu-toleration-keys", "nvidia.com/gpu",
		"Comma-separated taint keys tolerated on GPU nodes.")
	flag.StringVar(&spotTolerationKeys, "spot-toleration-keys", "",
		"Comma-separated taint keys additionally tolerated by Spot TrainTasks.")
	flag.StringVar(&spotPriorityClass, "spot-priority-class", "",
		"Kueue WorkloadPriorityClass applied to queued Spot TrainTasks when unset by users.")
	flag.StringVar(&guaranteedPriorityClass, "guaranteed-priority-class", "",
		"Kueue WorkloadPriorityClass applied to queued Guaranteed TrainTasks when unset by users.")
	flag.Float64Var(&sharedMemoryRatio, "shared-memory-ratio", 0.5,
		"Fraction of a worker's memory limit mounted as /dev/shm.")
	flag.StringVar(&workerServiceAccount, "worker-service-account", "",
		"ServiceAccount name for worker pods; empty keeps the namespace default.")
	flag.BoolVar(&allowCustomServiceAccount, "allow-custom-service-account", false,
		"Allow TrainTasks to specify a custom spec.serviceAccountName.")
	flag.StringVar(&defaultQueueName, "default-queue-name", "",
		"Kueue LocalQueue admitting tasks without kueue.x-k8s.io/queue-name label; empty disables queueing.")
	flag.BoolVar(&enforceDefaultQueue, "enforce-default-queue", false,
		"Disallow kueue.x-k8s.io/queue-name=none opt-out when --default-queue-name is configured.")
	flag.BoolVar(&allowHostNetwork, "allow-host-network", true,
		"Allow worker pods to enable hostNetwork when RDMA mode is HostNetwork.")
	flag.BoolVar(&strictWorkerSecurity, "strict-worker-security", true,
		"Drop all container capabilities (preserving IPC_LOCK for RDMA) and disallow privilege escalation on workers.")
	flag.BoolVar(&enableTaskNetworkPolicy, "enable-task-network-policy", false,
		"Create a per-TrainTask NetworkPolicy restricting worker ingress to peer workers and exposed ports.")
	flag.StringVar(&passthroughLabelPrefixes, "passthrough-label-prefixes", "",
		"Comma-separated non-Kueue label key prefixes propagated to rendered child objects (e.g. 'workspace.scclabs.dev/').")
	flag.StringVar(&allowedModelNamespaces, "allowed-model-namespaces", "",
		"Comma-separated namespaces permitted for cross-namespace ModelCache mounts; empty allows same-namespace only.")
	flag.StringVar(&rdmaResourceName, "rdma-resource-name", string(render.RDMAKey),
		"Extended resource name requested on worker pods when RDMA is enabled.")
	flag.IntVar(&rdmaPerWorker, "rdma-per-worker", 1,
		"Number of RDMA devices requested per worker pod when RDMA is enabled.")
	flag.StringVar(&datasetCSIDriver, "dataset-csi-driver", render.DefaultDatasetCSIDriver,
		"CSI driver name used when rendering spec.datasetMounts[].uri volumes.")
	flag.IntVar(&defaultMasterPort, "default-master-port", 29500,
		"Default rendezvous port injected as MASTER_PORT when spec.masterPort is unset.")
	flag.Int64Var(&defaultCheckpointGraceSeconds, "default-checkpoint-grace-seconds", render.DefaultCheckpointGraceSeconds,
		"Default terminationGracePeriodSeconds when spec.checkpoint is configured.")
	flag.IntVar(&defaultTTLSeconds, "default-ttl-seconds-after-finished", -1,
		"Default seconds after completion before finished round resources are cleaned up; negative disables.")
	flag.StringVar(&unhealthyNodeConditions, "unhealthy-node-conditions", "",
		"Comma-separated NodeConditions marking a node unhealthy (e.g. 'GPUXidError,GPUHealthy=False').")
	flag.StringVar(&unhealthyNodeTaints, "unhealthy-node-taints", "",
		"Comma-separated Node taint keys or key=value pairs marking a node unhealthy (e.g. 'scclabs.dev/node-unhealthy').")
	flag.BoolVar(&enableNodeReporting, "enable-node-reporting", true,
		"Submit Suspected NodeReports to nodehealth.scclabs.dev when grey faults or user node exclusions occur.")
	flag.BoolVar(&enableWorkspaceIntegration, "enable-workspace-integration", true,
		"Enable workspace.scclabs.dev InstanceType resolution and watch.")
	flag.BoolVar(&enableModelHubIntegration, "enable-modelhub-integration", true,
		"Enable modelhub.scclabs.dev ModelCache resolution and watch.")
	flag.StringVar(&prometheusURL, "prometheus-url", "",
		"Optional Prometheus/VictoriaMetrics HTTP base URL used to query DCGM_FI_DEV_GPU_UTIL for GPU-idle governance.")
	flag.BoolVar(&enablePerTaskMetrics, "enable-per-task-metrics", true,
		"Expose per-task metered gauges; disable on very large clusters to keep Prometheus cardinality O(namespaces).")
	flag.IntVar(&shardCount, "shard-count", 1,
		"Total number of horizontal controller shards (1 disables sharding).")
	flag.IntVar(&shardID, "shard-id", 0,
		"Zero-based shard index owned by this replica when --shard-count > 1.")
	flag.BoolVar(&enableWebhook, "enable-webhook", true,
		"Serve TrainTask admission validation. Disable when the cluster cannot reach the webhook.")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 50,
		"QPS limit for Kubernetes API client calls.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 100,
		"Burst limit for Kubernetes API client calls.")
	flag.IntVar(&concurrentTrainTaskReconciles, "concurrent-traintask-reconciles", 16,
		"Maximum concurrent reconciles for TrainTask.")
	flag.IntVar(&concurrentGroupReconciles, "concurrent-group-reconciles", 4,
		"Maximum concurrent reconciles for TrainTaskGroup.")
	opts := zap.Options{
		Development: false,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	var webhookServer webhook.Server
	if enableWebhook && webhookPort >= 0 {
		webhookServerOptions := webhook.Options{
			TLSOpts: tlsOpts,
			Port:    webhookPort,
		}
		if len(webhookCertPath) > 0 {
			setupLog.Info("Initializing webhook certificate watcher using provided certificates",
				"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)
			webhookServerOptions.CertDir = webhookCertPath
			webhookServerOptions.CertName = webhookCertName
			webhookServerOptions.KeyName = webhookCertKey
		}
		webhookServer = webhook.NewServer(webhookServerOptions)
	}

	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}
	if secureMetrics {
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)
		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	restCfg := ctrl.GetConfigOrDie()
	if kubeAPIQPS > 0 {
		restCfg.QPS = float32(kubeAPIQPS)
	}
	if kubeAPIBurst > 0 {
		restCfg.Burst = kubeAPIBurst
	}

	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsServerOptions,
		WebhookServer:                 webhookServer,
		HealthProbeBindAddress:        probeAddr,
		LeaderElection:                enableLeaderElection,
		LeaderElectionID:              "trainjob.scclabs.dev",
		LeaderElectionReleaseOnCancel: true,
		Cache:                         managerCacheOptions(),
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	enforceQueue := enforceDefaultQueue && defaultQueueName != "" && defaultQueueName != render.NoQueue
	metricsStore := metrics.NewStore(!enablePerTaskMetrics)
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
	if defaultTTLSeconds >= 0 {
		v := int32(defaultTTLSeconds)
		defaultTTLPtr = &v
	}

	unhealthyConditionRules, err := controller.ParseNodeConditionRules(splitList(unhealthyNodeConditions))
	if err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "unhealthy-node-conditions")
		os.Exit(1)
	}
	unhealthyTaintRules, err := controller.ParseNodeTaintRules(splitList(unhealthyNodeTaints))
	if err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "unhealthy-node-taints")
		os.Exit(1)
	}
	kubeClient, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		setupLog.Error(err, "Failed to create kubernetes clientset")
		os.Exit(1)
	}

	var gpuReader controller.GPUUtilizationReader
	if strings.TrimSpace(prometheusURL) != "" {
		gpuReader = &controller.PrometheusGPUReader{BaseURL: strings.TrimSpace(prometheusURL)}
	}
	passthroughPrefixes := splitList(passthroughLabelPrefixes)

	if err := (&controller.TrainTaskReconciler{
		Client:                         mgr.GetClient(),
		Scheme:                         mgr.GetScheme(),
		GPULabel:                       gpuLabel,
		GPUResourceName:                gpuResourceName,
		GPUTolerationKeys:              splitList(gpuTolerationKeys),
		SpotTolerationKeys:             splitList(spotTolerationKeys),
		SpotPriorityClass:              strings.TrimSpace(spotPriorityClass),
		GuaranteedPriorityClass:        strings.TrimSpace(guaranteedPriorityClass),
		SharedMemoryRatio:              sharedMemoryRatio,
		ServiceAccountName:             workerServiceAccount,
		AllowCustomServiceAccount:      allowCustomServiceAccount,
		RDMAResourceName:               rdmaResourceName,
		RDMAPerWorker:                  int32(rdmaPerWorker),
		DatasetCSIDriver:               strings.TrimSpace(datasetCSIDriver),
		DefaultMasterPort:              int32(defaultMasterPort),
		DefaultCheckpointGraceSeconds:  defaultCheckpointGraceSeconds,
		DefaultQueueName:               defaultQueueName,
		EnforceDefaultQueue:            enforceQueue,
		DisallowHostNetwork:            !allowHostNetwork,
		RelaxedWorkerSecurity:          !strictWorkerSecurity,
		EnableTaskNetworkPolicy:        enableTaskNetworkPolicy,
		PassthroughLabelPrefixes:       passthroughPrefixes,
		AllowedModelNamespaces:         splitList(allowedModelNamespaces),
		DefaultTTLSecondsAfterFinished: defaultTTLPtr,
		UnhealthyNodeConditions:        unhealthyConditionRules,
		UnhealthyNodeTaints:            unhealthyTaintRules,
		DisableNodeReporting:           !enableNodeReporting,
		DisableWorkspaceIntegration:    !enableWorkspaceIntegration,
		DisableModelHubIntegration:     !enableModelHubIntegration,
		ShardCount:                     shardCount,
		ShardID:                        shardID,
		LogTimestampReader:             &controller.KubeLogTimestampReader{Client: kubeClient},
		GPUUtilizationReader:           gpuReader,
		MaxConcurrentReconciles:        concurrentTrainTaskReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "traintask")
		os.Exit(1)
	}
	if err := (&controller.TrainTaskGroupReconciler{
		Client:                   mgr.GetClient(),
		Scheme:                   mgr.GetScheme(),
		PassthroughLabelPrefixes: passthroughPrefixes,
		MaxConcurrentReconciles:  concurrentGroupReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "traintaskgroup")
		os.Exit(1)
	}
	if enableWebhook {
		if err := webhookv1alpha1.SetupTrainTaskWebhookWithValidator(mgr, &webhookv1alpha1.TrainTaskWebhook{
			EnforceDefaultQueue:       enforceQueue,
			AllowCustomServiceAccount: allowCustomServiceAccount,
		}); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "TrainTask")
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

	setupLog.Info("Starting manager", "gpuLabel", gpuLabel, "webhook", enableWebhook)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

func managerCacheOptions() cache.Options {
	managedSel := labels.SelectorFromSet(labels.Set{render.ManagedByLabel: render.ManagedByValue})
	return cache.Options{
		// Only strip ManagedFields globally so read-write CRDs (TrainTask,
		// TrainTaskGroup) preserve last-applied-configuration across Update().
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}: {
				Label:     managedSel,
				Transform: transformPod,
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
		},
	}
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
	if idx, exists := p.Annotations["batch.kubernetes.io/job-completion-index"]; exists {
		p.Annotations = map[string]string{"batch.kubernetes.io/job-completion-index": idx}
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
