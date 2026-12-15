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

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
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
	"github.com/scclabs/trainjob/pkg/validation"
	// +kubebuilder:scaffold:imports
)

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
	f := bindFlags(flag.CommandLine)
	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if err := applyConfigFile(flag.CommandLine, f); err != nil {
		setupLog.Error(err, "Failed to load manager config")
		os.Exit(1)
	}
	if f.ShardCount < 1 || f.ShardID < 0 || f.ShardID >= f.ShardCount {
		setupLog.Error(fmt.Errorf("invalid shard configuration"), "Invalid shard flags",
			"shardCount", f.ShardCount, "shardID", f.ShardID)
		os.Exit(1)
	}
	if err := controller.ValidatePrometheusURL(f.PrometheusURL); err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "prometheus-url")
		os.Exit(1)
	}
	if err := controller.ValidateGPUUtilMetric(f.GPUUtilMetric); err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "gpu-util-metric")
		os.Exit(1)
	}
	if err := controller.ValidateExecutionBackend(f.ExecutionBackend); err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "execution-backend")
		os.Exit(1)
	}

	var tlsOpts []func(*tls.Config)
	if !f.EnableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			setupLog.Info("Disabling HTTP/2")
			c.NextProtos = []string{"http/1.1"}
		})
	}

	var webhookServer webhook.Server
	if f.EnableWebhook && f.WebhookPort >= 0 {
		webhookServerOptions := webhook.Options{TLSOpts: tlsOpts, Port: f.WebhookPort}
		if len(f.WebhookCertPath) > 0 {
			webhookServerOptions.CertDir = f.WebhookCertPath
			webhookServerOptions.CertName = f.WebhookCertName
			webhookServerOptions.KeyName = f.WebhookCertKey
		}
		webhookServer = webhook.NewServer(webhookServerOptions)
	}

	metricsServerOptions := metricsserver.Options{
		BindAddress:   f.MetricsAddr,
		SecureServing: f.SecureMetrics,
		TLSOpts:       tlsOpts,
	}
	if f.SecureMetrics {
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	if len(f.MetricsCertPath) > 0 {
		metricsServerOptions.CertDir = f.MetricsCertPath
		metricsServerOptions.CertName = f.MetricsCertName
		metricsServerOptions.KeyName = f.MetricsCertKey
	}

	cacheOpts, err := buildManagerCacheOptions(splitList(f.WatchNamespaces), strings.TrimSpace(f.ShardLabelSelector))
	if err != nil {
		setupLog.Error(err, "Invalid cache configuration")
		os.Exit(1)
	}

	restCfg := ctrl.GetConfigOrDie()
	if f.KubeAPIQPS > 0 {
		restCfg.QPS = float32(f.KubeAPIQPS)
	}
	if f.KubeAPIBurst > 0 {
		restCfg.Burst = f.KubeAPIBurst
	}

	leaderID := "trainjob.scclabs.dev"
	if f.ShardCount > 1 {
		leaderID = fmt.Sprintf("trainjob.scclabs.dev-shard-%d", f.ShardID)
	}

	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsServerOptions,
		WebhookServer:                 webhookServer,
		HealthProbeBindAddress:        f.ProbeAddr,
		LeaderElection:                f.EnableLeaderElection,
		LeaderElectionID:              leaderID,
		LeaderElectionReleaseOnCancel: true,
		Cache:                         cacheOpts,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	enforceQueue := f.EnforceDefaultQueue && f.DefaultQueueName != "" && f.DefaultQueueName != render.NoQueue
	metricsStore := metrics.NewStore(!f.EnablePerTaskMetrics)
	if f.ShardCount > 1 {
		metricsStore.ShardFilter = func(ns, name string) bool {
			return controller.OwnsShard(ns, name, f.ShardCount, f.ShardID)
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
	if f.DefaultTTLSeconds >= 0 {
		v := int32(f.DefaultTTLSeconds)
		defaultTTLPtr = &v
	}
	var deleteFinishedPtr *int32
	if f.DeleteFinishedTasksAfterSeconds >= 0 {
		v := int32(f.DeleteFinishedTasksAfterSeconds)
		deleteFinishedPtr = &v
	}

	unhealthyConditionRules, err := controller.ParseNodeConditionRules(splitList(f.UnhealthyNodeConditions))
	if err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "unhealthy-node-conditions")
		os.Exit(1)
	}
	unhealthyTaintRules, err := controller.ParseNodeTaintRules(splitList(f.UnhealthyNodeTaints))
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
	if strings.TrimSpace(f.PrometheusURL) != "" {
		gpuReader = &controller.PrometheusGPUReader{
			BaseURL:         strings.TrimSpace(f.PrometheusURL),
			MetricName:      strings.TrimSpace(f.GPUUtilMetric),
			CAFile:          strings.TrimSpace(f.PrometheusCAFile),
			BearerTokenFile: strings.TrimSpace(f.PrometheusBearerTokenFile),
		}
	}

	telemetryCh := make(chan event.GenericEvent, 1024)
	prober := &controller.TelemetryProber{
		Client:     mgr.GetClient(),
		LogReader:  &controller.KubeLogTimestampReader{Client: kubeClient},
		GPUReader:  gpuReader,
		Events:     telemetryCh,
		ShardCount: f.ShardCount,
		ShardID:    f.ShardID,
	}
	if err := mgr.Add(prober); err != nil {
		setupLog.Error(err, "Failed to register telemetry prober")
		os.Exit(1)
	}

	// Wire optional external ecosystem adapters ONLY when explicitly enabled.
	var flavorResolver core.FlavorResolver
	if f.EnableWorkspaceIntegration {
		flavorResolver = &workspaceadapter.Resolver{Client: mgr.GetClient()}
	}
	var modelResolver core.ModelMountResolver
	if f.EnableModelHubIntegration {
		modelResolver = &modelhubadapter.Resolver{
			Client:            mgr.GetClient(),
			AllowedNamespaces: splitList(f.AllowedModelNamespaces),
		}
	}
	var faultSink core.FaultSink = core.NoopFaultSink{}
	if f.EnableNodeReporting {
		faultSink = &nodehealthadapter.Sink{Client: mgr.GetClient()}
	}

	passthroughPrefixes := splitList(f.PassthroughLabelPrefixes)
	allowedSchemes := splitList(f.AllowedDatasetURISchemes)
	datasetCSI := strings.TrimSpace(f.DatasetCSIDriver)

	if err := (&controller.TrainTaskReconciler{
		Client:                          mgr.GetClient(),
		APIReader:                       mgr.GetAPIReader(),
		Scheme:                          mgr.GetScheme(),
		GPULabel:                        f.GPULabel,
		GPUResourceName:                 f.GPUResourceName,
		GPUTolerationKeys:               splitList(f.GPUTolerationKeys),
		SpotTolerationKeys:              splitList(f.SpotTolerationKeys),
		SpotPriorityClass:               strings.TrimSpace(f.SpotPriorityClass),
		GuaranteedPriorityClass:         strings.TrimSpace(f.GuaranteedPriorityClass),
		SharedMemoryRatio:               f.SharedMemoryRatio,
		ServiceAccountName:              f.WorkerServiceAccount,
		AllowCustomServiceAccount:       f.AllowCustomServiceAccount,
		DefaultQueueName:                f.DefaultQueueName,
		EnforceDefaultQueue:             enforceQueue,
		RDMAResourceName:                f.RDMAResourceName,
		RDMAPerWorker:                   int32(f.RDMAPerWorker),
		DatasetCSIDriver:                datasetCSI,
		DefaultMasterPort:               int32(f.DefaultMasterPort),
		DefaultCheckpointGraceSeconds:   f.DefaultCheckpointGraceSeconds,
		DisallowHostNetwork:             !f.AllowHostNetwork,
		RelaxedWorkerSecurity:           !f.StrictWorkerSecurity,
		PassthroughLabelPrefixes:        passthroughPrefixes,
		ExposedPortIngressNamespaces:    splitList(f.ExposedPortIngressNamespaces),
		AllowedDatasetSchemes:           allowedSchemes,
		EnableTaskNetworkPolicy:         f.EnableTaskNetworkPolicy,
		DefaultTTLSecondsAfterFinished:  defaultTTLPtr,
		DeleteFinishedTasksAfterSeconds: deleteFinishedPtr,
		CompactWorkerStatus:             f.CompactWorkerStatus,
		ExecutionBackend:                strings.TrimSpace(f.ExecutionBackend),
		UnhealthyNodeConditions:         unhealthyConditionRules,
		UnhealthyNodeTaints:             unhealthyTaintRules,
		FlavorResolver:                  flavorResolver,
		ModelMountResolver:              modelResolver,
		FaultSink:                       faultSink,
		ShardCount:                      f.ShardCount,
		ShardID:                         f.ShardID,
		TelemetryProber:                 prober,
		TelemetryEvents:                 telemetryCh,
		MaxConcurrentReconciles:         f.ConcurrentTrainTaskReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "traintask")
		os.Exit(1)
	}

	valOpts := validation.Options{
		EnforceDefaultQueue:       enforceQueue,
		AllowCustomServiceAccount: f.AllowCustomServiceAccount,
		AllowedDatasetSchemes:     allowedSchemes,
		RequireDatasetCSIDriver:   true,
		DatasetCSIDriver:          datasetCSI,
	}

	if err := (&controller.TrainTaskGroupReconciler{
		Client:                   mgr.GetClient(),
		Scheme:                   mgr.GetScheme(),
		PassthroughLabelPrefixes: passthroughPrefixes,
		ValidationOptions:        valOpts,
		MaxConcurrentReconciles:  f.ConcurrentGroupReconciles,
		ShardCount:               f.ShardCount,
		ShardID:                  f.ShardID,
		GroupCreateQPS:           f.GroupCreateQPS,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "traintaskgroup")
		os.Exit(1)
	}

	if f.EnableWebhook {
		if err := webhookv1alpha1.SetupTrainTaskWebhookWithValidator(mgr, &webhookv1alpha1.TrainTaskWebhook{
			EnforceDefaultQueue:       enforceQueue,
			AllowCustomServiceAccount: f.AllowCustomServiceAccount,
			AllowedDatasetSchemes:     allowedSchemes,
			RequireDatasetCSIDriver:   true,
			DatasetCSIDriver:          datasetCSI,
		}); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "TrainTask")
			os.Exit(1)
		}
		if err := webhookv1alpha1.SetupTrainTaskGroupWebhookWithValidator(mgr, &webhookv1alpha1.TrainTaskGroupWebhook{
			EnforceDefaultQueue:       enforceQueue,
			AllowCustomServiceAccount: f.AllowCustomServiceAccount,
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

	setupLog.Info("Starting manager", "gpuLabel", f.GPULabel, "webhook", f.EnableWebhook,
		"executionBackend", f.ExecutionBackend, "shardCount", f.ShardCount, "shardID", f.ShardID)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
