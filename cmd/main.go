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
	"time"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	nodehealthadapter "github.com/scclabs/training/internal/adapters/nodehealth"
	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/core"
	"github.com/scclabs/training/internal/metrics"
	"github.com/scclabs/training/internal/render"
	webhookv1alpha1 "github.com/scclabs/training/internal/webhook/v1alpha1"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(trainingv1alpha1.AddToScheme(scheme))
	utilruntime.Must(jobsetv1alpha2.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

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

	tlsOpts := []func(*tls.Config){
		func(c *tls.Config) {
			c.MinVersion = tls.VersionTLS12
		},
	}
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

	cacheOpts := buildManagerCacheOptions(splitList(f.WatchNamespaces))

	restCfg := ctrl.GetConfigOrDie()
	if f.KubeAPIQPS > 0 {
		restCfg.QPS = float32(f.KubeAPIQPS)
	}
	if f.KubeAPIBurst > 0 {
		restCfg.Burst = f.KubeAPIBurst
	}

	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsServerOptions,
		WebhookServer:                 webhookServer,
		HealthProbeBindAddress:        f.ProbeAddr,
		LeaderElection:                f.EnableLeaderElection,
		LeaderElectionID:              "training.scclabs.dev",
		LeaderElectionNamespace:       strings.TrimSpace(os.Getenv("POD_NAMESPACE")),
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       new(20 * time.Second),
		Cache:                         cacheOpts,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	enforceQueue := f.EnforceDefaultQueue && f.DefaultQueueName != "" && f.DefaultQueueName != render.NoQueue
	metricsStore := metrics.NewStore()
	metrics.RegisterWithCollector(metricsStore)

	taskInformer, infErr := mgr.GetCache().GetInformer(context.Background(), &trainingv1alpha1.TrainTask{})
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
	extraFaultPatterns, err := controller.ParseNodeFaultPatterns(f.ExtraNodeFaultPatterns)
	if err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "extra-node-fault-patterns")
		os.Exit(1)
	}
	tolerationMap, err := parseResourceTolerationMap(f.TolerationByResource)
	if err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "toleration-by-resource")
		os.Exit(1)
	}

	var faultSink core.FaultSink = core.NoopFaultSink{}
	if f.EnableNodeReporting {
		faultSink = &nodehealthadapter.Sink{Client: mgr.GetClient()}
	}

	gpuResourceNames := splitList(f.GPUResourceNames)
	gpuLabels := splitList(f.GPULabels)
	passthroughPrefixes := splitList(f.PassthroughLabelPrefixes)

	renderOpts := render.Options{
		GPULabels:                     gpuLabels,
		GPUResourceNames:              gpuResourceNames,
		TolerationByResource:          tolerationMap,
		DefaultEnvByResource:          f.DefaultEnvByResource,
		DefaultWorkerCPU:              strings.TrimSpace(f.DefaultWorkerCPU),
		DefaultWorkerMemory:           strings.TrimSpace(f.DefaultWorkerMemory),
		DefaultSchedulerName:          strings.TrimSpace(f.DefaultSchedulerName),
		BootstrapImage:                strings.TrimSpace(f.BootstrapImage),
		SSHDImage:                     strings.TrimSpace(f.SSHDImage),
		SharedMemoryRatio:             f.SharedMemoryRatio,
		ServiceAccountName:            f.WorkerServiceAccount,
		AllowCustomServiceAccount:     f.AllowCustomServiceAccount,
		DefaultQueueName:              f.DefaultQueueName,
		EnforceDefaultQueue:           enforceQueue,
		RDMAResourceName:              strings.TrimSpace(f.RDMAResourceName),
		RDMAPerWorker:                 int32(f.RDMAPerWorker),
		DefaultMasterPort:             int32(f.DefaultMasterPort),
		DefaultCheckpointGraceSeconds: f.DefaultCheckpointGraceSeconds,
		DisallowHostNetwork:           !f.AllowHostNetwork,
		DisallowRDMAIPCLock:           !f.AllowRDMAIPCLock,
		RelaxedWorkerSecurity:         !f.StrictWorkerSecurity,
		PassthroughLabelPrefixes:      passthroughPrefixes,
	}

	if err := (&controller.TrainTaskReconciler{
		Client:                          mgr.GetClient(),
		APIReader:                       mgr.GetAPIReader(),
		Scheme:                          mgr.GetScheme(),
		Options:                         renderOpts,
		DefaultTTLSecondsAfterFinished:  defaultTTLPtr,
		DeleteFinishedTasksAfterSeconds: deleteFinishedPtr,
		UnhealthyNodeConditions:         unhealthyConditionRules,
		UnhealthyNodeTaints:             unhealthyTaintRules,
		ExtraNodeFaultPatterns:          extraFaultPatterns,
		FaultSink:                       faultSink,
		MaxConcurrentReconciles:         f.ConcurrentTrainTaskReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "traintask")
		os.Exit(1)
	}

	if f.EnableWebhook {
		if err := webhookv1alpha1.SetupTrainTaskWebhookWithValidator(mgr, &webhookv1alpha1.TrainTaskWebhook{
			EnforceDefaultQueue:       enforceQueue,
			AllowCustomServiceAccount: f.AllowCustomServiceAccount,
			AllowHostNetwork:          f.AllowHostNetwork,
			GPUResourceNames:          renderOpts.EffectiveGPUResourceNames(),
			RDMAResourceName:          renderOpts.RDMAResourceName,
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
	if webhookServer != nil {
		if err := mgr.AddReadyzCheck("webhook", webhookServer.StartedChecker()); err != nil {
			setupLog.Error(err, "Failed to set up webhook ready check")
			os.Exit(1)
		}
	}

	setupLog.Info("Starting manager", "gpuLabels", f.GPULabels, "webhook", f.EnableWebhook)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
