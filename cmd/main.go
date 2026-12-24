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
	"regexp"
	"strings"
	"time"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"github.com/prometheus/client_golang/prometheus"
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
	"github.com/scclabs/training/internal/controller"
	"github.com/scclabs/training/internal/enhancer"
	"github.com/scclabs/training/internal/metrics"
	"github.com/scclabs/training/internal/render"
	webhookv1alpha1 "github.com/scclabs/training/internal/webhook/v1alpha1"
	"github.com/scclabs/training/pkg/policy"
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
	renderOpts, enforceQueue, err := buildRenderOptions(f)
	if err != nil {
		setupLog.Error(err, "Invalid render configuration")
		os.Exit(1)
	}

	deniedPriorityClasses := splitList(f.DeniedPriorityClasses)
	allowedRuntimeClasses := splitList(f.AllowedRuntimeClasses)
	allowedSchedulers := splitList(f.AllowedSchedulers)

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

	cacheOpts := buildManagerCacheOptionsWithModes(
		splitList(f.WatchNamespaces),
		renderOpts.EffectiveGPULabels(),
		f.EnableTrainTask,
		f.EnableEnhancer,
	)

	restCfg := ctrl.GetConfigOrDie()
	restCfg.QPS = float32(f.KubeAPIQPS)
	restCfg.Burst = f.KubeAPIBurst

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

	signalCtx := ctrl.SetupSignalHandler()

	if err := setupControllersAndWebhooks(
		signalCtx, mgr, f, renderOpts, enforceQueue,
		unhealthyConditionRules, unhealthyTaintRules, extraFaultPatterns,
		deniedPriorityClasses, allowedRuntimeClasses, allowedSchedulers,
	); err != nil {
		setupLog.Error(err, "Failed to configure controllers or webhooks")
		os.Exit(1)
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

	setupLog.Info("Starting manager", "gpuLabels", f.GPULabels, "webhook", f.EnableWebhook,
		"traintask", f.EnableTrainTask, "enhancer", f.EnableEnhancer)
	if err := mgr.Start(signalCtx); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

func setupControllersAndWebhooks(
	signalCtx context.Context,
	mgr ctrl.Manager,
	f *managerFlags,
	renderOpts render.Options,
	enforceQueue bool,
	unhealthyConditionRules []controller.NodeConditionRule,
	unhealthyTaintRules []controller.NodeTaintRule,
	extraFaultPatterns []*regexp.Regexp,
	deniedPriorityClasses, allowedRuntimeClasses, allowedSchedulers []string,
) error {
	var metricsCollector prometheus.Collector
	if f.EnableTrainTask {
		metricsStore := metrics.NewStore(renderOpts.EffectiveGPUResourceNames()...)
		if f.EnableLeaderElection {
			metricsStore.SetLeader(false)
			go func() {
				select {
				case <-mgr.Elected():
					metricsStore.SetLeader(true)
					<-signalCtx.Done()
					metricsStore.SetLeader(false)
				case <-signalCtx.Done():
				}
			}()
		}
		metricsCollector = metricsStore

		taskInformer, err := mgr.GetCache().GetInformer(context.Background(), &trainingv1alpha1.TrainTask{})
		if err != nil {
			return err
		}
		if _, err := taskInformer.AddEventHandler(metricsStore.EventHandler()); err != nil {
			return err
		}
	}
	metrics.RegisterWithCollector(metricsCollector)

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

	preflightSettle := -time.Second
	if f.PreflightSettleSeconds > 0 {
		preflightSettle = time.Duration(f.PreflightSettleSeconds) * time.Second
	}

	if f.EnableTrainTask {
		if err := (&controller.TrainTaskReconciler{
			Client:                          mgr.GetClient(),
			APIReader:                       mgr.GetAPIReader(),
			Scheme:                          mgr.GetScheme(),
			Options:                         renderOpts,
			RequireNonRoot:                  f.RequireNonRoot,
			DisableAutoSSHSecret:            !f.AutoSSHSecret,
			DeniedPriorityClasses:           deniedPriorityClasses,
			AllowedRuntimeClasses:           allowedRuntimeClasses,
			AllowedSchedulers:               allowedSchedulers,
			DefaultTTLSecondsAfterFinished:  defaultTTLPtr,
			DeleteFinishedTasksAfterSeconds: deleteFinishedPtr,
			UnhealthyNodeConditions:         unhealthyConditionRules,
			UnhealthyNodeTaints:             unhealthyTaintRules,
			ExtraNodeFaultPatterns:          extraFaultPatterns,
			PreflightSettleDuration:         preflightSettle,
			MaxConcurrentReconciles:         f.ConcurrentTrainTaskReconciles,
		}).SetupWithManager(mgr); err != nil {
			return err
		}
	}

	enhancerOpts := enhancer.Options{
		RuntimeImage:                   renderOpts.RuntimeImage,
		AutoSSHSecret:                  f.AutoSSHSecret,
		DisableTrainTaskOwnership:      !f.EnableTrainTask,
		RelaxedWorkerSecurity:          renderOpts.RelaxedWorkerSecurity,
		GPUResourceNames:               renderOpts.EffectiveGPUResourceNames(),
		RDMAResourceName:               renderOpts.RDMAResourceName,
		DefaultPreflight:               f.EnhancerDefaultPreflight,
		DefaultPreflightMinReplicas:    renderOpts.DefaultPreflightMinReplicas,
		DefaultPreflightTimeoutSeconds: renderOpts.DefaultPreflightTimeoutSeconds,
		PreflightSettleDuration:        preflightSettle,
		EnforceGuardrails:              f.EnhancerEnforceGuardrails,
		Guardrails: policy.GuardrailOptions{
			RequireNonRoot:            f.RequireNonRoot,
			AllowHostNetwork:          f.AllowHostNetwork,
			AllowCustomServiceAccount: f.AllowCustomServiceAccount,
			DefaultServiceAccount:     f.WorkerServiceAccount,
			DeniedPriorityClasses:     deniedPriorityClasses,
			AllowedRuntimeClasses:     allowedRuntimeClasses,
			AllowedSchedulers:         allowedSchedulers,
		},
		UnhealthyNodeConditions: unhealthyConditionRules,
		UnhealthyNodeTaints:     unhealthyTaintRules,
		ExtraNodeFaultPatterns:  extraFaultPatterns,
	}

	if f.EnableEnhancer {
		if err := (&enhancer.Reconciler{
			Client:                  mgr.GetClient(),
			Scheme:                  mgr.GetScheme(),
			Options:                 enhancerOpts,
			MaxConcurrentReconciles: f.ConcurrentEnhancerReconciles,
			DisablePodController:    !f.EnhancerPodWebhook,
		}).SetupWithManager(mgr); err != nil {
			return err
		}
	}

	if f.EnableWebhook && f.WebhookPort >= 0 {
		if f.EnableTrainTask {
			if err := webhookv1alpha1.SetupTrainTaskWebhookWithValidator(mgr, &webhookv1alpha1.TrainTaskWebhook{
				DefaultQueueName:            f.DefaultQueueName,
				EnforceDefaultQueue:         enforceQueue,
				AllowCustomServiceAccount:   f.AllowCustomServiceAccount,
				AllowHostNetwork:            f.AllowHostNetwork,
				RequireNonRoot:              f.RequireNonRoot,
				DisableAutoSSHSecret:        !f.AutoSSHSecret,
				RuntimeImageDisabled:        !render.UsesBuiltinRuntime(renderOpts),
				DefaultPreflightMinReplicas: renderOpts.DefaultPreflightMinReplicas,
				DeniedPriorityClasses:       deniedPriorityClasses,
				AllowedRuntimeClasses:       allowedRuntimeClasses,
				AllowedSchedulers:           allowedSchedulers,
				PassthroughLabelPrefixes:    renderOpts.PassthroughLabelPrefixes,
				GPUResourceNames:            renderOpts.EffectiveGPUResourceNames(),
				RDMAResourceName:            renderOpts.RDMAResourceName,
			}); err != nil {
				return err
			}
		}
		if f.EnableEnhancer {
			enhancer.SetupWebhooksWithOptions(mgr, enhancerOpts, f.EnhancerPodWebhook)
		}
	}
	return nil
}
