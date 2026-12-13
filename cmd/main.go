/*
Copyright 2026 Ricardo Pinto.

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
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/dynamic"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/controller"
	_ "github.com/kanzifucius/xr-rollout-controller/internal/metrics"
	"github.com/kanzifucius/xr-rollout-controller/internal/notify"
	"github.com/kanzifucius/xr-rollout-controller/internal/promoter"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(rolloutsv1alpha1.AddToScheme(scheme))
	controller.RegisterCrossplaneUnstructuredTypes(scheme)
	// +kubebuilder:scaffold:scheme
}

// notificationSecretNamespace is where webhook Secrets are read.
// Hub and remote already pass the release namespace. Local mode uses that
// flag when it is set, then the in-cluster service account namespace.
func notificationSecretNamespace(flag string) string {
	if flag != "" {
		return flag
	}
	return controller.ServiceAccountNamespace()
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var environment string
	var forceOwnership bool
	var metricsAggregateOnly bool
	var enableRollout bool
	var promoterEnabled bool
	var promoterSecretNamespace string
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	flag.StringVar(&environment, "environment", "dev", "Deployment environment name for promotion policy lookup.")
	flag.BoolVar(&forceOwnership, "force-ownership", false, "Force field ownership on server-side apply patches to XRs.")
	flag.BoolVar(&metricsAggregateOnly, "metrics-aggregate-only", false, "Drop per-composition metric labels.")
	flag.BoolVar(&enableRollout, "enable-rollout", true,
		"Run the per-cluster CompositionRollout controller. Ignored when --mode is remote or hub.")
	var mode string
	flag.StringVar(&mode, "mode", controller.ModeLocal,
		"Where CompositionRollout lives: local, remote, or hub. "+
			"local is this cluster. remote appends Start and leaves a controller on every cluster. "+
			"hub keeps the object and status here and patches spoke compositionRevisionRef.")
	flag.BoolVar(&promoterEnabled, "promoter", false,
		"Append Start on the next cluster after the previous one completes a revision.")
	flag.StringVar(&promoterSecretNamespace, "promoter-secret-namespace", "",
		"Namespace of the kubeconfig Secrets. Helm passes the release namespace.")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("disabling http/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Create watchers for metrics and webhooks certificates
	var metricsCertWatcher, webhookCertWatcher *certwatcher.CertWatcher

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts

	if len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)

		var err error
		webhookCertWatcher, err = certwatcher.New(
			filepath.Join(webhookCertPath, webhookCertName),
			filepath.Join(webhookCertPath, webhookCertKey),
		)
		if err != nil {
			setupLog.Error(err, "Failed to initialize webhook certificate watcher")
			os.Exit(1)
		}

		webhookTLSOpts = append(webhookTLSOpts, func(config *tls.Config) {
			config.GetCertificate = webhookCertWatcher.GetCertificate
		})
	}

	webhookServer := webhook.NewServer(webhook.Options{
		TLSOpts: webhookTLSOpts,
	})

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.20.0/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.20.0/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		var err error
		metricsCertWatcher, err = certwatcher.New(
			filepath.Join(metricsCertPath, metricsCertName),
			filepath.Join(metricsCertPath, metricsCertKey),
		)
		if err != nil {
			setupLog.Error(err, "to initialize metrics certificate watcher", "error", err)
			os.Exit(1)
		}

		metricsServerOptions.TLSOpts = append(metricsServerOptions.TLSOpts, func(config *tls.Config) {
			config.GetCertificate = metricsCertWatcher.GetCertificate
		})
	}

	restConfig := ctrl.GetConfigOrDie()
	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "d254b59a.kanzifucius.io",
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	switch mode {
	case controller.ModeLocal, controller.ModeRemote, controller.ModeHub:
	default:
		setupLog.Error(fmt.Errorf("unknown mode %q", mode), "mode must be local, remote, or hub")
		os.Exit(1)
	}

	switch controller.PlacementFor(enableRollout, mode) {
	case controller.PlacementLocal:
		dyn, err := dynamic.NewForConfig(restConfig)
		if err != nil {
			setupLog.Error(err, "unable to create dynamic client")
			os.Exit(1)
		}
		if err = (&controller.CompositionRolloutReconciler{
			Client:               mgr.GetClient(),
			Scheme:               mgr.GetScheme(),
			Dynamic:              dyn,
			Recorder:             mgr.GetEventRecorderFor("xr-rollout-controller"),
			Environment:          environment,
			ForceOwnership:       forceOwnership,
			MetricsAggregateOnly: metricsAggregateOnly,
			Namespace:            notificationSecretNamespace(promoterSecretNamespace),
			HTTPClient:           notify.NewClient(),
		}).SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "unable to create controller", "controller", "CompositionRollout")
			os.Exit(1)
		}
	case controller.PlacementHub:
		setupLog.Info("mode is hub; CompositionRollout objects stay on this install")
	case controller.PlacementNone:
	default:
		setupLog.Error(fmt.Errorf("unknown rollout placement"), "refusing to start")
		os.Exit(1)
	}

	runHub := mode == controller.ModeHub
	runPromoter := promoterEnabled || mode == controller.ModeRemote || runHub
	if runPromoter || runHub {
		if promoterSecretNamespace == "" {
			setupLog.Error(fmt.Errorf("empty namespace"), "kubeconfig Secret namespace is required")
			os.Exit(1)
		}
		provider := promoter.NewKubeconfigProvider(promoter.KubeconfigOptions{
			Namespace:       promoterSecretNamespace,
			PerSecretClient: runHub,
			ClusterOptions: []cluster.Option{
				func(options *cluster.Options) {
					options.Scheme = scheme
				},
			},
		})
		mcMgr, err := mcmanager.WithMultiCluster(mgr, provider)
		if err != nil {
			setupLog.Error(err, "unable to wrap manager")
			os.Exit(1)
		}
		if err := provider.SetupWithManager(mcMgr); err != nil {
			setupLog.Error(err, "unable to start kubeconfig provider")
			os.Exit(1)
		}
		if runHub {
			inner := &controller.CompositionRolloutReconciler{
				Client:               mgr.GetClient(),
				Scheme:               scheme,
				Recorder:             mgr.GetEventRecorderFor("xr-rollout-controller"),
				ForceOwnership:       forceOwnership,
				MetricsAggregateOnly: metricsAggregateOnly,
				FieldManager:         "xr-rollout-controller",
				Namespace:            promoterSecretNamespace,
				HTTPClient:           notify.NewClient(),
			}
			hub := &controller.RemoteReconciler{
				Inner:     inner,
				Clusters:  provider,
				Hub:       mgr.GetClient(),
				Namespace: promoterSecretNamespace,
			}
			if err := hub.SetupWithManager(mcMgr); err != nil {
				setupLog.Error(err, "unable to create controller", "controller", "CompositionRolloutHub")
				os.Exit(1)
			}
			if err := inner.SetupWithManager(mgr); err != nil {
				setupLog.Error(err, "unable to create controller", "controller", "CompositionRollout")
				os.Exit(1)
			}
		}
		if runPromoter {
			if err := (&promoter.PromoterReconciler{
				Local:                mgr.GetClient(),
				Provider:             provider,
				Writer:               promoter.NewSSAWriter(),
				MetricsAggregateOnly: metricsAggregateOnly,
				HubRollouts:          runHub,
			}).SetupWithManager(mgr); err != nil {
				setupLog.Error(err, "unable to create controller", "controller", "PromotionPipeline")
				os.Exit(1)
			}
		}
	}
	// +kubebuilder:scaffold:builder

	if metricsCertWatcher != nil {
		setupLog.Info("Adding metrics certificate watcher to manager")
		if err := mgr.Add(metricsCertWatcher); err != nil {
			setupLog.Error(err, "unable to add metrics certificate watcher to manager")
			os.Exit(1)
		}
	}

	if webhookCertWatcher != nil {
		setupLog.Info("Adding webhook certificate watcher to manager")
		if err := mgr.Add(webhookCertWatcher); err != nil {
			setupLog.Error(err, "unable to add webhook certificate watcher to manager")
			os.Exit(1)
		}
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
