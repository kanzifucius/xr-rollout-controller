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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/dynamic"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/clusters"
	"github.com/kanzifucius/xr-rollout-controller/internal/compositionrollout"
	_ "github.com/kanzifucius/xr-rollout-controller/internal/metrics"
	"github.com/kanzifucius/xr-rollout-controller/internal/notify"
	"github.com/kanzifucius/xr-rollout-controller/internal/promotion"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(rolloutsv1alpha1.AddToScheme(scheme))
	compositionrollout.RegisterCrossplaneUnstructuredTypes(scheme)
	// +kubebuilder:scaffold:scheme
}

// notificationSecretNamespace is where webhook Secrets are read.
// Hub and remote already pass the release namespace. Local mode uses that
// flag when it is set, then the in-cluster service account namespace.
func notificationSecretNamespace(flag string) string {
	if flag != "" {
		return flag
	}
	return compositionrollout.ServiceAccountNamespace()
}

// configureSecretAccess aligns the manager's Secret client/cache behaviour
// with the chart's least-privilege namespace Roles. Remote and hub modes watch
// kubeconfig Secrets only in secretNamespace; local mode bypasses the informer
// cache for Secrets so webhook auth uses direct namespaced GETs.
func configureSecretAccess(opts *ctrl.Options, watchSecrets bool, secretNamespace string) {
	if watchSecrets {
		if opts.Cache.ByObject == nil {
			opts.Cache.ByObject = map[client.Object]cache.ByObject{}
		}
		opts.Cache.ByObject[&corev1.Secret{}] = cache.ByObject{
			Namespaces: map[string]cache.Config{
				secretNamespace: {},
			},
		}
		return
	}
	if opts.Client.Cache == nil {
		opts.Client.Cache = &client.CacheOptions{}
	}
	opts.Client.Cache.DisableFor = append(opts.Client.Cache.DisableFor, &corev1.Secret{})
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var environment string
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
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics server")
	flag.StringVar(&environment, "environment", "dev", "Deployment environment name for promotion policy lookup.")
	flag.BoolVar(&metricsAggregateOnly, "metrics-aggregate-only", false, "Drop per-composition metric labels.")
	flag.BoolVar(&enableRollout, "enable-rollout", true,
		"Run the per-cluster CompositionRollout controller. Ignored when --mode is remote or hub.")
	var mode string
	flag.StringVar(&mode, "mode", compositionrollout.ModeLocal,
		"Where CompositionRollout lives: local, remote, or hub. "+
			"local is this cluster. remote appends Start and leaves a controller on every cluster. "+
			"hub keeps the object and status here and patches spoke compositionRevisionRef.")
	flag.BoolVar(&promoterEnabled, "promoter", false,
		"Append Start on the next cluster after the previous one completes a revision.")
	flag.StringVar(&promoterSecretNamespace, "promoter-secret-namespace", "",
		"Namespace of the kubeconfig Secrets. Helm passes the release namespace.")
	opts := zap.Options{
		Development: false,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	switch mode {
	case compositionrollout.ModeLocal, compositionrollout.ModeRemote, compositionrollout.ModeHub:
	default:
		setupLog.Error(fmt.Errorf("unknown mode %q", mode), "mode must be local, remote, or hub")
		os.Exit(1)
	}

	runHub := mode == compositionrollout.ModeHub
	runPromoter := promoterEnabled || mode == compositionrollout.ModeRemote || runHub
	if (runPromoter || runHub) && promoterSecretNamespace == "" {
		setupLog.Error(fmt.Errorf("empty namespace"), "kubeconfig Secret namespace is required")
		os.Exit(1)
	}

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

	var metricsCertWatcher *certwatcher.CertWatcher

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

	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		var err error
		metricsCertWatcher, err = certwatcher.New(
			filepath.Join(metricsCertPath, metricsCertName),
			filepath.Join(metricsCertPath, metricsCertKey),
		)
		if err != nil {
			setupLog.Error(err, "failed to initialize metrics certificate watcher")
			os.Exit(1)
		}

		metricsServerOptions.TLSOpts = append(metricsServerOptions.TLSOpts, func(config *tls.Config) {
			config.GetCertificate = metricsCertWatcher.GetCertificate
		})
	}

	mgrOpts := ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "d254b59a.kanzifucius.io",
	}
	configureSecretAccess(&mgrOpts, runPromoter || runHub, promoterSecretNamespace)

	restConfig := ctrl.GetConfigOrDie()
	mgr, err := ctrl.NewManager(restConfig, mgrOpts)
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	switch compositionrollout.PlacementFor(enableRollout, mode) {
	case compositionrollout.PlacementLocal:
		dyn, err := dynamic.NewForConfig(restConfig)
		if err != nil {
			setupLog.Error(err, "unable to create dynamic client")
			os.Exit(1)
		}
		if err = (&compositionrollout.CompositionRolloutReconciler{
			Client:               mgr.GetClient(),
			Scheme:               mgr.GetScheme(),
			Dynamic:              dyn,
			Recorder:             mgr.GetEventRecorderFor("xr-rollout-controller"),
			Environment:          environment,
			MetricsAggregateOnly: metricsAggregateOnly,
			Namespace:            notificationSecretNamespace(promoterSecretNamespace),
			HTTPClient:           notify.NewClient(),
		}).SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "unable to create controller", "controller", "CompositionRollout")
			os.Exit(1)
		}
	case compositionrollout.PlacementHub:
		setupLog.Info("mode is hub; CompositionRollout objects stay on this install")
	case compositionrollout.PlacementNone:
	default:
		setupLog.Error(fmt.Errorf("unknown rollout placement"), "refusing to start")
		os.Exit(1)
	}

	if runPromoter || runHub {
		provider := clusters.NewKubeconfigProvider(clusters.KubeconfigOptions{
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
			inner := &compositionrollout.CompositionRolloutReconciler{
				Client:               mgr.GetClient(),
				Scheme:               scheme,
				Recorder:             mgr.GetEventRecorderFor("xr-rollout-controller"),
				MetricsAggregateOnly: metricsAggregateOnly,
				FieldManager:         "xr-rollout-controller",
				Namespace:            promoterSecretNamespace,
				HTTPClient:           notify.NewClient(),
			}
			hub := &compositionrollout.RemoteReconciler{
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
			if err := (&promotion.PromoterReconciler{
				Local:                mgr.GetClient(),
				Provider:             provider,
				Writer:               promotion.NewSSAWriter(),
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
