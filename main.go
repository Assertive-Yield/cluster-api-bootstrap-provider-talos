// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	cgrecord "k8s.io/client-go/tools/record"
	"k8s.io/component-base/logs"
	logsv1 "k8s.io/component-base/logs/api/v1"
	"k8s.io/klog/v2"
	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	runtimecatalog "sigs.k8s.io/cluster-api/exp/runtime/catalog"
	runtimeserver "sigs.k8s.io/cluster-api/exp/runtime/server"
	"sigs.k8s.io/cluster-api/feature"
	"sigs.k8s.io/cluster-api/util/flags"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	bootstrapv1alpha3 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
	"github.com/siderolabs/cluster-api-bootstrap-provider-talos/controllers"
	// +kubebuilder:scaffold:imports
)

var (
	setupLog = ctrl.Log.WithName("setup")

	healthAddr           string
	enableLeaderElection bool
	webhookPort          int
	watchFilterValue     string
	webhookCertDir       string
	enableInPlaceUpdates           bool
	inPlaceUpdatesPort             int
	inPlaceApplyModeStr            string
	maxConcurrentInPlaceApplies    int
	managerOptions                 = flags.ManagerOptions{}
	logOptions                     = logs.NewOptions()
)

func InitFlags(fs *pflag.FlagSet) {
	logsv1.AddFlags(logOptions, fs)

	fs.BoolVar(&enableLeaderElection, "enable-leader-election", false,
		"Enable leader election for controller manager. Enabling this will ensure there is only one active controller manager.")

	fs.IntVar(&webhookPort, "webhook-port", 9443,
		"Webhook Server port, disabled by default. When enabled, the manager will only work as webhook server, no reconcilers are installed.")

	fs.StringVar(&webhookCertDir, "webhook-cert-dir", "/tmp/k8s-webhook-server/serving-certs/",
		"Webhook cert dir, only used when webhook-port is specified.")

	fs.StringVar(&watchFilterValue, "watch-filter", "",
		fmt.Sprintf("Label value that the controller watches to reconcile cluster-api objects. Label key is always %s. If unspecified, the controller watches for all cluster-api objects.", capiv1.WatchLabel))

	fs.StringVar(&healthAddr, "health-addr", ":9440",
		"The address the health endpoint binds to.")

	fs.BoolVar(&enableInPlaceUpdates, "enable-in-place-updates", false,
		"Serve the CAPI in-place update runtime extension (CanUpdateMachineSet/UpdateMachine) for TalosConfig-bootstrapped machines. Requires the InPlaceUpdates feature gate on CAPI core.")

	fs.IntVar(&inPlaceUpdatesPort, "in-place-updates-port", 9445,
		"Port for the in-place update runtime extension server. Serves with the webhook certificates.")

	fs.StringVar(&inPlaceApplyModeStr, "in-place-apply-mode", "auto",
		"Talos ApplyConfiguration mode for in-place updates: auto (reboot only if required), no-reboot, reboot, staged. Also used by the TalosConfig UpdateInProgress controller path.")

	fs.IntVar(&maxConcurrentInPlaceApplies, "max-concurrent-in-place-applies", 1,
		"Maximum number of concurrent Talos ApplyConfiguration operations for in-place updates (UpdateMachine hook + TalosConfig UpdateInProgress path). Default 1 serializes fleet-wide applies.")

	flags.AddManagerOptions(fs, &managerOptions)

	feature.MutableGates.AddFlag(fs)
}

func main() {
	InitFlags(pflag.CommandLine)
	pflag.CommandLine.AddGoFlagSet(flag.CommandLine)
	pflag.Parse()

	if err := logsv1.ValidateAndApply(logOptions, nil); err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	// klog.Background will automatically use the right logger.
	ctrl.SetLogger(klog.Background())

	applyMode, err := controllers.ParseInPlaceApplyMode(inPlaceApplyModeStr)
	if err != nil {
		setupLog.Error(err, "invalid --in-place-apply-mode")
		os.Exit(1)
	}

	controllers.SetInPlaceApplyMode(applyMode)
	controllers.SetMaxConcurrentInPlaceApplies(maxConcurrentInPlaceApplies)
	setupLog.Info("in-place apply mode", "mode", applyMode.String(), "maxConcurrentApplies", controllers.MaxConcurrentInPlaceApplies())

	// Machine and cluster operations can create enough events to trigger the event recorder spam filter
	// Setting the burst size higher ensures all events will be recorded and submitted to the API
	broadcaster := cgrecord.NewBroadcasterWithCorrelatorOptions(cgrecord.CorrelatorOptions{
		BurstSize: 100,
	})

	tlsOptions, metricOpts, err := flags.GetManagerOptions(managerOptions)
	if err != nil {
		setupLog.Error(err, "unable to get manager options")
		os.Exit(1)
	}

	req, _ := labels.NewRequirement(clusterv1.ClusterNameLabel, selection.Exists, nil)
	clusterSecretCacheSelector := labels.NewSelector().Add(*req)

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "controller-leader-election-cabpt",
		Metrics:                *metricOpts,
		EventBroadcaster:       broadcaster,
		HealthProbeBindAddress: healthAddr,
		Cache: cache.Options{
			ByObject: map[client.Object]cache.ByObject{
				// Note: Only Secrets with the cluster name label are cached.
				// The default client of the manager won't use the cache for secrets at all (see Client.Cache.DisableFor).
				// The cached secrets will only be used by the secretCachingClient we create below.
				&corev1.Secret{}: {
					Label: clusterSecretCacheSelector,
				},
			},
		},
		Client: client.Options{
			Cache: &client.CacheOptions{
				DisableFor: []client.Object{
					&corev1.ConfigMap{},
					&corev1.Secret{},
				},
			},
		},
		WebhookServer: webhook.NewServer(
			webhook.Options{
				Port:    webhookPort,
				CertDir: webhookCertDir,
				TLSOpts: tlsOptions,
			},
		),
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	ctx := ctrl.SetupSignalHandler()

	setupReconcilers(ctx, mgr)
	setupWebhooks(mgr)
	setupChecks(mgr)

	if enableInPlaceUpdates {
		setupInPlaceUpdateExtension(mgr)
	}

	// +kubebuilder:scaffold:builder

	setupLog.Info("starting manager")
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

func setupReconcilers(ctx context.Context, mgr manager.Manager) {
	if err := (&controllers.TalosConfigReconciler{
		Client:           mgr.GetClient(),
		Log:              ctrl.Log.WithName("controllers").WithName("TalosConfig"),
		Scheme:           mgr.GetScheme(),
		WatchFilterValue: watchFilterValue,
	}).SetupWithManager(ctx, mgr, controller.Options{MaxConcurrentReconciles: 10}); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "TalosConfig")
		os.Exit(1)
	}

	// Mutable TalosConfigTemplate → propagate Spec into machine TalosConfigs
	// (day-2 config without rolling Machines).
	if err := (&controllers.TalosConfigTemplateReconciler{
		Client:           mgr.GetClient(),
		Log:              ctrl.Log.WithName("controllers").WithName("TalosConfigTemplate"),
		Scheme:           mgr.GetScheme(),
		WatchFilterValue: watchFilterValue,
	}).SetupWithManager(ctx, mgr, controller.Options{MaxConcurrentReconciles: 5}); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "TalosConfigTemplate")
		os.Exit(1)
	}
}

func setupWebhooks(mgr manager.Manager) {
	if err := (&bootstrapv1alpha3.TalosConfigTemplate{}).SetupWebhookWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create webhook", "webhook", "TalosConfigTemplate")
		os.Exit(1)
	}
	if err := (&bootstrapv1alpha3.TalosConfig{}).SetupWebhookWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create webhook", "webhook", "TalosConfig")
		os.Exit(1)
	}
}

// setupInPlaceUpdateExtension serves the CAPI runtime SDK hooks for in-place
// updates. CanUpdateMachine (KCP-only) is intentionally not registered: no
// Talos cluster uses KCP, and not claiming it keeps the safe rolling-update
// fallback.
func setupInPlaceUpdateExtension(mgr manager.Manager) {
	catalog := runtimecatalog.New()
	if err := runtimehooksv1.AddToCatalog(catalog); err != nil {
		setupLog.Error(err, "unable to add runtime hooks to catalog")
		os.Exit(1)
	}

	extensionServer, err := runtimeserver.New(runtimeserver.Options{
		Catalog: catalog,
		Port:    inPlaceUpdatesPort,
		CertDir: webhookCertDir,
	})
	if err != nil {
		setupLog.Error(err, "unable to create in-place update extension server")
		os.Exit(1)
	}

	handler := controllers.NewInPlaceUpdateHandler(mgr.GetClient(), ctrl.Log.WithName("in-place-update"))

	timeout := int32(30)
	failurePolicy := runtimehooksv1.FailurePolicyFail

	for _, h := range []runtimeserver.ExtensionHandler{
		{
			Hook:           runtimehooksv1.CanUpdateMachineSet,
			Name:           "talos-can-update-machine-set",
			HandlerFunc:    handler.CanUpdateMachineSet,
			TimeoutSeconds: &timeout,
			FailurePolicy:  &failurePolicy,
		},
		{
			Hook:           runtimehooksv1.UpdateMachine,
			Name:           "talos-update-machine",
			HandlerFunc:    handler.UpdateMachine,
			TimeoutSeconds: &timeout,
			FailurePolicy:  &failurePolicy,
		},
	} {
		if err := extensionServer.AddExtensionHandler(h); err != nil {
			setupLog.Error(err, "unable to register extension handler", "handler", h.Name)
			os.Exit(1)
		}
	}

	if err := mgr.Add(extensionServer); err != nil {
		setupLog.Error(err, "unable to add extension server to manager")
		os.Exit(1)
	}
}

func setupChecks(mgr ctrl.Manager) {
	if err := mgr.AddReadyzCheck("webhook", mgr.GetWebhookServer().StartedChecker()); err != nil {
		setupLog.Error(err, "unable to create ready check")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("webhook", mgr.GetWebhookServer().StartedChecker()); err != nil {
		setupLog.Error(err, "unable to create health check")
		os.Exit(1)
	}
}
