package main

import (
	"flag"
	"log/slog"
	"os"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	trainingv1alpha1 "github.com/kubedml/kubedml/api/v1alpha1"
	"github.com/kubedml/kubedml/internal/controller"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(trainingv1alpha1.AddToScheme(scheme))
}

func main() {
	var (
		metricsAddr             string
		probeAddr               string
		webhookPort             int
		enableLeaderElection    bool
		leaderElectionID        string
		leaderElectionNamespace string
		maxConcurrentReconciles int
		logLevel                string
	)

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "Address for the metrics endpoint.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Address for health probes.")
	flag.IntVar(&webhookPort, "webhook-port", 9443, "Port for the webhook server.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true, "Enable leader election for HA deployments.")
	flag.StringVar(&leaderElectionID, "leader-election-id", "kubedml-leader", "Lease name for leader election.")
	flag.StringVar(&leaderElectionNamespace, "leader-election-namespace", "kubedml-system", "Namespace for the leader election lease.")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", 10, "Maximum concurrent reconcile loops.")
	flag.StringVar(&logLevel, "log-level", "info", "Log verbosity: debug, info, warn, error.")
	flag.Parse()

	logger := buildLogger(logLevel)
	ctrl.SetLogger(logger)

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress: metricsAddr,
		},
		WebhookServer: webhook.NewServer(webhook.Options{
			Port: webhookPort,
		}),
		HealthProbeBindAddress:  probeAddr,
		LeaderElection:          enableLeaderElection,
		LeaderElectionID:        leaderElectionID,
		LeaderElectionNamespace: leaderElectionNamespace,
	})
	if err != nil {
		logger.Error(err, "unable to create manager")
		os.Exit(1)
	}

	if err = controller.NewTrainingJobReconciler(mgr, maxConcurrentReconciles); err != nil {
		logger.Error(err, "unable to create TrainingJob controller")
		os.Exit(1)
	}

	if err = (&trainingv1alpha1.TrainingJob{}).SetupWebhookWithManager(mgr); err != nil {
		logger.Error(err, "unable to register TrainingJob webhook")
		os.Exit(1)
	}

	if err = mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		logger.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err = mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		logger.Error(err, "unable to set up readiness check")
		os.Exit(1)
	}

	logger.Info("starting manager")
	if err = mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		logger.Error(err, "problem running manager")
		os.Exit(1)
	}
}

func buildLogger(level string) logr.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return logr.FromSlogHandler(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}
