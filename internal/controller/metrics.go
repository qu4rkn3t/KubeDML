package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	jobPhaseGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "kubedml",
		Subsystem: "trainingjob",
		Name:      "phase_total",
		Help:      "Number of TrainingJobs currently in each phase.",
	}, []string{"phase", "namespace"})

	reconcileErrorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "kubedml",
		Subsystem: "trainingjob",
		Name:      "reconcile_errors_total",
		Help:      "Total reconciliation errors by error category.",
	}, []string{"reason"})

	reconcileDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "kubedml",
		Subsystem: "trainingjob",
		Name:      "reconcile_duration_seconds",
		Help:      "Histogram of reconciliation latencies.",
		Buckets:   prometheus.ExponentialBuckets(0.01, 2, 12),
	}, []string{"phase"})

	podRestartTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "kubedml",
		Subsystem: "trainingjob",
		Name:      "pod_restarts_total",
		Help:      "Total pod restarts initiated by the controller.",
	}, []string{"namespace", "job", "replica_type"})
)

func init() {
	metrics.Registry.MustRegister(
		jobPhaseGauge,
		reconcileErrorsTotal,
		reconcileDuration,
		podRestartTotal,
	)
}

func recordPhaseTransition(namespace, phase string) {
	jobPhaseGauge.WithLabelValues(phase, namespace).Inc()
}

func recordReconcileError(reason string) {
	reconcileErrorsTotal.WithLabelValues(reason).Inc()
}

func recordPodRestart(namespace, job, replicaType string) {
	podRestartTotal.WithLabelValues(namespace, job, replicaType).Inc()
}
