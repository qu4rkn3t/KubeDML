// Package controller implements the TrainingJob reconciler.
package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	trainingv1alpha1 "github.com/kubedml/kubedml/api/v1alpha1"
)

// TrainingJobReconciler reconciles TrainingJob objects.
type TrainingJobReconciler struct {
	client.Client
	Scheme         *runtime.Scheme
	Recorder       record.EventRecorder
	PodManager     *PodManager
	ServiceManager *ServiceManager
}

// NewTrainingJobReconciler wires the reconciler's dependencies and registers it with mgr.
func NewTrainingJobReconciler(mgr ctrl.Manager, maxConcurrent int) error {
	r := &TrainingJobReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorderFor("trainingjob-controller"),
	}
	r.PodManager = &PodManager{r: r}
	r.ServiceManager = &ServiceManager{r: r}
	return r.SetupWithManager(mgr, maxConcurrent)
}

// +kubebuilder:rbac:groups=training.kubedml.io,resources=trainingjobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=training.kubedml.io,resources=trainingjobs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=training.kubedml.io,resources=trainingjobs/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

func (r *TrainingJobReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := log.FromContext(ctx)
	start := time.Now()

	job := &trainingv1alpha1.TrainingJob{}
	if err := r.Get(ctx, req.NamespacedName, job); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	phase := string(job.Status.Phase)
	if phase == "" {
		phase = "Pending"
	}
	defer func() {
		reconcileDuration.WithLabelValues(phase).Observe(time.Since(start).Seconds())
	}()

	if !job.DeletionTimestamp.IsZero() {
		return r.handleDeletion(ctx, job)
	}

	if !controllerutil.ContainsFinalizer(job, TrainingJobFinalizer) {
		patch := client.MergeFrom(job.DeepCopy())
		controllerutil.AddFinalizer(job, TrainingJobFinalizer)
		if err := r.Patch(ctx, job, patch); err != nil {
			return ctrl.Result{}, fmt.Errorf("add finalizer: %w", err)
		}
		return ctrl.Result{Requeue: true}, nil
	}

	if isTerminal(job) {
		return r.handleTerminal(ctx, job)
	}

	if result, err := r.checkActiveDeadline(ctx, job); err != nil || result.Requeue || result.RequeueAfter > 0 {
		return result, err
	}

	if err := r.ServiceManager.EnsureHeadlessService(ctx, job); err != nil {
		recordReconcileError("service")
		return ctrl.Result{}, fmt.Errorf("ensure headless service: %w", err)
	}

	if job.Status.ObservedGeneration != job.Generation {
		base := job.DeepCopy()
		job.Status.ObservedGeneration = job.Generation
		job.Status.LastReconcileTime = metav1.Now()
		if err := patchStatus(ctx, r.Client, base, job); err != nil && !apierrors.IsConflict(err) {
			return ctrl.Result{}, err
		}
	}

	log.V(1).Info("reconciling", "phase", job.Status.Phase)

	switch job.Status.Phase {
	case "", trainingv1alpha1.JobPhasePending:
		return r.handlePending(ctx, job)
	case trainingv1alpha1.JobPhaseInitializing:
		return r.handleInitializing(ctx, job)
	case trainingv1alpha1.JobPhaseRunning:
		return r.handleRunning(ctx, job)
	case trainingv1alpha1.JobPhaseSuspended:
		return r.handleSuspended(ctx, job)
	default:
		log.Info("unknown phase; skipping", "phase", job.Status.Phase)
		return ctrl.Result{}, nil
	}
}

func (r *TrainingJobReconciler) checkActiveDeadline(ctx context.Context, job *trainingv1alpha1.TrainingJob) (ctrl.Result, error) {
	deadline := job.Spec.RunPolicy.ActiveDeadlineSeconds
	if deadline == nil || job.Status.StartTime == nil {
		return ctrl.Result{}, nil
	}
	elapsed := time.Since(job.Status.StartTime.Time)
	limit := time.Duration(*deadline) * time.Second
	if elapsed >= limit {
		base := job.DeepCopy()
		return r.failJob(ctx, base, job, "DeadlineExceeded",
			fmt.Sprintf("job exceeded active deadline of %ds", *deadline))
	}
	return ctrl.Result{RequeueAfter: limit - elapsed + time.Second}, nil
}

func (r *TrainingJobReconciler) SetupWithManager(mgr ctrl.Manager, maxConcurrent int) error {
	podPhasePredicate := predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, ok1 := e.ObjectOld.(*corev1.Pod)
			newPod, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 {
				return false
			}
			return oldPod.Status.Phase != newPod.Status.Phase ||
				(oldPod.DeletionTimestamp == nil && newPod.DeletionTimestamp != nil)
		},
		CreateFunc:  func(e event.CreateEvent) bool { return true },
		DeleteFunc:  func(e event.DeleteEvent) bool { return true },
		GenericFunc: func(e event.GenericEvent) bool { return false },
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&trainingv1alpha1.TrainingJob{}).
		Owns(&corev1.Pod{}, builder.WithPredicates(podPhasePredicate)).
		Owns(&corev1.Service{}).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: maxConcurrent,
		}).
		Complete(r)
}

func isTerminal(job *trainingv1alpha1.TrainingJob) bool {
	return job.Status.Phase == trainingv1alpha1.JobPhaseSucceeded ||
		job.Status.Phase == trainingv1alpha1.JobPhaseFailed
}

func isNotFound(err error) bool {
	return apierrors.IsNotFound(err)
}
