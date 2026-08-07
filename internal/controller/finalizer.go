package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	trainingv1alpha1 "github.com/kubedml/kubedml/api/v1alpha1"
)

// handleDeletion executes when a TrainingJob carries a non-zero DeletionTimestamp.
// It removes all owned pods and the headless service before releasing the finalizer.
// Owner-reference-based GC would eventually clean this up too, but explicit deletion
// gives us deterministic ordering and the ability to emit events on completion.
func (r *TrainingJobReconciler) handleDeletion(ctx context.Context, job *trainingv1alpha1.TrainingJob) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(job, TrainingJobFinalizer) {
		return ctrl.Result{}, nil
	}

	log := log.FromContext(ctx)
	log.Info("running cleanup for deleted job")

	pods, err := r.PodManager.ListOwnedPods(ctx, job)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("list pods for cleanup: %w", err)
	}
	for i := range pods {
		p := &pods[i]
		if err := r.Delete(ctx, p, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			if !apierrors.IsNotFound(err) {
				return ctrl.Result{}, fmt.Errorf("delete pod %s during cleanup: %w", p.Name, err)
			}
		}
	}

	svc := &corev1.Service{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: job.Name}, svc); err == nil {
		if err := r.Delete(ctx, svc); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("delete headless service: %w", err)
		}
	}

	patch := client.MergeFrom(job.DeepCopy())
	controllerutil.RemoveFinalizer(job, TrainingJobFinalizer)
	if err := r.Patch(ctx, job, patch); err != nil {
		return ctrl.Result{}, fmt.Errorf("remove finalizer: %w", err)
	}

	log.Info("cleanup complete")
	return ctrl.Result{}, nil
}
