package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainingv1alpha1 "github.com/kubedml/kubedml/api/v1alpha1"
)

// ServiceManager manages the headless Service lifecycle for a TrainingJob.
type ServiceManager struct {
	r *TrainingJobReconciler
}

// EnsureHeadlessService creates the headless service if it does not yet exist.
// The service name equals the job name so that pod subdomains resolve via stable DNS:
// {hostname}.{job-name}.{namespace}.svc.cluster.local
func (sm *ServiceManager) EnsureHeadlessService(ctx context.Context, job *trainingv1alpha1.TrainingJob) error {
	svc := &corev1.Service{}
	err := sm.r.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: job.Name}, svc)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get headless service: %w", err)
	}

	desired := sm.build(job)
	if err := ctrl.SetControllerReference(job, desired, sm.r.Scheme); err != nil {
		return fmt.Errorf("set owner reference on service: %w", err)
	}
	if err := sm.r.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create headless service: %w", err)
	}
	return nil
}

func (sm *ServiceManager) build(job *trainingv1alpha1.TrainingJob) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      job.Name,
			Namespace: job.Namespace,
			Labels:    map[string]string{LabelJobName: job.Name},
		},
		Spec: corev1.ServiceSpec{
			ClusterIP: "None",
			// PublishNotReadyAddresses ensures pods resolve via DNS before
			// passing their readiness checks — critical during rendezvous.
			PublishNotReadyAddresses: true,
			Selector:                 map[string]string{LabelJobName: job.Name},
			Ports: []corev1.ServicePort{
				{
					Name:       "master",
					Port:       job.Spec.MasterPort,
					TargetPort: intstr.FromInt32(job.Spec.MasterPort),
					Protocol:   corev1.ProtocolTCP,
				},
			},
		},
	}
}
