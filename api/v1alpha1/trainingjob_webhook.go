package v1alpha1

import (
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

func (r *TrainingJob) SetupWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr).
		For(r).
		Complete()
}

// Default implements webhook.Defaulter.
func (r *TrainingJob) Default() {
	if r.Spec.WorkerSpec.Replicas == nil {
		one := int32(1)
		r.Spec.WorkerSpec.Replicas = &one
	}
	if r.Spec.WorkerSpec.RestartPolicy == "" {
		r.Spec.WorkerSpec.RestartPolicy = RestartPolicyOnFailure
	}
	if r.Spec.MasterSpec != nil {
		if r.Spec.MasterSpec.Replicas == nil {
			one := int32(1)
			r.Spec.MasterSpec.Replicas = &one
		}
		if r.Spec.MasterSpec.RestartPolicy == "" {
			r.Spec.MasterSpec.RestartPolicy = RestartPolicyOnFailure
		}
	}
	if r.Spec.MasterPort == 0 {
		r.Spec.MasterPort = 23456
	}
	if r.Spec.Framework == "" {
		r.Spec.Framework = TrainingFrameworkPyTorch
	}
	if r.Spec.RunPolicy.CleanPodPolicy == "" {
		r.Spec.RunPolicy.CleanPodPolicy = CleanPodPolicyRunning
	}
	if r.Spec.RunPolicy.BackoffLimit == nil {
		limit := int32(3)
		r.Spec.RunPolicy.BackoffLimit = &limit
	}
}

// ValidateCreate implements webhook.Validator.
func (r *TrainingJob) ValidateCreate() (admission.Warnings, error) {
	return r.validate(nil)
}

// ValidateUpdate implements webhook.Validator.
func (r *TrainingJob) ValidateUpdate(old runtime.Object) (admission.Warnings, error) {
	return r.validate(old.(*TrainingJob))
}

// ValidateDelete implements webhook.Validator.
func (r *TrainingJob) ValidateDelete() (admission.Warnings, error) {
	return nil, nil
}

func (r *TrainingJob) validate(old *TrainingJob) (admission.Warnings, error) {
	var errs field.ErrorList
	specPath := field.NewPath("spec")

	if r.Spec.WorkerSpec.Replicas == nil || *r.Spec.WorkerSpec.Replicas < 1 {
		errs = append(errs, field.Invalid(
			specPath.Child("workerSpec", "replicas"),
			r.Spec.WorkerSpec.Replicas,
			"must be at least 1",
		))
	}

	if len(r.Spec.WorkerSpec.Template.Spec.Containers) == 0 {
		errs = append(errs, field.Required(
			specPath.Child("workerSpec", "template", "spec", "containers"),
			"at least one container is required",
		))
	}

	if r.Spec.MasterSpec != nil && len(r.Spec.MasterSpec.Template.Spec.Containers) == 0 {
		errs = append(errs, field.Required(
			specPath.Child("masterSpec", "template", "spec", "containers"),
			"at least one container is required",
		))
	}

	if r.Spec.MasterPort < 1 || r.Spec.MasterPort > 65535 {
		errs = append(errs, field.Invalid(
			specPath.Child("masterPort"),
			r.Spec.MasterPort,
			"must be between 1 and 65535",
		))
	}

	if old != nil && !r.Spec.EnableElasticTraining {
		active := old.Status.Phase == JobPhaseInitializing || old.Status.Phase == JobPhaseRunning
		if active && old.Spec.WorkerSpec.Replicas != nil && r.Spec.WorkerSpec.Replicas != nil {
			if *old.Spec.WorkerSpec.Replicas != *r.Spec.WorkerSpec.Replicas {
				errs = append(errs, field.Forbidden(
					specPath.Child("workerSpec", "replicas"),
					fmt.Sprintf("cannot modify replicas of an active job (phase=%s) without enableElasticTraining=true", old.Status.Phase),
				))
			}
		}
	}

	if len(errs) > 0 {
		return nil, apierrors.NewInvalid(
			schema.GroupKind{Group: GroupVersion.Group, Kind: "TrainingJob"},
			r.Name,
			errs,
		)
	}
	return nil, nil
}
