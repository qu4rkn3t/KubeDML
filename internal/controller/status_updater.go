package controller

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainingv1alpha1 "github.com/kubedml/kubedml/api/v1alpha1"
)

func patchStatus(ctx context.Context, c client.Client, base, modified *trainingv1alpha1.TrainingJob) error {
	return c.Status().Patch(ctx, modified, client.MergeFrom(base))
}

func setCondition(
	job *trainingv1alpha1.TrainingJob,
	t trainingv1alpha1.TrainingJobConditionType,
	status corev1.ConditionStatus,
	reason, message string,
) {
	now := metav1.Now()
	for i, c := range job.Status.Conditions {
		if c.Type != t {
			continue
		}
		job.Status.Conditions[i].LastUpdateTime = now
		job.Status.Conditions[i].Reason = reason
		job.Status.Conditions[i].Message = message
		if c.Status != status {
			job.Status.Conditions[i].Status = status
			job.Status.Conditions[i].LastTransitionTime = now
		}
		return
	}
	job.Status.Conditions = append(job.Status.Conditions, trainingv1alpha1.TrainingJobCondition{
		Type:               t,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastUpdateTime:     now,
		LastTransitionTime: now,
	})
}

func updateReplicaCounts(job *trainingv1alpha1.TrainingJob, pods []corev1.Pod) {
	counts := map[trainingv1alpha1.ReplicaType]*trainingv1alpha1.ReplicaStatus{
		trainingv1alpha1.ReplicaTypeMaster: {},
		trainingv1alpha1.ReplicaTypeWorker: {},
	}
	for _, p := range pods {
		rt := trainingv1alpha1.ReplicaType(p.Labels[LabelReplicaType])
		rs := counts[rt]
		if rs == nil {
			continue
		}
		switch p.Status.Phase {
		case corev1.PodRunning:
			rs.Active++
		case corev1.PodSucceeded:
			rs.Succeeded++
		case corev1.PodFailed:
			rs.Failed++
		}
	}
	job.Status.ReplicaStatuses = counts
}
