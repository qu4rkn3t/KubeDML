package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log"

	trainingv1alpha1 "github.com/kubedml/kubedml/api/v1alpha1"
)

const (
	requeueInitializing = 5 * time.Second
	requeueRunning      = 30 * time.Second
	requeueSuspended    = 10 * time.Second
)

func (r *TrainingJobReconciler) handlePending(ctx context.Context, job *trainingv1alpha1.TrainingJob) (ctrl.Result, error) {
	base := job.DeepCopy()
	now := metav1.Now()
	job.Status.StartTime = &now
	job.Status.Phase = trainingv1alpha1.JobPhaseInitializing
	setCondition(job, trainingv1alpha1.JobCreated, corev1.ConditionTrue, "JobCreated", "job accepted by controller")

	r.Recorder.Event(job, corev1.EventTypeNormal, "Initializing", "transitioning to Initializing")
	recordPhaseTransition(job.Namespace, string(trainingv1alpha1.JobPhaseInitializing))

	return ctrl.Result{Requeue: true}, patchStatus(ctx, r.Client, base, job)
}

func (r *TrainingJobReconciler) handleInitializing(ctx context.Context, job *trainingv1alpha1.TrainingJob) (ctrl.Result, error) {
	if err := r.PodManager.EnsureMasterPod(ctx, job); err != nil {
		return ctrl.Result{}, fmt.Errorf("ensure master pod: %w", err)
	}
	if err := r.PodManager.EnsureWorkerPods(ctx, job); err != nil {
		return ctrl.Result{}, fmt.Errorf("ensure worker pods: %w", err)
	}

	pods, err := r.PodManager.ListOwnedPods(ctx, job)
	if err != nil {
		return ctrl.Result{}, err
	}

	base := job.DeepCopy()
	updateReplicaCounts(job, pods)

	if failed := failedPods(pods); len(failed) > 0 && !r.shouldRetry(job) {
		return r.failJob(ctx, base, job, "PodFailed",
			fmt.Sprintf("pod %s failed during initialization", failed[0].Name))
	}

	if r.allExpectedPodsRunning(pods, job) {
		job.Status.Phase = trainingv1alpha1.JobPhaseRunning
		setCondition(job, trainingv1alpha1.JobRunning, corev1.ConditionTrue, "AllPodsRunning", "all pods are Running")
		r.Recorder.Event(job, corev1.EventTypeNormal, "Running", "all pods running")
		recordPhaseTransition(job.Namespace, string(trainingv1alpha1.JobPhaseRunning))
		return ctrl.Result{Requeue: true}, patchStatus(ctx, r.Client, base, job)
	}

	return ctrl.Result{RequeueAfter: requeueInitializing}, patchStatus(ctx, r.Client, base, job)
}

func (r *TrainingJobReconciler) handleRunning(ctx context.Context, job *trainingv1alpha1.TrainingJob) (ctrl.Result, error) {
	log := log.FromContext(ctx)

	pods, err := r.PodManager.ListOwnedPods(ctx, job)
	if err != nil {
		return ctrl.Result{}, err
	}

	base := job.DeepCopy()
	updateReplicaCounts(job, pods)

	if preempted := r.PodManager.FindPreemptedPods(pods); len(preempted) > 0 {
		log.Info("preemption detected", "count", len(preempted))
		return r.suspendJob(ctx, base, job, "Preempted",
			fmt.Sprintf("%d pod(s) preempted by scheduler", len(preempted)))
	}

	if job.Spec.MasterSpec != nil {
		masters := filterByType(pods, trainingv1alpha1.ReplicaTypeMaster)
		if failed := failedPods(masters); len(failed) > 0 {
			if !r.shouldRetry(job) {
				return r.failJob(ctx, base, job, "MasterFailed", "master pod failed and retry limit exceeded")
			}
			job.Status.RestartCount++
			setCondition(job, trainingv1alpha1.JobRestarting, corev1.ConditionTrue, "MasterRestart", "restarting failed master pod")
			recordPodRestart(job.Namespace, job.Name, "master")
			r.Recorder.Eventf(job, corev1.EventTypeWarning, "MasterRestart", "restarting master pod (attempt %d)", job.Status.RestartCount)
			if err := r.PodManager.DeleteSpecificPods(ctx, failed); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: requeueInitializing}, patchStatus(ctx, r.Client, base, job)
		}
	}

	workers := filterByType(pods, trainingv1alpha1.ReplicaTypeWorker)
	if failed := failedPods(workers); len(failed) > 0 {
		if !r.shouldRetry(job) {
			return r.failJob(ctx, base, job, "WorkerFailed",
				fmt.Sprintf("%d worker(s) failed and retry limit exceeded", len(failed)))
		}
		job.Status.RestartCount += int32(len(failed))
		setCondition(job, trainingv1alpha1.JobRestarting, corev1.ConditionTrue, "WorkerRestart",
			fmt.Sprintf("restarting %d failed worker(s)", len(failed)))
		for _, p := range failed {
			recordPodRestart(job.Namespace, job.Name, "worker")
			r.Recorder.Eventf(job, corev1.EventTypeWarning, "WorkerRestart",
				"restarting worker pod %s (cumulative restarts: %d)", p.Name, job.Status.RestartCount)
		}
		if err := r.PodManager.DeleteSpecificPods(ctx, failed); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueInitializing}, patchStatus(ctx, r.Client, base, job)
	}

	if r.allPodsSucceeded(pods, job) {
		return r.succeedJob(ctx, base, job)
	}

	return ctrl.Result{RequeueAfter: requeueRunning}, patchStatus(ctx, r.Client, base, job)
}

func (r *TrainingJobReconciler) handleSuspended(ctx context.Context, job *trainingv1alpha1.TrainingJob) (ctrl.Result, error) {
	pods, err := r.PodManager.ListOwnedPods(ctx, job)
	if err != nil {
		return ctrl.Result{}, err
	}

	if len(pods) > 0 {
		// Wait for preempted pods to fully terminate before recreating.
		return ctrl.Result{RequeueAfter: requeueSuspended}, nil
	}

	base := job.DeepCopy()
	job.Status.Phase = trainingv1alpha1.JobPhaseInitializing
	setCondition(job, trainingv1alpha1.JobRestarting, corev1.ConditionFalse, "PreemptionRecovered", "re-initializing after preemption")
	r.Recorder.Event(job, corev1.EventTypeNormal, "PreemptionRecovered", "all pods cleared; re-initializing")
	return ctrl.Result{Requeue: true}, patchStatus(ctx, r.Client, base, job)
}

func (r *TrainingJobReconciler) handleTerminal(ctx context.Context, job *trainingv1alpha1.TrainingJob) (ctrl.Result, error) {
	ttl := job.Spec.RunPolicy.TTLSecondsAfterFinished
	if ttl == nil || job.Status.CompletionTime == nil {
		return ctrl.Result{}, nil
	}
	expiry := job.Status.CompletionTime.Time.Add(time.Duration(*ttl) * time.Second)
	if time.Now().After(expiry) {
		if err := r.Delete(ctx, job); err != nil && !isNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("ttl delete: %w", err)
		}
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: time.Until(expiry) + time.Second}, nil
}

func (r *TrainingJobReconciler) failJob(ctx context.Context, base, job *trainingv1alpha1.TrainingJob, reason, message string) (ctrl.Result, error) {
	now := metav1.Now()
	job.Status.Phase = trainingv1alpha1.JobPhaseFailed
	job.Status.CompletionTime = &now
	setCondition(job, trainingv1alpha1.JobFailed, corev1.ConditionTrue, reason, message)
	r.Recorder.Event(job, corev1.EventTypeWarning, reason, message)
	recordPhaseTransition(job.Namespace, string(trainingv1alpha1.JobPhaseFailed))

	if pods, err := r.PodManager.ListOwnedPods(ctx, job); err == nil {
		_ = r.PodManager.DeletePods(ctx, job, pods)
	}

	return ctrl.Result{}, patchStatus(ctx, r.Client, base, job)
}

func (r *TrainingJobReconciler) succeedJob(ctx context.Context, base, job *trainingv1alpha1.TrainingJob) (ctrl.Result, error) {
	now := metav1.Now()
	job.Status.Phase = trainingv1alpha1.JobPhaseSucceeded
	job.Status.CompletionTime = &now
	setCondition(job, trainingv1alpha1.JobSucceeded, corev1.ConditionTrue, "AllWorkersSucceeded", "all worker pods completed successfully")
	r.Recorder.Event(job, corev1.EventTypeNormal, "Succeeded", "job completed successfully")
	recordPhaseTransition(job.Namespace, string(trainingv1alpha1.JobPhaseSucceeded))

	if pods, err := r.PodManager.ListOwnedPods(ctx, job); err == nil {
		_ = r.PodManager.DeletePods(ctx, job, pods)
	}

	return ctrl.Result{}, patchStatus(ctx, r.Client, base, job)
}

func (r *TrainingJobReconciler) suspendJob(ctx context.Context, base, job *trainingv1alpha1.TrainingJob, reason, message string) (ctrl.Result, error) {
	job.Status.Phase = trainingv1alpha1.JobPhaseSuspended
	setCondition(job, trainingv1alpha1.JobRestarting, corev1.ConditionTrue, reason, message)
	r.Recorder.Event(job, corev1.EventTypeWarning, reason, message)
	recordPhaseTransition(job.Namespace, string(trainingv1alpha1.JobPhaseSuspended))
	return ctrl.Result{RequeueAfter: requeueSuspended}, patchStatus(ctx, r.Client, base, job)
}

func (r *TrainingJobReconciler) shouldRetry(job *trainingv1alpha1.TrainingJob) bool {
	if job.Spec.RunPolicy.BackoffLimit == nil {
		return false
	}
	return job.Status.RestartCount < *job.Spec.RunPolicy.BackoffLimit
}

func (r *TrainingJobReconciler) allExpectedPodsRunning(pods []corev1.Pod, job *trainingv1alpha1.TrainingJob) bool {
	want := expectedPodCount(job)
	running := 0
	for _, p := range pods {
		if p.Status.Phase == corev1.PodRunning && p.DeletionTimestamp == nil {
			running++
		}
	}
	return running >= want
}

func (r *TrainingJobReconciler) allPodsSucceeded(pods []corev1.Pod, job *trainingv1alpha1.TrainingJob) bool {
	want := expectedPodCount(job)
	done := 0
	for _, p := range pods {
		if p.Status.Phase == corev1.PodSucceeded {
			done++
		}
	}
	return done >= want
}

func expectedPodCount(job *trainingv1alpha1.TrainingJob) int {
	n := int(workerCount(job))
	if job.Spec.MasterSpec != nil {
		n++
	}
	return n
}

func filterByType(pods []corev1.Pod, rt trainingv1alpha1.ReplicaType) []corev1.Pod {
	var out []corev1.Pod
	for _, p := range pods {
		if trainingv1alpha1.ReplicaType(p.Labels[LabelReplicaType]) == rt {
			out = append(out, p)
		}
	}
	return out
}

func failedPods(pods []corev1.Pod) []corev1.Pod {
	var out []corev1.Pod
	for _, p := range pods {
		if p.Status.Phase == corev1.PodFailed && p.DeletionTimestamp == nil {
			out = append(out, p)
		}
	}
	return out
}
