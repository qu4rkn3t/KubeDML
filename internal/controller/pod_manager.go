package controller

import (
	"context"
	"fmt"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainingv1alpha1 "github.com/kubedml/kubedml/api/v1alpha1"
)

const (
	TrainingJobFinalizer = "training.kubedml.io/finalizer"

	LabelJobName      = "training.kubedml.io/job-name"
	LabelReplicaType  = "training.kubedml.io/replica-type"
	LabelReplicaIndex = "training.kubedml.io/replica-index"
)

// PodManager creates, inspects, and deletes pods owned by a TrainingJob.
type PodManager struct {
	r *TrainingJobReconciler
}

// EnsureMasterPod creates the master pod if the job has a MasterSpec and the pod is absent.
func (pm *PodManager) EnsureMasterPod(ctx context.Context, job *trainingv1alpha1.TrainingJob) error {
	if job.Spec.MasterSpec == nil {
		return nil
	}
	pod := pm.buildPod(job, trainingv1alpha1.ReplicaTypeMaster, 0, 0, pm.worldSize(job))
	return pm.create(ctx, job, pod)
}

// EnsureWorkerPods creates any worker pods that do not already exist.
func (pm *PodManager) EnsureWorkerPods(ctx context.Context, job *trainingv1alpha1.TrainingJob) error {
	n := workerCount(job)
	worldSize := pm.worldSize(job)
	rankOffset := int32(0)
	if job.Spec.MasterSpec != nil {
		rankOffset = 1
	}
	for i := int32(0); i < n; i++ {
		pod := pm.buildPod(job, trainingv1alpha1.ReplicaTypeWorker, i, rankOffset+i, worldSize)
		if err := pm.create(ctx, job, pod); err != nil {
			return err
		}
	}
	return nil
}

// ListOwnedPods returns all pods that belong to this job.
func (pm *PodManager) ListOwnedPods(ctx context.Context, job *trainingv1alpha1.TrainingJob) ([]corev1.Pod, error) {
	list := &corev1.PodList{}
	if err := pm.r.List(ctx, list,
		client.InNamespace(job.Namespace),
		client.MatchingLabels{LabelJobName: job.Name},
	); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	return list.Items, nil
}

// DeletePods removes pods according to the job's CleanPodPolicy.
func (pm *PodManager) DeletePods(ctx context.Context, job *trainingv1alpha1.TrainingJob, pods []corev1.Pod) error {
	policy := job.Spec.RunPolicy.CleanPodPolicy
	if policy == trainingv1alpha1.CleanPodPolicyNone {
		return nil
	}
	for i := range pods {
		p := &pods[i]
		if policy == trainingv1alpha1.CleanPodPolicyRunning && p.Status.Phase != corev1.PodRunning {
			continue
		}
		if err := pm.r.Delete(ctx, p, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete pod %s: %w", p.Name, err)
			}
		}
	}
	return nil
}

// DeleteSpecificPods deletes a targeted subset of pods (used for per-replica restarts).
func (pm *PodManager) DeleteSpecificPods(ctx context.Context, pods []corev1.Pod) error {
	for i := range pods {
		p := &pods[i]
		if err := pm.r.Delete(ctx, p, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete pod %s: %w", p.Name, err)
			}
		}
	}
	return nil
}

// FindPreemptedPods returns pods the scheduler has reclaimed.
// A pod is considered preempted when it carries a DeletionTimestamp while still
// Running, or exposes the DisruptionTarget condition (Kubernetes ≥ 1.26).
func (pm *PodManager) FindPreemptedPods(pods []corev1.Pod) []corev1.Pod {
	var out []corev1.Pod
	for _, p := range pods {
		if p.DeletionTimestamp != nil && isPreempted(&p) {
			out = append(out, p)
		}
	}
	return out
}

func isPreempted(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == "DisruptionTarget" && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return p.Status.Phase == corev1.PodRunning
}

func (pm *PodManager) create(ctx context.Context, job *trainingv1alpha1.TrainingJob, pod *corev1.Pod) error {
	if err := ctrl.SetControllerReference(job, pod, pm.r.Scheme); err != nil {
		return fmt.Errorf("set owner reference: %w", err)
	}
	if err := pm.r.Create(ctx, pod); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create pod %s: %w", pod.Name, err)
	}
	return nil
}

func (pm *PodManager) buildPod(
	job *trainingv1alpha1.TrainingJob,
	rt trainingv1alpha1.ReplicaType,
	index, rank, worldSize int32,
) *corev1.Pod {
	spec := replicaSpecFor(job, rt)
	tpl := spec.Template.DeepCopy()

	injected := []corev1.EnvVar{
		{Name: "MASTER_ADDR", Value: masterAddress(job)},
		{Name: "MASTER_PORT", Value: strconv.Itoa(int(job.Spec.MasterPort))},
		{Name: "WORLD_SIZE", Value: strconv.Itoa(int(worldSize))},
		{Name: "RANK", Value: strconv.Itoa(int(rank))},
		{Name: "LOCAL_RANK", Value: "0"},
		{Name: "JOB_NAME", Value: job.Name},
		{Name: "JOB_NAMESPACE", Value: job.Namespace},
	}
	for i := range tpl.Spec.Containers {
		tpl.Spec.Containers[i].Env = append(injected, tpl.Spec.Containers[i].Env...)
	}

	// Map the ReplicaSpec restart policy onto the pod-level field. Kubernetes only
	// exposes Always and OnFailure at the pod level; ExitCode is handled by
	// logic in handleRunning by inspecting container exit codes.
	switch spec.RestartPolicy {
	case trainingv1alpha1.RestartPolicyNever, trainingv1alpha1.RestartPolicyExitCode:
		tpl.Spec.RestartPolicy = corev1.RestartPolicyNever
	default:
		tpl.Spec.RestartPolicy = corev1.RestartPolicyOnFailure
	}

	labels := make(map[string]string, len(tpl.Labels)+3)
	for k, v := range tpl.Labels {
		labels[k] = v
	}
	labels[LabelJobName] = job.Name
	labels[LabelReplicaType] = string(rt)
	labels[LabelReplicaIndex] = strconv.Itoa(int(index))

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        podName(job.Name, rt, index),
			Namespace:   job.Namespace,
			Labels:      labels,
			Annotations: tpl.Annotations,
		},
		Spec: tpl.Spec,
	}

	// Subdomain ties this pod to the headless service, giving it stable DNS:
	// {hostname}.{job-name}.{namespace}.svc.cluster.local
	pod.Spec.Hostname = hostnamePart(rt, index)
	pod.Spec.Subdomain = job.Name

	if sp := job.Spec.RunPolicy.SchedulingPolicy; sp != nil && sp.PriorityClass != "" {
		pod.Spec.PriorityClassName = sp.PriorityClass
	}

	return pod
}

func podName(jobName string, rt trainingv1alpha1.ReplicaType, index int32) string {
	return fmt.Sprintf("%s-%s-%d", jobName, replicaTypeLower(rt), index)
}

func hostnamePart(rt trainingv1alpha1.ReplicaType, index int32) string {
	return fmt.Sprintf("%s-%d", replicaTypeLower(rt), index)
}

func replicaTypeLower(rt trainingv1alpha1.ReplicaType) string {
	if rt == trainingv1alpha1.ReplicaTypeMaster {
		return "master"
	}
	return "worker"
}

func masterAddress(job *trainingv1alpha1.TrainingJob) string {
	host := "worker-0"
	if job.Spec.MasterSpec != nil {
		host = "master-0"
	}
	return fmt.Sprintf("%s.%s.%s.svc.cluster.local", host, job.Name, job.Namespace)
}

func replicaSpecFor(job *trainingv1alpha1.TrainingJob, rt trainingv1alpha1.ReplicaType) *trainingv1alpha1.ReplicaSpec {
	if rt == trainingv1alpha1.ReplicaTypeMaster && job.Spec.MasterSpec != nil {
		return job.Spec.MasterSpec
	}
	return &job.Spec.WorkerSpec
}

func workerCount(job *trainingv1alpha1.TrainingJob) int32 {
	if job.Spec.WorkerSpec.Replicas != nil {
		return *job.Spec.WorkerSpec.Replicas
	}
	return 1
}

func (pm *PodManager) worldSize(job *trainingv1alpha1.TrainingJob) int32 {
	n := workerCount(job)
	if job.Spec.MasterSpec != nil {
		return 1 + n
	}
	return n
}
