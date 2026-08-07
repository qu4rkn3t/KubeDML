package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// JobPhase is the lifecycle phase of a TrainingJob.
type JobPhase string

const (
	JobPhasePending      JobPhase = "Pending"
	JobPhaseInitializing JobPhase = "Initializing"
	JobPhaseRunning      JobPhase = "Running"
	JobPhaseSuspended    JobPhase = "Suspended"
	JobPhaseSucceeded    JobPhase = "Succeeded"
	JobPhaseFailed       JobPhase = "Failed"
)

// ReplicaType distinguishes master from worker replica groups.
type ReplicaType string

const (
	ReplicaTypeMaster ReplicaType = "Master"
	ReplicaTypeWorker ReplicaType = "Worker"
)

// RestartPolicy governs how failed replicas are restarted.
type RestartPolicy string

const (
	RestartPolicyAlways    RestartPolicy = "Always"
	RestartPolicyOnFailure RestartPolicy = "OnFailure"
	RestartPolicyNever     RestartPolicy = "Never"
	// RestartPolicyExitCode restarts only on non-zero exit codes, not on OOM-kill or preemption.
	RestartPolicyExitCode RestartPolicy = "ExitCode"
)

// CleanPodPolicy controls which pods are removed after the job reaches a terminal phase.
type CleanPodPolicy string

const (
	CleanPodPolicyAll     CleanPodPolicy = "All"
	CleanPodPolicyRunning CleanPodPolicy = "Running"
	CleanPodPolicyNone    CleanPodPolicy = "None"
)

// TrainingFramework identifies the distributed training runtime.
type TrainingFramework string

const (
	TrainingFrameworkPyTorch    TrainingFramework = "PyTorch"
	TrainingFrameworkTensorFlow TrainingFramework = "TensorFlow"
	TrainingFrameworkJAX        TrainingFramework = "JAX"
	TrainingFrameworkMPI        TrainingFramework = "MPI"
	TrainingFrameworkCustom     TrainingFramework = "Custom"
)

// TrainingJobConditionType enumerates the condition types tracked on a TrainingJob.
type TrainingJobConditionType string

const (
	JobCreated    TrainingJobConditionType = "Created"
	JobRunning    TrainingJobConditionType = "Running"
	JobRestarting TrainingJobConditionType = "Restarting"
	JobSucceeded  TrainingJobConditionType = "Succeeded"
	JobFailed     TrainingJobConditionType = "Failed"
)

// SchedulingPolicy configures gang scheduling and topology-aware pod placement.
type SchedulingPolicy struct {
	// MinAvailable is the minimum number of pods that must be co-scheduled for the job to proceed.
	// +optional
	MinAvailable *int32 `json:"minAvailable,omitempty"`

	// PriorityClass names the PriorityClass applied to every pod in this job.
	// +optional
	PriorityClass string `json:"priorityClass,omitempty"`

	// TopologyKey is the node label key used for topology-aware co-location
	// (e.g. "topology.kubernetes.io/zone").
	// +optional
	TopologyKey string `json:"topologyKey,omitempty"`
}

// RunPolicy defines global execution constraints applied across all replicas.
type RunPolicy struct {
	// CleanPodPolicy determines which pods are removed when the job finishes.
	// +kubebuilder:validation:Enum=All;Running;None
	// +kubebuilder:default=Running
	CleanPodPolicy CleanPodPolicy `json:"cleanPodPolicy,omitempty"`

	// TTLSecondsAfterFinished is the number of seconds before a finished job and its pods
	// are automatically garbage-collected.
	// +optional
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`

	// BackoffLimit is the maximum cumulative pod restarts across all replicas before the job
	// is declared failed.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=3
	BackoffLimit *int32 `json:"backoffLimit,omitempty"`

	// ActiveDeadlineSeconds is the maximum wall-clock seconds the job may remain active
	// before the system terminates it.
	// +optional
	ActiveDeadlineSeconds *int64 `json:"activeDeadlineSeconds,omitempty"`

	// SchedulingPolicy configures advanced placement behaviour.
	// +optional
	SchedulingPolicy *SchedulingPolicy `json:"schedulingPolicy,omitempty"`
}

// ReplicaSpec describes the desired configuration for a single replica group.
type ReplicaSpec struct {
	// Replicas is the desired pod count for this group.
	// +kubebuilder:validation:Minimum=1
	Replicas *int32 `json:"replicas,omitempty"`

	// Template is the pod template used to create replicas.
	Template corev1.PodTemplateSpec `json:"template"`

	// RestartPolicy specifies how failed pods in this group are handled.
	// +kubebuilder:validation:Enum=Always;OnFailure;Never;ExitCode
	// +kubebuilder:default=OnFailure
	RestartPolicy RestartPolicy `json:"restartPolicy,omitempty"`
}

// TrainingJobSpec defines the desired state of TrainingJob.
type TrainingJobSpec struct {
	// RunPolicy holds global execution constraints.
	// +optional
	RunPolicy RunPolicy `json:"runPolicy,omitempty"`

	// MasterSpec configures the master replica. When omitted, worker-0 assumes rank 0
	// and acts as the rendezvous point (compatible with torchrun elastic mode).
	// +optional
	MasterSpec *ReplicaSpec `json:"masterSpec,omitempty"`

	// WorkerSpec configures worker replicas.
	WorkerSpec ReplicaSpec `json:"workerSpec"`

	// MasterPort is the port the rank-0 process listens on for rendezvous.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:default=23456
	MasterPort int32 `json:"masterPort,omitempty"`

	// Framework identifies the distributed training runtime.
	// +kubebuilder:validation:Enum=PyTorch;TensorFlow;JAX;MPI;Custom
	// +kubebuilder:default=PyTorch
	Framework TrainingFramework `json:"framework,omitempty"`

	// EnableElasticTraining permits in-place scaling of workerSpec.replicas on an active job.
	// +optional
	EnableElasticTraining bool `json:"enableElasticTraining,omitempty"`
}

// ReplicaStatus summarises pod counts for one replica group.
type ReplicaStatus struct {
	Active    int32 `json:"active"`
	Succeeded int32 `json:"succeeded"`
	Failed    int32 `json:"failed"`
}

// TrainingJobCondition records a single condition transition on a TrainingJob.
type TrainingJobCondition struct {
	Type               TrainingJobConditionType `json:"type"`
	Status             corev1.ConditionStatus   `json:"status"`
	LastUpdateTime     metav1.Time              `json:"lastUpdateTime,omitempty"`
	LastTransitionTime metav1.Time              `json:"lastTransitionTime,omitempty"`
	Reason             string                   `json:"reason,omitempty"`
	Message            string                   `json:"message,omitempty"`
}

// TrainingJobStatus defines the observed state of TrainingJob.
type TrainingJobStatus struct {
	// Phase is the current lifecycle phase.
	Phase JobPhase `json:"phase,omitempty"`

	// ReplicaStatuses tracks active/succeeded/failed counts per replica group.
	ReplicaStatuses map[ReplicaType]*ReplicaStatus `json:"replicaStatuses,omitempty"`

	// Conditions records the history of phase transitions and notable events.
	Conditions []TrainingJobCondition `json:"conditions,omitempty"`

	// StartTime is when the job transitioned out of Pending.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// CompletionTime is when the job reached a terminal phase.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`

	// LastReconcileTime is the timestamp of the most recent reconciliation.
	LastReconcileTime metav1.Time `json:"lastReconcileTime,omitempty"`

	// RestartCount is the cumulative number of pod restarts across all replicas.
	RestartCount int32 `json:"restartCount,omitempty"`

	// ObservedGeneration mirrors the generation of the spec last acted upon.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=tj,categories=training
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Framework",type="string",JSONPath=".spec.framework"
// +kubebuilder:printcolumn:name="Workers",type="integer",JSONPath=".spec.workerSpec.replicas"
// +kubebuilder:printcolumn:name="Restarts",type="integer",JSONPath=".status.restartCount"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// TrainingJob is the Schema for the trainingjobs API.
type TrainingJob struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TrainingJobSpec   `json:"spec,omitempty"`
	Status TrainingJobStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TrainingJobList contains a list of TrainingJob resources.
type TrainingJobList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TrainingJob `json:"items"`
}

func init() {
	SchemeBuilder.Register(&TrainingJob{}, &TrainingJobList{})
}
