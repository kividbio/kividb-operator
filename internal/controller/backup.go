package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// snapshotSourceRole is the role of the pod a backup is taken from, per the
// KividbSnapshotConfig's spec.source. Master (also the recommended, and
// CRD-defaulted, value) for any unrecognized value.
func snapshotSourceRole(source kividbv1alpha1.SnapshotSource) agentapi.Role {
	if source == kividbv1alpha1.SnapshotSourceReplica {
		return agentapi.RoleReplica
	}
	return agentapi.RoleMaster
}

// agentTargets is every pod's agent by its stable name under the headless
// Service: <pod>.<cluster>-headless.<ns>.svc:<agent port>. The backup Job
// asks each for its role, so it finds the current master (or a replica)
// wherever a failover has put it, without the agent port on any
// load-balanced Service.
func agentTargets(c *kividbv1alpha1.KividbCluster) string {
	n := int(c.Spec.Replicas) + 1
	targets := make([]string, 0, n)
	for i := 0; i < n; i++ {
		targets = append(targets, fmt.Sprintf("%s-%d.%s.%s.svc:%d", statefulSetName(c), i, headlessServiceName(c), c.Namespace, AgentPort))
	}
	return strings.Join(targets, ",")
}

// shardAgentTargets is agentTargets for a sharded cluster: each shard's
// pods under its headless Service, shards separated by ';'.
func shardAgentTargets(c *kividbv1alpha1.KividbCluster) string {
	groups := make([]string, 0, shardCount(c))
	for s := int32(0); s < shardCount(c); s++ {
		var targets []string
		for n := int32(0); n <= c.Spec.Replicas; n++ {
			targets = append(targets, fmt.Sprintf("%s.%s.%s.svc:%d", shardPodName(c, s, n), shardHeadlessServiceName(c, s), c.Namespace, AgentPort))
		}
		groups = append(groups, strings.Join(targets, ","))
	}
	return strings.Join(groups, ";")
}

// backupTriggerArgs is what the backup Job runs: one pod's backup, or in
// a sharded cluster one run across every shard.
func backupTriggerArgs(c *kividbv1alpha1.KividbCluster, role agentapi.Role, timeout int32) []string {
	args := []string{"backup-trigger"}
	if isSharded(c) {
		args = append(args, "--shards", shardAgentTargets(c), "--cluster", c.Name)
	} else {
		args = append(args, "--targets", agentTargets(c))
	}
	return append(args, "--role", string(role), "--timeout", fmt.Sprintf("%ds", timeout))
}

// desiredBackupCronJob builds the CronJob that triggers scheduled backups,
// from the KividbCluster's referenced KividbSnapshotConfig. The Job's
// single container is the *same agent image* running in "backup-trigger"
// client mode: it asks every pod's agent for its role, POSTs /backup to the
// one holding the configured role (failover-safe: roles are read when the
// Job runs), waits for the response, and exits 0/non-zero accordingly. All S3 upload logic and credentials stay
// inside the target pod's own agent sidecar -- the CronJob pod never
// mounts the data PVC and never sees S3 credentials.
func desiredBackupCronJob(c *kividbv1alpha1.KividbCluster, snapCfg *kividbv1alpha1.KividbSnapshotConfig) *batchv1.CronJob {
	timeout := int32(900)
	if snapCfg.Spec.TimeoutSeconds != nil {
		timeout = *snapCfg.Spec.TimeoutSeconds
	}

	source := snapCfg.Spec.Source
	if source == "" {
		source = kividbv1alpha1.SnapshotSourceMaster
	}

	resources := snapCfg.Spec.JobResources
	if resources.Requests == nil && resources.Limits == nil {
		resources = corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("50m"),
				corev1.ResourceMemory: resource.MustParse("64Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("250m"),
				corev1.ResourceMemory: resource.MustParse("256Mi"),
			},
		}
	}

	backoffLimit := int32(2)
	activeDeadline := timeout + 60
	successHistory := int32(3)
	failedHistory := int32(3)
	labels := backupLabels(c)
	labels[snapshotConfigLabel] = snapCfg.Name

	return &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      backupCronJobName(c),
			Namespace: c.Namespace,
			Labels:    labels,
		},
		Spec: batchv1.CronJobSpec{
			Schedule:                   snapCfg.Spec.Schedule,
			ConcurrencyPolicy:          batchv1.ForbidConcurrent,
			SuccessfulJobsHistoryLimit: &successHistory,
			FailedJobsHistoryLimit:     &failedHistory,
			JobTemplate: batchv1.JobTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: batchv1.JobSpec{
					BackoffLimit:          &backoffLimit,
					ActiveDeadlineSeconds: int64Ptr(int64(activeDeadline)),
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: labels},
						Spec: corev1.PodSpec{
							RestartPolicy:    corev1.RestartPolicyNever,
							ImagePullSecrets: c.Spec.ImagePullSecrets,
							Tolerations:      c.Spec.Tolerations,
							NodeSelector:     c.Spec.NodeSelector,
							// As the database pods': a backup that is
							// preempted is a backup missed.
							PriorityClassName: c.Spec.PriorityClassName,
							Containers: []corev1.Container{
								{
									Name:            "backup-trigger",
									Image:           agentImage(c),
									ImagePullPolicy: pullPolicyOrDefault(c.Spec.ImagePullPolicy),
									Args:            backupTriggerArgs(c, snapshotSourceRole(source), timeout),
									Env:             []corev1.EnvVar{agentTokenEnv(c), previousAgentTokenEnv(c)},
									Resources:       resources,
								},
							},
						},
					},
				},
			},
		},
	}
}

func int64Ptr(v int64) *int64 { return &v }

// snapshotName gives the KividbSnapshot record created for a given backup
// Job the same name as the Job itself -- Job names are already unique per
// run (Kubernetes' CronJob controller suffixes them), so this needs no
// extra collision tracking.
func snapshotName(job *batchv1.Job) string { return job.Name }

// reconcileSnapshots creates or updates one KividbSnapshot per backup Job
// belonging to this cluster, deriving status from the Job's own
// conditions and (for the result the agent actually produced) the
// backup-trigger container's termination message -- see
// cmd/agent/backup_trigger.go's writeBackupResult. This is what makes
// `kubectl get kividbsnapshot` a real, queryable backup history instead
// of just the CronJob's own coarse lastSuccessfulTime.
func (r *KividbClusterReconciler) reconcileSnapshots(ctx context.Context, c *kividbv1alpha1.KividbCluster, snapshotConfigName string) error {
	var jobs batchv1.JobList
	if err := r.List(ctx, &jobs, client.InNamespace(c.Namespace), client.MatchingLabels(backupLabels(c))); err != nil {
		return fmt.Errorf("listing backup jobs: %w", err)
	}

	for i := range jobs.Items {
		job := &jobs.Items[i]
		if err := r.reconcileOneSnapshot(ctx, c, snapshotConfigName, job); err != nil {
			return fmt.Errorf("job %s: %w", job.Name, err)
		}
	}
	return r.failOrphanedSnapshots(ctx, c, jobs.Items)
}

// failOrphanedSnapshots marks Failed each of c's KividbSnapshot records
// that has not finished but whose backup Job is gone. Only a record whose
// Job still exists is brought up to date above, so without this a record
// stays InProgress for good once its Job is deleted mid-run: by hand, or
// with the CronJob when spec.snapshotConfigRef is removed. Such a backup
// never wrote its object key, so it is not one to restore from.
func (r *KividbClusterReconciler) failOrphanedSnapshots(ctx context.Context, c *kividbv1alpha1.KividbCluster, jobs []batchv1.Job) error {
	var snaps kividbv1alpha1.KividbSnapshotList
	if err := r.List(ctx, &snaps, client.InNamespace(c.Namespace), client.MatchingLabels{kividbv1alpha1.ClusterLabel: c.Name}); err != nil {
		return fmt.Errorf("listing snapshots: %w", err)
	}
	live := make(map[string]bool, len(jobs))
	for i := range jobs {
		live[snapshotName(&jobs[i])] = true
	}
	for i := range snaps.Items {
		snap := &snaps.Items[i]
		if live[snap.Name] || snapshotFinished(snap.Status.Phase) {
			continue
		}
		now := metav1.Now()
		snap.Status.Phase = kividbv1alpha1.SnapshotFailed
		snap.Status.CompletionTime = &now
		snap.Status.Error = fmt.Sprintf("backup Job %s is gone and its result was never recorded", snap.Name)
		if err := r.Status().Update(ctx, snap); err != nil {
			return fmt.Errorf("snapshot %s: %w", snap.Name, err)
		}
	}
	return nil
}

func snapshotFinished(p kividbv1alpha1.SnapshotPhase) bool {
	return p == kividbv1alpha1.SnapshotSucceeded || p == kividbv1alpha1.SnapshotFailed
}

func (r *KividbClusterReconciler) reconcileOneSnapshot(ctx context.Context, c *kividbv1alpha1.KividbCluster, snapshotConfigName string, job *batchv1.Job) error {
	snap := &kividbv1alpha1.KividbSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapshotName(job), Namespace: c.Namespace},
	}
	configName := jobSnapshotConfig(job, snapshotConfigName)
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, snap, func() error {
		if snap.Labels == nil {
			snap.Labels = map[string]string{}
		}
		snap.Labels[kividbv1alpha1.ClusterLabel] = c.Name
		snap.Labels[snapshotConfigLabel] = configName
		snap.Spec.ClusterRef = corev1.LocalObjectReference{Name: c.Name}
		snap.Spec.SnapshotConfigRef = corev1.LocalObjectReference{Name: configName}
		// Deliberately no OwnerReference to the KividbCluster: backup
		// history should survive cluster deletion (the S3 objects
		// certainly do), not cascade-delete with it.
		return nil
	})
	if err != nil {
		return err
	}

	// KividbSnapshot has a status subresource: CreateOrUpdate's own Update
	// call above cannot persist .Status changes (the API server silently
	// ignores them there), so status is populated and written separately.
	populateSnapshotStatus(ctx, r.Client, job, snap)
	return r.Status().Update(ctx, snap)
}

// snapshotConfigName is snapCfg's name, or "" for none.
func snapshotConfigName(snapCfg *kividbv1alpha1.KividbSnapshotConfig) string {
	if snapCfg == nil {
		return ""
	}
	return snapCfg.Name
}

// jobSnapshotConfig returns the KividbSnapshotConfig a backup Job backs
// up to: the one on its own label, which the CronJob gave it when it
// started. The cluster's spec.snapshotConfigRef may name another by now,
// and the CronJob keeps the earlier config's Jobs in its history; a
// record of one of them must still point at the bucket its backup is in,
// or a bootstrapFromSnapshot of it reads the wrong bucket. fallback is
// for a Job without the label, such as one created by hand.
func jobSnapshotConfig(job *batchv1.Job, fallback string) string {
	if name := job.Labels[snapshotConfigLabel]; name != "" {
		return name
	}
	return fallback
}

// populateSnapshotStatus derives status purely from Kubernetes-native
// state: the Job's own conditions/timestamps, and (once available) the
// backup-trigger container's termination message on its most recent pod.
func populateSnapshotStatus(ctx context.Context, c client.Client, job *batchv1.Job, snap *kividbv1alpha1.KividbSnapshot) {
	// The error is rebuilt each pass from the Job as it is now: a Job
	// retries a failed pod (BackoffLimit), and a retry that succeeded
	// must not keep showing the failed attempt's error.
	snap.Status.Error = ""
	if job.Status.StartTime != nil {
		snap.Status.StartTime = job.Status.StartTime
	}

	var failed, complete *batchv1.JobCondition
	for i := range job.Status.Conditions {
		cond := &job.Status.Conditions[i]
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		switch cond.Type {
		case batchv1.JobFailed:
			failed = cond
		case batchv1.JobComplete:
			complete = cond
		}
	}

	switch {
	case complete != nil:
		snap.Status.Phase = kividbv1alpha1.SnapshotSucceeded
		snap.Status.CompletionTime = &complete.LastTransitionTime
	case failed != nil:
		snap.Status.Phase = kividbv1alpha1.SnapshotFailed
		snap.Status.CompletionTime = &failed.LastTransitionTime
		snap.Status.Error = failed.Message
	default:
		snap.Status.Phase = kividbv1alpha1.SnapshotInProgress
	}

	result, ok := latestBackupResult(ctx, c, job)
	if !ok {
		return
	}
	if result.Error != "" {
		snap.Status.Error = result.Error
	}
	snap.Status.ObjectKey = result.ObjectKey
	snap.Status.SizeBytes = result.SizeBytes
	snap.Status.DurationMs = result.DurationMs
	snap.Status.SourcePod = result.SourcePod
	snap.Status.SourceRole = kividbv1alpha1.NodeRole(result.SourceRole)
	snap.Status.Shards = nil
	for _, s := range result.Shards {
		snap.Status.Shards = append(snap.Status.Shards, kividbv1alpha1.SnapshotShardStatus{
			Index: s.Index, SourcePod: s.SourcePod, SizeBytes: s.SizeBytes, Error: s.Error,
		})
	}
}

// latestBackupResult finds the most recent pod belonging to job and reads
// its backup-trigger container's termination message, if the pod has
// actually terminated yet.
func latestBackupResult(ctx context.Context, c client.Client, job *batchv1.Job) (agentapi.BackupResult, bool) {
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(job.Namespace), client.MatchingLabels{"job-name": job.Name}); err != nil || len(pods.Items) == 0 {
		return agentapi.BackupResult{}, false
	}
	sort.Slice(pods.Items, func(i, j int) bool {
		return pods.Items[j].CreationTimestamp.Before(&pods.Items[i].CreationTimestamp)
	})

	for _, cs := range pods.Items[0].Status.ContainerStatuses {
		if cs.Name != "backup-trigger" || cs.State.Terminated == nil {
			continue
		}
		var result agentapi.BackupResult
		if err := json.Unmarshal([]byte(cs.State.Terminated.Message), &result); err != nil {
			continue
		}
		return result, true
	}
	return agentapi.BackupResult{}, false
}

// reconcileBackupCronJob creates/updates the backup CronJob from the
// already-resolved snapCfg (nil means spec.snapshotConfigRef is unset, in
// which case any existing CronJob is deleted).
func (r *KividbClusterReconciler) reconcileBackupCronJob(ctx context.Context, c *kividbv1alpha1.KividbCluster, snapCfg *kividbv1alpha1.KividbSnapshotConfig) error {
	name := backupCronJobName(c)
	if snapCfg == nil {
		cj := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.Namespace}}
		err := r.Delete(ctx, cj)
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		return nil
	}

	cj := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, cj, func() error {
		desired := desiredBackupCronJob(c, snapCfg)
		cj.Labels = desired.Labels
		cj.Spec = desired.Spec
		return controllerutil.SetControllerReference(c, cj, r.scheme())
	})
	return err
}
