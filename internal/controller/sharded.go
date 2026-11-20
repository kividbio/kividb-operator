package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// A sharded KividbCluster (spec.shards set) runs kividb in cluster mode:
// one StatefulSet per shard, <cluster>-<shard>, whose pods
// <cluster>-<shard>-<n> are that shard's master and replicas.

const (
	// ShardLabel carries a pod's (and its Services') shard index.
	ShardLabel = "kividb.io/shard"

	// podNameLabel is set by the StatefulSet controller on every pod.
	podNameLabel = "statefulset.kubernetes.io/pod-name"

	// maxShardedNodes caps shards × (replicas + 1) until larger clusters
	// are tested. Engines before 1.2 opened a new cluster bus connection
	// for every heartbeat, N × (N - 1) a second (kividbio/kividb#112);
	// 1.2 keeps one per peer, but nothing larger has been tested yet.
	maxShardedNodes = 24

	// maxShardedNameLen leaves room for -<shard>-<n>, -<shard>-headless and
	// the StatefulSet's controller-revision-hash label within the
	// Kubernetes limits.
	maxShardedNameLen = 40

	defaultNodeTimeoutMs  = 5000
	defaultMinReplicasLag = 10

	busSecretKey = "secret"
)

func isSharded(c *kividbv1alpha1.KividbCluster) bool { return c.Spec.Shards != nil }

// shardCount is how many shards exist: spec.shards, or while the count
// changes, the larger of the old and new (see rebalance.go).
func shardCount(c *kividbv1alpha1.KividbCluster) int32 {
	n := targetShards(c)
	if rb := rebalanceOf(c); rb != nil && n > 0 {
		n = max(n, rb.From, rb.To)
	}
	return n
}

func shardStatefulSetName(c *kividbv1alpha1.KividbCluster, shard int32) string {
	return fmt.Sprintf("%s-%d", c.Name, shard)
}
func shardHeadlessServiceName(c *kividbv1alpha1.KividbCluster, shard int32) string {
	return shardStatefulSetName(c, shard) + "-headless"
}
func shardServiceName(c *kividbv1alpha1.KividbCluster, shard int32) string {
	return fmt.Sprintf("%s-shard-%d", c.Name, shard)
}
func shardPodName(c *kividbv1alpha1.KividbCluster, shard, n int32) string {
	return fmt.Sprintf("%s-%d", shardStatefulSetName(c, shard), n)
}
func clusterServiceName(c *kividbv1alpha1.KividbCluster) string { return c.Name }
func busSecretName(c *kividbv1alpha1.KividbCluster) string      { return c.Name + "-bus" }

func shardSelectorLabels(c *kividbv1alpha1.KividbCluster, shard int32) map[string]string {
	l := selectorLabels(c)
	l[ShardLabel] = strconv.Itoa(int(shard))
	return l
}

// validateSharded checks what is particular to a sharded spec.
func validateSharded(c *kividbv1alpha1.KividbCluster) error {
	if !isSharded(c) {
		if c.Spec.Cluster != nil {
			return fmt.Errorf("spec.cluster is for sharded clusters: set spec.shards too (only possible when the cluster is created)")
		}
		return nil
	}
	shards := targetShards(c)
	if shards < 1 {
		return fmt.Errorf("spec.shards must be at least 1, got %d", shards)
	}
	if nodes := shards * (c.Spec.Replicas + 1); nodes > maxShardedNodes {
		return fmt.Errorf("spec.shards × (spec.replicas + 1) = %d nodes; at most %d are supported for now", nodes, maxShardedNodes)
	}
	if len(c.Name) > maxShardedNameLen {
		return fmt.Errorf("a sharded cluster's name may have at most %d characters (%q has %d), so the names of its pods and Services stay valid", maxShardedNameLen, c.Name, len(c.Name))
	}
	if c.Spec.BootstrapFromSnapshot != nil {
		return fmt.Errorf("spec.bootstrapFromSnapshot is not supported for sharded clusters yet")
	}
	return nil
}

// operatorOwnedClusterDirective reports whether a KividbConfig directive is
// one the operator sets itself on a sharded cluster (or, for
// cluster-replica-validity-factor, through spec.cluster). The
// cluster-slot-migration-* settings are left to the user: the operator
// does not set them, and the engine applies them to the next migration's
// handoff (kividbio/kividb#111).
func operatorOwnedClusterDirective(key string) bool {
	k := strings.ToLower(strings.TrimSpace(key))
	if strings.HasPrefix(k, "cluster-slot-migration-") {
		return false
	}
	if strings.HasPrefix(k, "cluster-") || strings.HasPrefix(k, "min-replicas-") || strings.HasPrefix(k, "min-slaves-") {
		return true
	}
	switch k {
	case "replicaof", "slaveof", "masterauth", "primaryauth", "masteruser", "primaryuser", "tls-cluster", "tls-replication":
		return true
	}
	return false
}

// clusterDirectives are the cluster-mode lines of a sharded cluster's
// kividb.conf. Per-pod values are not here: cluster-announce-ip and
// cluster-announce-hostname are command-line flags from the pod's own IP
// and name (see shardPodTemplate).
func clusterDirectives(c *kividbv1alpha1.KividbCluster, secrets clusterSecrets) map[string]string {
	spec := c.Spec.Cluster
	if spec == nil {
		spec = &kividbv1alpha1.ClusterModeSpec{}
	}
	timeout := int32(defaultNodeTimeoutMs)
	if spec.NodeTimeoutMs != nil {
		timeout = *spec.NodeTimeoutMs
	}
	coverage := "yes"
	if spec.RequireFullCoverage != nil && !*spec.RequireFullCoverage {
		coverage = "no"
	}
	minReplicas := int32(0)
	if spec.MinReplicasToWrite != nil {
		minReplicas = *spec.MinReplicasToWrite
	}
	maxLag := int32(defaultMinReplicasLag)
	if spec.MinReplicasMaxLagSeconds != nil {
		maxLag = *spec.MinReplicasMaxLagSeconds
	}

	d := map[string]string{
		"cluster-enabled":               "yes",
		"cluster-config-file":           "nodes.conf", // in the working directory, the data volume
		"cluster-node-timeout":          strconv.Itoa(int(timeout)),
		"cluster-require-full-coverage": coverage,
		// Nodes announce a name, not an IP, to clients: the pod's DNS name,
		// from startup, or the address of a Service the user exposed it
		// through, which the agent sets at runtime.
		"cluster-preferred-endpoint-type": "hostname",
		"min-replicas-to-write":           strconv.Itoa(int(minReplicas)),
		"min-replicas-max-lag":            strconv.Itoa(int(maxLag)),
	}
	// Only when set: engines before 1.2 do not know the directive and stop
	// at startup on it.
	if spec.ReplicaValidityFactor != nil {
		d["cluster-replica-validity-factor"] = strconv.Itoa(int(*spec.ReplicaValidityFactor))
	}
	if secrets.busSecret != "" {
		d["cluster-bus-secret"] = secrets.busSecret
	}
	if secrets.masterAuth != "" {
		d["masteruser"] = "default"
		d["masterauth"] = secrets.masterAuth
	}
	return d
}

// ---------- workloads ----------

// shardAntiAffinity spreads a shard's pods across nodes first (its master
// and replicas failing together would take its slots down), then the
// cluster's. Preferred, not required, so small clusters still schedule.
func shardAntiAffinity(c *kividbv1alpha1.KividbCluster, shard int32) *corev1.Affinity {
	term := func(weight int32, labels map[string]string) corev1.WeightedPodAffinityTerm {
		return corev1.WeightedPodAffinityTerm{
			Weight: weight,
			PodAffinityTerm: corev1.PodAffinityTerm{
				LabelSelector: &metav1.LabelSelector{MatchLabels: labels},
				TopologyKey:   "kubernetes.io/hostname",
			},
		}
	}
	return &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{
				term(100, shardSelectorLabels(c, shard)),
				term(50, selectorLabels(c)),
			},
		},
	}
}

func shardPodTemplate(c *kividbv1alpha1.KividbCluster, shard int32, kdbConfig *kividbv1alpha1.KividbConfig, aclConfig *kividbv1alpha1.KividbAclConfig, snapCfg *kividbv1alpha1.KividbSnapshotConfig) corev1.PodTemplateSpec {
	t := podTemplate(c, kdbConfig, aclConfig, snapCfg)
	t.Labels = podLabels(c, &shard)
	if c.Spec.Affinity == nil {
		t.Spec.Affinity = shardAntiAffinity(c, shard)
	}
	for i := range t.Spec.Containers {
		if t.Spec.Containers[i].Name != "kividb" {
			continue
		}
		k := &t.Spec.Containers[i]
		// Peers reach the node at its pod IP. Fixed at startup; Kubernetes
		// expands $(POD_IP) from the container's environment.
		k.Env = append(k.Env, corev1.EnvVar{
			Name:      "POD_IP",
			ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"}},
		}, corev1.EnvVar{
			Name:      "POD_NAME",
			ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}},
		})
		k.Args = append(k.Args, "--cluster-announce-ip", "$(POD_IP)")
		// Clients get the name it announces (announceName), from the start:
		// a node that announces none shows as "?" in CLUSTER SLOTS, here and
		// on its peers, until the agent sets one (#57). The agent still sets
		// an address the pod is exposed through.
		k.Args = append(k.Args, "--cluster-announce-hostname", shardPodDNSName(c, shard, "$(POD_NAME)"))
	}
	return t
}

func desiredShardStatefulSet(c *kividbv1alpha1.KividbCluster, shard int32, kdbConfig *kividbv1alpha1.KividbConfig, aclConfig *kividbv1alpha1.KividbAclConfig, snapCfg *kividbv1alpha1.KividbSnapshotConfig) *appsv1.StatefulSet {
	sts := desiredStatefulSet(c, kdbConfig, aclConfig, snapCfg)
	replicas := c.Spec.Replicas + 1
	labels := commonLabels(c)
	labels[ShardLabel] = strconv.Itoa(int(shard))
	sts.Name = shardStatefulSetName(c, shard)
	sts.Labels = labels
	sts.Spec.Replicas = &replicas
	sts.Spec.ServiceName = shardHeadlessServiceName(c, shard)
	sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: shardSelectorLabels(c, shard)}
	sts.Spec.Template = shardPodTemplate(c, shard, kdbConfig, aclConfig, snapCfg)
	return sts
}

// desiredShardPDB keeps a node drain from taking more than one of a
// shard's pods at a time.
func desiredShardPDB(c *kividbv1alpha1.KividbCluster, shard int32) *policyv1.PodDisruptionBudget {
	one := intstr.FromInt32(1)
	labels := commonLabels(c)
	labels[ShardLabel] = strconv.Itoa(int(shard))
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: shardStatefulSetName(c, shard), Namespace: c.Namespace, Labels: labels},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MaxUnavailable: &one,
			Selector:       &metav1.LabelSelector{MatchLabels: shardSelectorLabels(c, shard)},
		},
	}
}

// ---------- Services: ClusterIP only ----------

func clientPorts(c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig) []corev1.ServicePort {
	ports := []corev1.ServicePort{{Name: KividbPortName, Port: getPort(c), TargetPort: intstr.FromInt32(getPort(c))}}
	if tls := tlsServicePort(kdbConfig); tls != nil {
		ports = append(ports, *tls)
	}
	return ports
}

func clusterIPService(c *kividbv1alpha1.KividbCluster, name, kind string, shard *int32, selector map[string]string, ports []corev1.ServicePort) *corev1.Service {
	labels := commonLabels(c)
	labels[ServiceKindLabel] = kind
	if shard != nil {
		labels[ShardLabel] = strconv.Itoa(int(*shard))
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.Namespace, Labels: labels},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: selector,
			Ports:    ports,
		},
	}
}

// desiredShardedServices are a sharded cluster's Services: a headless one
// per shard (the StatefulSet's, for each pod's DNS name, and the only one
// with the agent port), one per pod, one per shard, one for the replicas
// and one for the whole cluster. All ClusterIP: the operator never
// provisions load balancers; users expose pods with Services of their own.
func desiredShardedServices(c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig) []*corev1.Service {
	ports := clientPorts(c, kdbConfig)
	var out []*corev1.Service
	for s := int32(0); s < shardCount(c); s++ {
		shard := s
		headless := desiredHeadlessService(c, kdbConfig)
		headless.Name = shardHeadlessServiceName(c, shard)
		headless.Labels[ShardLabel] = strconv.Itoa(int(shard))
		headless.Spec.Selector = shardSelectorLabels(c, shard)
		out = append(out, headless)

		out = append(out, clusterIPService(c, shardServiceName(c, shard), "shard", &shard, shardSelectorLabels(c, shard), ports))
		for n := int32(0); n <= c.Spec.Replicas; n++ {
			pod := shardPodName(c, shard, n)
			selector := selectorLabels(c)
			selector[podNameLabel] = pod
			out = append(out, clusterIPService(c, pod, "pod", &shard, selector, ports))
		}
	}
	replicaSelector := selectorLabels(c)
	replicaSelector[kividbv1alpha1.RoleLabel] = string(kividbv1alpha1.RoleReplica)
	out = append(out, clusterIPService(c, replicaServiceName(c), "replicas", nil, replicaSelector, ports))
	out = append(out, clusterIPService(c, clusterServiceName(c), "cluster", nil, selectorLabels(c), ports))
	return out
}

func (r *KividbClusterReconciler) applyService(ctx context.Context, c *kividbv1alpha1.KividbCluster, desired *corev1.Service) error {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: desired.Name, Namespace: c.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		svc.Labels = desired.Labels
		svc.Spec.Type = desired.Spec.Type
		svc.Spec.Selector = desired.Spec.Selector
		svc.Spec.Ports = desired.Spec.Ports
		svc.Spec.PublishNotReadyAddresses = desired.Spec.PublishNotReadyAddresses
		if desired.Spec.ClusterIP == corev1.ClusterIPNone {
			svc.Spec.ClusterIP = corev1.ClusterIPNone
		}
		return controllerutil.SetControllerReference(c, svc, r.scheme())
	})
	if err != nil {
		return fmt.Errorf("service %s: %w", desired.Name, err)
	}
	return nil
}

func (r *KividbClusterReconciler) reconcileShardedServices(ctx context.Context, c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig) error {
	want := map[string]bool{}
	for _, s := range desiredShardedServices(c, kdbConfig) {
		want[s.Name] = true
		if err := r.applyService(ctx, c, s); err != nil {
			return err
		}
	}
	// Services of pods and shards that are no longer wanted (replicas or
	// shards removed). Only the operator's own: a user's Service with the
	// same selector is never touched.
	var list corev1.ServiceList
	if err := r.List(ctx, &list, client.InNamespace(c.Namespace), client.MatchingLabels(selectorLabels(c))); err != nil {
		return err
	}
	for i := range list.Items {
		s := &list.Items[i]
		if want[s.Name] || !metav1.IsControlledBy(s, c) {
			continue
		}
		if err := r.Delete(ctx, s); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// ---------- bus secret ----------

// reconcileBusSecret returns the cluster-bus-secret: from
// spec.cluster.busSecretRef, or generated once into <cluster>-bus.
func (r *KividbClusterReconciler) reconcileBusSecret(ctx context.Context, c *kividbv1alpha1.KividbCluster) (string, error) {
	if c.Spec.Cluster != nil && c.Spec.Cluster.BusSecretRef != nil {
		ref := c.Spec.Cluster.BusSecretRef
		var s corev1.Secret
		if err := r.Get(ctx, client.ObjectKey{Namespace: c.Namespace, Name: ref.Name}, &s); err != nil {
			return "", fmt.Errorf("spec.cluster.busSecretRef: %w", err)
		}
		v := string(s.Data[ref.Key])
		if v == "" {
			return "", fmt.Errorf("spec.cluster.busSecretRef: Secret %s has no key %q", ref.Name, ref.Key)
		}
		return v, nil
	}
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: busSecretName(c), Namespace: c.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, s, func() error {
		if len(s.Data[busSecretKey]) == 0 {
			b := make([]byte, 32)
			if _, err := rand.Read(b); err != nil {
				return err
			}
			s.Data = map[string][]byte{busSecretKey: []byte(hex.EncodeToString(b))}
		}
		s.Labels = commonLabels(c)
		s.Type = corev1.SecretTypeOpaque
		return controllerutil.SetControllerReference(c, s, r.scheme())
	})
	if err != nil {
		return "", fmt.Errorf("bus secret: %w", err)
	}
	return string(s.Data[busSecretKey]), nil
}

// ---------- reconcile ----------

// reconcileSharded is the reconcile of a sharded cluster, after the parts
// both modes share (validation, references, the auth Secret).
//
// It creates the shards' workloads and Services, forms the cluster and
// looks after it (see cluster_form.go). Rollouts and backups of sharded
// clusters come in the next steps of 0.7.0.
//
// held, when set, is why nothing may be written (see reconcileHeld): the
// configs are nil then. A step the API server refuses skips the ones
// after it. Either way the pods are still looked after where that needs
// none of it, and the error shows on the Ready condition.
func (r *KividbClusterReconciler) reconcileSharded(ctx context.Context, c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig, aclConfig *kividbv1alpha1.KividbAclConfig, snapCfg *kividbv1alpha1.KividbSnapshotConfig, aclContent, defaultPassword string, generations authGenerations, held *heldError) (ctrl.Result, error) {
	read := c.Status.DeepCopy()
	log := logf.FromContext(ctx)
	var steps applySteps
	if held != nil {
		steps.err = held
	}
	var secrets clusterSecrets
	// "": the error already names the step (spec.cluster.busSecretRef,
	// bus secret).
	steps.run("", func() error {
		bus, err := r.reconcileBusSecret(ctx, c)
		secrets = clusterSecrets{busSecret: bus, masterAuth: defaultPassword}
		return err
	})
	// First what the KividbConfig's `dir` does (#112): while a move is held,
	// the config file keeps its `dir` and every shard's StatefulSet its
	// template.
	plan := &dataDirPlan{config: kdbConfig}
	steps.run("checking where the pods keep their files", func() error {
		var targets []stsTarget
		for s := int32(0); s < shardCount(c); s++ {
			targets = append(targets, targetOf(desiredShardStatefulSet(c, s, kdbConfig, aclConfig, snapCfg)))
		}
		p, err := r.planDataDir(ctx, c, kdbConfig, targets)
		if err == nil {
			plan = p
		}
		return err
	})
	runConfig := plan.config
	steps.run("reconciling config", func() error { return r.reconcileConfig(ctx, c, runConfig, secrets) })
	steps.run("reconciling services", func() error { return r.reconcileShardedServices(ctx, c, kdbConfig) })
	// "": the error already names the step and the shard.
	steps.run("", func() error {
		r.startRebalance(c)
		rollout := map[string]string{
			ConfigHashAnnotation:     configHash(renderKividbConfWith(c, runConfig, secrets))[:16],
			AuthGenerationAnnotation: generations.auth,
		}
		for s := int32(0); s < shardCount(c); s++ {
			if s >= targetShards(c) {
				// A shard being removed: kept up to date while it drains, never
				// made again. Its StatefulSet is deleted once its slots are out,
				// and a pass that read the cluster before that status landed
				// would otherwise create it again, with new pods and new volumes
				// (the AKS run's 4 -> 3).
				if keep, err := r.removedShardStillThere(ctx, c, s); err != nil {
					return err
				} else if !keep {
					continue
				}
			}
			if err := r.applyStatefulSet(ctx, c, desiredShardStatefulSet(c, s, runConfig, aclConfig, snapCfg), rollout, plan); err != nil {
				return fmt.Errorf("reconciling statefulset of shard %d: %w", s, err)
			}
			if err := r.applyPDB(ctx, c, desiredShardPDB(c, s)); err != nil {
				return fmt.Errorf("reconciling disruption budget of shard %d: %w", s, err)
			}
		}
		if plan.held() {
			r.rolloutHeld(c, dataDirHoldMessage(c, plan.moves, true))
		}
		return nil
	})
	// What moving slots waits for: the shards' workloads, not the backups.
	workloadsErr := steps.err
	steps.run("reconciling backup cronjob", func() error { return r.reconcileBackupCronJob(ctx, c, snapCfg) })
	// Also with no snapshotConfigRef: a record whose Job went with the
	// CronJob is failed rather than left InProgress.
	steps.run("reconciling snapshots", func() error { return r.reconcileSnapshots(ctx, c, snapshotConfigName(snapCfg)) })
	steps.run("", func() error { return r.reconcileServiceMonitor(ctx, c) })
	applyErr := steps.err
	if applyErr != nil && held == nil {
		log.Error(applyErr, "applying the cluster's objects failed")
		// held: reconcileHeld has reported it.
		r.warnOnChange(c, "ReconcileError", applyErr)
	}

	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(c.Namespace), client.MatchingLabels(selectorLabels(c))); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing pods: %w", err)
	}
	if held == nil {
		r.reconcileAclReload(ctx, c, pods.Items, aclContent, generations)
		r.reconcileAgentToken(ctx, c, pods.Items)
	}

	exposed, err := r.exposures(ctx, c)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("listing announced Services: %w", err)
	}
	observed := r.observeShardedPods(ctx, c, pods.Items)
	// First: a master that restarted with less than its replica holds is a
	// race against the replica's next full-sync attempt.
	restarted := r.reconcileRestartedMasters(ctx, c, observed)
	var acted bool
	var topoErr error
	// The topology points nodes at spec.port: not while the pods, held
	// back from rolling, are on another.
	if held == nil || listensOn(pods.Items, getPort(c)) {
		acted, topoErr = r.reconcileClusterTopology(ctx, c, observed, exposed)
	}
	acted = acted || restarted
	if topoErr != nil {
		log.Error(topoErr, "cluster topology")
	}
	r.labelShardedRoles(ctx, observed)
	if r.reconcileShardStepDown(ctx, c, observed) {
		acted = true
	}
	// Moving slots waits for the shards' workloads to be applied.
	if workloadsErr == nil && r.reconcileRebalance(ctx, c, observed) {
		acted = true
	}
	// A password change restarts pods only once the ones still on the
	// previous password accept the new one (see auth_overlap.go).
	if held == nil && (!r.reconcileAuthOverlap(ctx, c, pods.Items, generations) || r.reconcileShardedRollout(ctx, c, read, observed, kdbConfig)) {
		acted = true
	}

	if cond := exposureCondition(c, exposed); cond != nil {
		setCondition(&c.Status.Conditions, *cond)
	} else {
		removeCondition(&c.Status.Conditions, "ExternallyAccessible")
	}
	if cond := r.switchoverCondition(c); cond != nil {
		setCondition(&c.Status.Conditions, *cond)
	} else {
		removeCondition(&c.Status.Conditions, "ShardSwitchover")
	}
	if cond := r.restartedMasterCondition(c); cond != nil {
		setCondition(&c.Status.Conditions, *cond)
	} else {
		removeCondition(&c.Status.Conditions, MasterRestartedEmptyCondition)
	}
	if held == nil {
		r.notePersistence(c, kdbConfig)
	}
	phase, err := r.updateShardedStatus(ctx, c, read, observed, topoErr, applyErr)
	if errors.Is(err, errStaleStatus) {
		logf.FromContext(ctx).V(1).Info("status changed since this pass read it; looking again")
		return ctrl.Result{RequeueAfter: shardedFormingInterval}, nil
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("updating status: %w", err)
	}
	r.clearShardStepDowns(ctx, observed)
	if acted || topoErr != nil || applyErr != nil || phase != kividbv1alpha1.PhaseRunning {
		return ctrl.Result{RequeueAfter: shardedFormingInterval}, nil
	}
	return ctrl.Result{RequeueAfter: reconcileInterval}, nil
}

// removedShardStillThere reports whether the StatefulSet of shard s, one
// past spec.shards, exists and is not being deleted.
func (r *KividbClusterReconciler) removedShardStillThere(ctx context.Context, c *kividbv1alpha1.KividbCluster, s int32) (bool, error) {
	var sts appsv1.StatefulSet
	err := r.Get(ctx, client.ObjectKey{Namespace: c.Namespace, Name: shardStatefulSetName(c, s)}, &sts)
	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("reading the StatefulSet of shard %d: %w", s, err)
	}
	return sts.DeletionTimestamp == nil, nil
}

// shardedFormingInterval is how soon a sharded cluster that is forming, or
// not healthy, is looked at again.
const shardedFormingInterval = 3 * time.Second

func (r *KividbClusterReconciler) applyPDB(ctx context.Context, c *kividbv1alpha1.KividbCluster, desired *policyv1.PodDisruptionBudget) error {
	pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: desired.Name, Namespace: c.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, pdb, func() error {
		pdb.Labels = desired.Labels
		pdb.Spec.MaxUnavailable = desired.Spec.MaxUnavailable
		pdb.Spec.Selector = desired.Spec.Selector
		return controllerutil.SetControllerReference(c, pdb, r.scheme())
	})
	return err
}

// applyErr is why the cluster's objects were not all applied: the cluster
// is not Ready then, even if its pods are.
func (r *KividbClusterReconciler) updateShardedStatus(ctx context.Context, c *kividbv1alpha1.KividbCluster, read *kividbv1alpha1.KividbClusterStatus, pods []*shardPod, topoErr, applyErr error) (kividbv1alpha1.ClusterPhase, error) {
	before := append([]kividbv1alpha1.ShardStatus(nil), c.Status.Shards...)
	phase, reason, message := shardedStatus(c, pods)
	r.noteShardFailovers(c, before, pods)
	c.Status.Phase = phase
	c.Status.ObservedGeneration = c.Generation

	cond := metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: c.Generation,
	}
	if phase == kividbv1alpha1.PhaseRunning {
		cond.Status = metav1.ConditionTrue
	}
	var held *heldError
	switch {
	case errors.As(applyErr, &held):
		cond.Status = metav1.ConditionFalse
		cond.Reason = held.reason
		cond.Message = applyErr.Error()
	case applyErr != nil:
		cond.Status = metav1.ConditionFalse
		cond.Reason = "ReconcileError"
		cond.Message = applyErr.Error()
	case topoErr != nil && phase != kividbv1alpha1.PhaseRunning:
		cond.Reason = "ReconcileError"
		cond.Message = topoErr.Error()
	}
	setCondition(&c.Status.Conditions, cond)
	return phase, r.writeStatus(ctx, c, read)
}

// errStaleStatus: a newer pass wrote the status after this one read it.
var errStaleStatus = errors.New("the status changed since this pass read it")

// writeStatus writes c's status, worked out from read. On a conflict, if
// the latest status is still read (the spec or a label changed), the same
// status goes onto the latest version. If a newer pass wrote the status
// meanwhile (the object read from the cache was a version behind), this
// one is stale, and writing it would undo that pass's work, a finished
// rebalance say: errStaleStatus, and the next pass starts from the new one.
func (r *KividbClusterReconciler) writeStatus(ctx context.Context, c *kividbv1alpha1.KividbCluster, read *kividbv1alpha1.KividbClusterStatus) error {
	err := r.Status().Update(ctx, c)
	for try := 0; try < 3 && apierrors.IsConflict(err); try++ {
		time.Sleep(time.Duration(try+1) * 100 * time.Millisecond) // the cache catching up
		var latest kividbv1alpha1.KividbCluster
		if err = r.Get(ctx, client.ObjectKeyFromObject(c), &latest); err != nil {
			return err
		}
		if !equality.Semantic.DeepEqual(latest.Status, *read) {
			return errStaleStatus
		}
		latest.Status = *c.Status.DeepCopy()
		if err = r.Status().Update(ctx, &latest); err == nil {
			c.ResourceVersion = latest.ResourceVersion
		}
	}
	return err
}
