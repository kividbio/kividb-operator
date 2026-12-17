package controller

import (
	"fmt"
	"sort"
	"strconv"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func getPort(c *kividbv1alpha1.KividbCluster) int32 {
	if c.Spec.Port == 0 {
		return 6380
	}
	return c.Spec.Port
}

// resolveImage returns spec.image verbatim if set, otherwise
// DefaultKividbImage. The operator never derives or modifies an image
// reference from spec.variant -- variant is informational only (it tells
// the operator whether to wire up TLS/Lua-related configuration), not an
// instruction to pick a different tag. Picking an image that actually
// matches the declared variant is the caller's responsibility; see the
// VariantGuidance/TLSVariantMismatch Events emitted in
// kividbcluster_controller.go for the guidance surfaced back to the user
// on a likely mismatch.
func resolveImage(c *kividbv1alpha1.KividbCluster) string {
	if c.Spec.Image != "" {
		return c.Spec.Image
	}
	return DefaultKividbImage
}

// defaultAgentImage is the agent image of a KividbCluster that names none:
// DefaultAgentImage, unless the manager was started with
// --default-agent-image (the chart passes its agent.image there).
var defaultAgentImage = DefaultAgentImage

// SetDefaultAgentImage makes image the agent image of every KividbCluster
// that does not set spec.agentImage. Empty keeps DefaultAgentImage.
func SetDefaultAgentImage(image string) {
	if image == "" {
		image = DefaultAgentImage
	}
	defaultAgentImage = image
}

// dataDirContainerName is the init container that makes a KividbConfig
// `dir` under the volume (see podTemplate).
const dataDirContainerName = "data-dir"

// engineDirEnv is the agent's variable for the engine's --dir (#112), set
// on the pod templates that pass one: the directory a backup packs when
// the engine will not say (CONFIG GET dir refused).
const engineDirEnv = "ENGINE_DIR"

// podDataDir is the directory a pod made from spec has its engine keep its
// files in (#112): its data-dir init container's --data-dir, or the
// engine's --dir, or DataDir with neither. For a pod template this
// operator renders, that is its KividbConfig's `dir` (engineDataDir). For
// a pod, specDataDir says whether its spec says so at all.
func podDataDir(spec *corev1.PodSpec) string {
	if dir, ok := specDataDir(spec); ok {
		return dir
	}
	return DataDir
}

// specDataDir is the directory spec has its engine keep its files in, and
// whether spec says: through the data-dir init container or the engine's
// --dir. A pod with neither (one made by operator 0.7.1 or earlier, or one
// whose `dir` is DataDir) has its engine take `dir` from its config file,
// as that file was when the engine last started: spec alone does not say
// where that is (see podEngineDir).
func specDataDir(spec *corev1.PodSpec) (string, bool) {
	for _, ic := range spec.InitContainers {
		if ic.Name != dataDirContainerName {
			continue
		}
		if v, ok := argValue(ic.Args, "--data-dir"); ok {
			return v, true
		}
	}
	for _, ct := range spec.Containers {
		if ct.Name != kividbContainerName {
			continue
		}
		if v, ok := argValue(ct.Args, "--dir"); ok {
			return v, true
		}
	}
	return "", false
}

// argValue is the value after the last flag in args, if any.
func argValue(args []string, flag string) (string, bool) {
	v, ok := "", false
	for i, a := range args {
		if a == flag && i+1 < len(args) {
			v, ok = args[i+1], true
		}
	}
	return v, ok
}

// setPodDataDir has the engine of a pod made from spec keep its files in
// dir, replacing what spec says about it (#112): `--dir dir` on the
// engine's command line, which wins over its config file, so an engine
// that restarts in its pod keeps it whatever the KividbConfig says by
// then; for a dir under DataDir, the data-dir init container, which makes
// it before the engine starts (the engine does not, and exits at once on
// a new volume: "Can't chdir to 'sub'"), and the agent's ENGINE_DIR.
// podTemplate calls it only for a `dir` that is a strict subdirectory of
// the volume, so every other pod template is as before. (A StatefulSet
// held on a `dir` change keeps its template whole: see planDataDir.)
func setPodDataDir(c *kividbv1alpha1.KividbCluster, spec *corev1.PodSpec, dir string) {
	inits := spec.InitContainers[:0:0]
	for _, ic := range spec.InitContainers {
		if ic.Name != dataDirContainerName {
			inits = append(inits, ic)
		}
	}
	if dir != DataDir {
		// With the volume's group and mode, and nothing done once it is
		// there, as on a cluster that has run with it.
		inits = append([]corev1.Container{{
			Name:            dataDirContainerName,
			Image:           agentImage(c),
			ImagePullPolicy: pullPolicyOrDefault(c.Spec.ImagePullPolicy),
			Args:            []string{"make-data-dir", "--volume", DataDir, "--data-dir", dir},
			Resources:       c.Spec.AgentResources,
			// Why it failed is its termination message, in the pod's status.
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			VolumeMounts:             []corev1.VolumeMount{{Name: "data", MountPath: DataDir}},
		}}, inits...)
	}
	if len(inits) == 0 {
		inits = nil
	}
	spec.InitContainers = inits

	for i := range spec.Containers {
		ct := &spec.Containers[i]
		switch ct.Name {
		case kividbContainerName:
			args := make([]string, 0, len(ct.Args)+2)
			for j := 0; j < len(ct.Args); j++ {
				if ct.Args[j] == "--dir" && j+1 < len(ct.Args) {
					j++
					continue
				}
				args = append(args, ct.Args[j])
			}
			ct.Args = append(args, "--dir", dir)
		case "agent":
			env := make([]corev1.EnvVar, 0, len(ct.Env)+1)
			for _, e := range ct.Env {
				if e.Name != engineDirEnv {
					env = append(env, e)
				}
			}
			if dir != DataDir {
				env = append(env, corev1.EnvVar{Name: engineDirEnv, Value: dir})
			}
			ct.Env = env
		}
	}
}

func agentImage(c *kividbv1alpha1.KividbCluster) string {
	if c.Spec.AgentImage != "" {
		return c.Spec.AgentImage
	}
	return defaultAgentImage
}

func exporterImage(c *kividbv1alpha1.KividbCluster) string {
	if c.Spec.ExporterImage != "" {
		return c.Spec.ExporterImage
	}
	return DefaultExporterImage
}

func gracePeriod(c *kividbv1alpha1.KividbCluster) *int64 {
	if c.Spec.TerminationGracePeriodSeconds != nil {
		return c.Spec.TerminationGracePeriodSeconds
	}
	def := int64(60)
	return &def
}

// preStopHold is how many seconds a stopping master's preStop hook waits,
// at most, for the operator to hand its role to a replica: a third of the
// grace period, between 5 and 30 s. The rest of the grace period is the
// engine's, for its snapshot on shutdown. A handover takes well under the
// switchover's own bound (switchoverCatchUpTimeout, 5 s), and starts as
// soon as the operator sees the pod's deletion.
func preStopHold(c *kividbv1alpha1.KividbCluster) int64 {
	hold := *gracePeriod(c) / 3
	return min(max(hold, 5), 30)
}

// preStopHook is both containers' preStop hook: the agent's /prestop,
// which returns at once unless kividb is a master with replicas attached
// (see cmd/agent/probes.go).
func preStopHook() *corev1.Lifecycle {
	return &corev1.Lifecycle{
		PreStop: &corev1.LifecycleHandler{
			HTTPGet: &corev1.HTTPGetAction{Path: "/prestop", Port: intstr.FromInt(AgentPort)},
		},
	}
}

// The kividb container's probes.
//
// Liveness fails only after 9 consecutive failures 10 s apart, each
// allowing 5 s for an answer: an engine that has answered nothing for about
// 90 s. That is long, on purpose:
//
//   - /livez counts any reply, LOADING and BUSY included, so an engine that
//     is merely slow -- under heavy load, loading a full sync, running a
//     long script or a save -- still passes; a probe fails only when no
//     reply comes back at all.
//   - A hung master must be failed over before it is restarted. The pod
//     turns unready within 15 s (readiness: 3 failures, 5 s apart) and the
//     operator fails over once it has been unready for
//     spec.failover.unhealthyThresholdSeconds (30 s by default). Restarted
//     sooner, it would come back as the master from its last snapshot and
//     be resynced to its replicas -- the very loss the failover avoids. At
//     90 s it comes back after the failover, and rejoins as a replica.
//   - The agent proxies the probe, so an agent that is restarting does not
//     take kividb down with it: its own liveness restarts it well within
//     the 90 s.
//
// Until the engine has answered once, the startup probe stands in for
// liveness: an engine loading a large dataset at startup does not listen
// yet, and is given up to 30 minutes.
func kividbLivenessProbe() *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler:     corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/livez", Port: intstr.FromInt(AgentPort)}},
		PeriodSeconds:    10,
		TimeoutSeconds:   5,
		FailureThreshold: 9,
	}
}

func kividbStartupProbe() *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler:     corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/livez", Port: intstr.FromInt(AgentPort)}},
		PeriodSeconds:    10,
		TimeoutSeconds:   5,
		FailureThreshold: 180,
	}
}

// desiredPDB keeps a node drain, or any other eviction, from taking more
// than one pod of a replicated cluster at a time, as each shard's budget
// does in a sharded cluster. An evicted master still hands its role over
// before it stops (see reconcileHandover).
func desiredPDB(c *kividbv1alpha1.KividbCluster) *policyv1.PodDisruptionBudget {
	one := intstr.FromInt32(1)
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: statefulSetName(c), Namespace: c.Namespace, Labels: commonLabels(c)},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MaxUnavailable: &one,
			Selector:       &metav1.LabelSelector{MatchLabels: selectorLabels(c)},
		},
	}
}

// defaultAntiAffinity spreads pods of the same cluster across nodes on a
// best-effort basis when the user hasn't set their own Affinity. This is a
// *preferred* rule (not required) so single-node dev/test clusters still
// schedule successfully.
func defaultAntiAffinity(c *kividbv1alpha1.KividbCluster) *corev1.Affinity {
	return &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{
				{
					Weight: 100,
					PodAffinityTerm: corev1.PodAffinityTerm{
						LabelSelector: &metav1.LabelSelector{MatchLabels: selectorLabels(c)},
						TopologyKey:   "kubernetes.io/hostname",
					},
				},
			},
		},
	}
}

// agentTokenEnv is AGENT_TOKEN from the cluster's auth Secret, for the
// agent (which requires it) and the backup Job (which sends it).
func agentTokenEnv(c *kividbv1alpha1.KividbCluster) corev1.EnvVar {
	return corev1.EnvVar{
		Name: agentapi.TokenEnv,
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: secretName(c)},
				Key:                  agentapi.TokenSecretKey,
			},
		},
	}
}

func agentEnv(c *kividbv1alpha1.KividbCluster, aclConfig *kividbv1alpha1.KividbAclConfig, snapCfg *kividbv1alpha1.KividbSnapshotConfig) []corev1.EnvVar {
	env := []corev1.EnvVar{
		{Name: "KIVIDB_ADDR", Value: fmt.Sprintf("127.0.0.1:%d", getPort(c))},
		{Name: "AGENT_PORT", Value: fmt.Sprintf("%d", AgentPort)},
		{Name: "DATA_DIR", Value: DataDir},
		{Name: "ACL_FILE", Value: AclDir + "/" + AclFileName},
		{Name: "CLUSTER_NAME", Value: c.Name},
		{
			// Part of backup keys: same-named clusters in two namespaces
			// may share a bucket and path prefix.
			Name: "POD_NAMESPACE",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
			},
		},
		{
			Name: "POD_NAME",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
			},
		},
		{
			Name: "POD_IP",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"},
			},
		},
		agentTokenEnv(c),
		{Name: agentapi.PreStopTimeoutEnv, Value: strconv.FormatInt(preStopHold(c), 10)},
	}

	if ref := defaultUserPasswordRef(aclConfig); ref != nil {
		env = append(env, corev1.EnvVar{
			Name: "KIVIDB_AUTH_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: ref.Name},
					Key:                  ref.Key,
				},
			},
		})
	}

	if snapCfg != nil {
		s3 := snapCfg.Spec.S3
		accessKeyKey, secretKeyKey := s3CredentialKeys(s3.CredentialsSecretRef)
		env = append(env,
			corev1.EnvVar{Name: "S3_ENDPOINT", Value: s3.Endpoint},
			corev1.EnvVar{Name: "S3_BUCKET", Value: s3.Bucket},
			corev1.EnvVar{Name: "S3_REGION", Value: s3.Region},
			corev1.EnvVar{Name: "S3_PATH_PREFIX", Value: s3.PathPrefix},
			corev1.EnvVar{Name: "S3_FORCE_PATH_STYLE", Value: fmt.Sprintf("%t", s3.ForcePathStyle)},
			corev1.EnvVar{Name: "S3_INSECURE_SKIP_TLS_VERIFY", Value: fmt.Sprintf("%t", s3.InsecureSkipTLSVerify)},
			corev1.EnvVar{Name: "S3_RETENTION", Value: fmt.Sprintf("%d", snapCfg.Spec.Retention)},
			corev1.EnvVar{
				Name: "S3_ACCESS_KEY_ID",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: s3.CredentialsSecretRef.Name},
						Key:                  accessKeyKey,
					},
				},
			},
			corev1.EnvVar{
				Name: "S3_SECRET_ACCESS_KEY",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: s3.CredentialsSecretRef.Name},
						Key:                  secretKeyKey,
					},
				},
			},
		)
	}

	return env
}

// exporterEnv configures oliver006/redis_exporter to talk to the local
// kividb container. redis_exporter reads its target and credentials from
// plain env vars (no CLI flags required), and authenticates the same way
// the agent sidecar does -- via the default ACL user's password, if one
// is configured.
func exporterEnv(c *kividbv1alpha1.KividbCluster, aclConfig *kividbv1alpha1.KividbAclConfig) []corev1.EnvVar {
	env := []corev1.EnvVar{
		{Name: "REDIS_ADDR", Value: fmt.Sprintf("redis://127.0.0.1:%d", getPort(c))},
		{Name: "REDIS_EXPORTER_WEB_LISTEN_ADDRESS", Value: fmt.Sprintf(":%d", ExporterPort)},
	}
	if ref := defaultUserPasswordRef(aclConfig); ref != nil {
		// REDIS_USER makes the exporter log in with AUTH default <password>
		// rather than AUTH <password>, which engine 1.2 refuses while the
		// default user has no password (kividbio/kividb#135), as during a
		// password removal that this pod's Secret has not caught up with.
		env = append(env, corev1.EnvVar{Name: "REDIS_USER", Value: "default"})
		env = append(env, corev1.EnvVar{
			Name: "REDIS_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: ref.Name},
					Key:                  ref.Key,
				},
			},
		})
	}
	return env
}

// operatorPodLabels are the labels a pod always gets from the operator,
// whatever spec.podLabels says: selectorLabels, and on a shard's pods
// (shard non-nil) ShardLabel. app.kubernetes.io/managed-by is not one:
// nothing selects pods by it, so spec.podLabels may set it.
func operatorPodLabels(c *kividbv1alpha1.KividbCluster, shard *int32) map[string]string {
	labels := selectorLabels(c)
	if shard != nil {
		labels[ShardLabel] = strconv.Itoa(int(*shard))
	}
	return labels
}

// podLabels gives the labels of a pod template, a shard's (shard
// non-nil) or a replicated cluster's: commonLabels, then spec.podLabels,
// then operatorPodLabels, which win, so the template always matches the
// StatefulSet's selector (the API server refuses one that does not).
// RoleLabel is never taken from spec.podLabels: the controller sets it on
// each live pod (see podTemplate). Every other key is the user's to set.
// Every pod template's labels come from here, so that order cannot drift;
// ignoredPodLabels names the keys it leaves out.
func podLabels(c *kividbv1alpha1.KividbCluster, shard *int32) map[string]string {
	labels := commonLabels(c)
	for k, v := range c.Spec.PodLabels {
		if k != kividbv1alpha1.RoleLabel {
			labels[k] = v
		}
	}
	for k, v := range operatorPodLabels(c, shard) {
		labels[k] = v
	}
	return labels
}

// ignoredPodLabels lists, sorted, the keys of spec.podLabels the pods do
// not get as given: RoleLabel; one of selectorLabels set to another
// value; and, on a sharded cluster, ShardLabel, which each shard's pods
// get their own value of. A key set to the operator's own value changes
// nothing, and is not listed.
func ignoredPodLabels(c *kividbv1alpha1.KividbCluster) []string {
	own := selectorLabels(c)
	var keys []string
	for k, v := range c.Spec.PodLabels {
		ownV, ok := own[k]
		if k == kividbv1alpha1.RoleLabel || (ok && ownV != v) || (k == ShardLabel && isSharded(c)) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

func podTemplate(c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig, aclConfig *kividbv1alpha1.KividbAclConfig, snapCfg *kividbv1alpha1.KividbSnapshotConfig) corev1.PodTemplateSpec {
	labels := podLabels(c, nil)
	// RoleLabel starts unset; the controller assigns it once the pod is
	// Ready and a role has been decided (see internal/controller/failover.go).
	// It is intentionally omitted from the template so StatefulSet's
	// pod-template-hash-style reconciliation never fights the controller
	// over it -- the controller patches it directly on the live Pod object.

	affinity := c.Spec.Affinity
	if affinity == nil {
		affinity = defaultAntiAffinity(c)
	}

	port := getPort(c)

	volumeMounts := []corev1.VolumeMount{
		{Name: "data", MountPath: DataDir},
		{Name: "config", MountPath: ConfigDir},
		{Name: "acl", MountPath: AclDir},
	}

	volumes := []corev1.Volume{
		{
			Name: "config",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: configSecretName(c)},
			},
		},
		{
			Name: "acl",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: secretName(c)},
			},
		},
	}

	kividbArgs := []string{"--configfile", ConfigDir + "/" + ConfigFileName}
	kividbPorts := []corev1.ContainerPort{
		{Name: KividbPortName, ContainerPort: port},
	}

	if tls := kividbTLSSpec(kdbConfig); tls != nil && tls.Enabled {
		certKey, keyKey, caKey := tlsSecretKeys(tls.CertSecretRef)
		items := []corev1.KeyToPath{
			{Key: certKey, Path: "tls.crt"},
			{Key: keyKey, Path: "tls.key"},
		}
		hasCA := caKey != ""
		if hasCA {
			items = append(items, corev1.KeyToPath{Key: caKey, Path: "ca.crt"})
		}
		volumes = append(volumes, corev1.Volume{
			Name: "tls",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: tls.CertSecretRef.Name, Items: items},
			},
		})
		volumeMounts = append(volumeMounts, corev1.VolumeMount{Name: "tls", MountPath: TLSDir, ReadOnly: true})

		tlsPort := tls.Port
		if tlsPort == 0 {
			tlsPort = 6443
		}
		// The TLS settings go both into kividb.conf and on the command
		// line. Engines from 1.1.0 read tls-port / tls-cert-file /
		// tls-key-file / tls-ca-cert-file from the config file; older ones
		// did not apply them from there (on v1.0.2-tls the file was
		// accepted and no TLS listener came up), while the same settings
		// as flags work on every version, so the flags stay until those
		// engines are no longer supported. Engine 1.2 also reloads the
		// certificate files with CONFIG SET, without a restart
		// (kividbio/kividb#156); the operator does not use that yet, so a
		// renewed certificate takes effect when the pod restarts.
		kividbArgs = append(kividbArgs,
			"--tls-port", strconv.Itoa(int(tlsPort)),
			"--tls-cert-file", TLSDir+"/tls.crt",
			"--tls-key-file", TLSDir+"/tls.key",
		)
		if hasCA {
			kividbArgs = append(kividbArgs, "--tls-ca-cert-file", TLSDir+"/ca.crt")
		}
		kividbPorts = append(kividbPorts, corev1.ContainerPort{Name: "tls", ContainerPort: tlsPort})
	}

	kividbContainer := corev1.Container{
		Name:            "kividb",
		Image:           resolveImage(c),
		ImagePullPolicy: pullPolicyOrDefault(c.Spec.ImagePullPolicy),
		Args:            kividbArgs,
		WorkingDir:      DataDir,
		Ports:           kividbPorts,
		Resources:       c.Spec.Resources,
		VolumeMounts:    volumeMounts,
		// Liveness asks the engine to answer, through the agent's /livez: a
		// deadlocked engine accepts TCP connections and answers nothing, so
		// a TCP probe never restarts it. See kividbLivenessProbe for the numbers.
		StartupProbe:  kividbStartupProbe(),
		LivenessProbe: kividbLivenessProbe(),
		Lifecycle:     preStopHook(),
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromInt(AgentPort)},
			},
			InitialDelaySeconds: 5,
			PeriodSeconds:       5,
			FailureThreshold:    3,
		},
	}

	agentContainer := corev1.Container{
		Name:            "agent",
		Image:           agentImage(c),
		ImagePullPolicy: pullPolicyOrDefault(c.Spec.ImagePullPolicy),
		Args:            []string{"serve"},
		Env:             agentEnv(c, aclConfig, snapCfg),
		Resources:       c.Spec.AgentResources,
		Ports: []corev1.ContainerPort{
			{Name: AgentPortName, ContainerPort: AgentPort},
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: "data", MountPath: DataDir},
			// Read-only, and only so the agent can report the mounted ACL
			// file's hash in /status (see reconcileAclReload).
			{Name: "acl", MountPath: AclDir, ReadOnly: true},
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt(AgentPort)}},
			InitialDelaySeconds: 5,
			PeriodSeconds:       10,
		},
		// The kubelet stops both containers at once: the agent waits too,
		// so it is there to answer the kividb container's hook and the
		// operator while the master role moves.
		Lifecycle: preStopHook(),
	}

	// The readiness probe on the kividb container itself intentionally
	// checks the *agent's* /readyz, since kividb ships no HTTP endpoint of
	// its own; /readyz performs a real RESP PING (and AUTHs first if
	// KIVIDB_AUTH_PASSWORD is set) against 127.0.0.1 from inside the same
	// pod network namespace, so it is equivalent to probing kividb
	// directly.

	containers := []corev1.Container{kividbContainer, agentContainer}
	if c.Spec.Monitoring.Enabled {
		containers = append(containers, corev1.Container{
			Name:            "redis-exporter",
			Image:           exporterImage(c),
			ImagePullPolicy: pullPolicyOrDefault(c.Spec.ImagePullPolicy),
			Env:             exporterEnv(c, aclConfig),
			Resources:       c.Spec.ExporterResources,
			Ports: []corev1.ContainerPort{
				{Name: ExporterPortName, ContainerPort: ExporterPort},
			},
			LivenessProbe: &corev1.Probe{
				ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/health", Port: intstr.FromInt(ExporterPort)}},
				InitialDelaySeconds: 5,
				PeriodSeconds:       15,
			},
		})
	}

	t := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      labels,
			Annotations: c.Spec.PodAnnotations,
		},
		Spec: corev1.PodSpec{
			Containers:                containers,
			Volumes:                   volumes,
			Tolerations:               c.Spec.Tolerations,
			NodeSelector:              c.Spec.NodeSelector,
			Affinity:                  affinity,
			TopologySpreadConstraints: c.Spec.TopologySpreadConstraints,
			PriorityClassName:         c.Spec.PriorityClassName,
			ImagePullSecrets:          c.Spec.ImagePullSecrets,
			// kividb's own image runs as a non-root "kividb" user (see its
			// Dockerfile: `useradd -ms /bin/bash kividb`), whose UID is
			// whatever useradd happened to assign -- not something this
			// operator can know or pin. A freshly provisioned PVC is
			// root-owned, so without fsGroup here kividb gets a hard
			// "Permission denied" the first time it tries to SAVE/BGSAVE
			// (confirmed live: `/data/repl_fullsync.kdb.tmp: Permission
			// denied (os error 13)`). Setting fsGroup makes every
			// container in the pod -- including the distroless, UID-65532
			// agent sidecar, which also needs to read these files to
			// upload backups -- a supplementary member of this group,
			// and the volume's group ownership/permissions get set to
			// match on mount, regardless of each container's own UID.
			SecurityContext: &corev1.PodSecurityContext{
				FSGroup: int64Ptr(DataVolumeFSGroup),
			},
			TerminationGracePeriodSeconds: gracePeriod(c),
		},
	}
	// The engine's `dir`, when the KividbConfig puts it in a strict
	// subdirectory of the volume (#112): on its command line, made by an
	// init container before it starts, and told to the agent (see
	// setPodDataDir). Every other pod template is as before, so an
	// operator upgrade restarts no other cluster.
	if dir := engineDataDir(kdbConfig); dir != DataDir {
		setPodDataDir(c, &t.Spec, dir)
	}
	return t
}

func pullPolicyOrDefault(p corev1.PullPolicy) corev1.PullPolicy {
	if p == "" {
		return corev1.PullIfNotPresent
	}
	return p
}

func desiredStatefulSet(c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig, aclConfig *kividbv1alpha1.KividbAclConfig, snapCfg *kividbv1alpha1.KividbSnapshotConfig) *appsv1.StatefulSet {
	replicas := desiredSTSReplicas(c) // +1 for the master, or 0 while bootstrapping
	accessModes := c.Spec.Storage.AccessModes
	if len(accessModes) == 0 {
		accessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	}

	pvc := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Labels: commonLabels(c)},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      accessModes,
			StorageClassName: c.Spec.Storage.StorageClassName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse(c.Spec.Storage.Size),
				},
			},
		},
	}

	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      statefulSetName(c),
			Namespace: c.Namespace,
			Labels:    commonLabels(c),
		},
		Spec: appsv1.StatefulSetSpec{
			ServiceName:          headlessServiceName(c),
			Replicas:             &replicas,
			PodManagementPolicy:  appsv1.ParallelPodManagement,
			Selector:             &metav1.LabelSelector{MatchLabels: selectorLabels(c)},
			Template:             podTemplate(c, kdbConfig, aclConfig, snapCfg),
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{pvc},
			// Pods are moved onto a changed template by reconcileRollout,
			// not by the StatefulSet controller; see there for why.
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
				Type: appsv1.OnDeleteStatefulSetStrategyType,
			},
		},
	}
}

// previousAgentTokenEnv is AGENT_TOKEN_PREVIOUS from the cluster's auth
// Secret, for the backup Job: the token the cluster's agents may still
// require for about a minute after it changed (see
// agentapi.PreviousTokenSecretKey). Optional: mostly there is none. A
// secretKeyRef, as AGENT_TOKEN is, so that no token is ever written into
// the Job's spec.
func previousAgentTokenEnv(c *kividbv1alpha1.KividbCluster) corev1.EnvVar {
	optional := true
	return corev1.EnvVar{
		Name: agentapi.PreviousTokenEnv,
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: secretName(c)},
				Key:                  agentapi.PreviousTokenSecretKey,
				Optional:             &optional,
			},
		},
	}
}
