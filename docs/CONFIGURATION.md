# Field reference

Group/version: `kividb.io/v1alpha1`. Six kinds, all namespaced:

| Kind | Short name | Purpose |
|---|---|---|
| [`KividbCluster`](#kividbcluster) | `kdb` | The cluster itself: topology, storage, scheduling, Services, monitoring, failover. References the three kinds below by name. |
| [`KividbConfig`](#kividbconfig) | `kdbc` | Reusable `kividb.conf` directives + TLS settings. |
| [`KividbAclConfig`](#kividbaclconfig) | `kdbacl` | Reusable ACL users / `requirepass`. |
| [`KividbSnapshotConfig`](#kividbsnapshotconfig) | `kdbsc` | Reusable backup schedule, S3 destination, and retention policy. |
| [`KividbSnapshot`](#kividbsnapshot-read-only) | `kdbs` | Operator-created record of one backup run. Read-only. |
| [`KividbDbOps`](#kividbdbops) | `kdbops` | One operation on a cluster: a rolling restart. |

This split mirrors StackGres's `SGCluster` / `SGPostgresConfig` /
`SGObjectStorage` model: configuration, ACLs, and backup destinations are
independent objects you create once and reference by name from any number
of clusters, instead of fields embedded on the cluster itself. None of
this configuration lives in a ConfigMap or Secret you manage by hand — the
operator renders those from these CRDs and owns them entirely.

See [config/samples/](../config/samples/) for complete, applyable
examples of every kind below, including a full multi-CRD cluster and a
TLS-enabled one.

## KividbCluster

All fields below are under `spec:` unless stated otherwise.

### Core

| Field | Type | Default | Notes |
|---|---|---|---|
| `shards` | int32 | unset | Makes the cluster **sharded**: that many shards in kividb's cluster mode. See [Sharded clusters](#sharded-clusters-shards). Set or left unset only when the cluster is created. |
| `replicas` | int32 | `2` | Replica pods **in addition to** each master: beside the single master (total pods = `replicas + 1`), or in each shard (total = `shards × (replicas + 1)`). |
| `image` | string | `docker.io/kividb/kividb:v1.3.0` | Explicit kividb container image, e.g. `docker.io/kividb/kividb:v1.3.0` or `docker.io/kividb/kividb:v1.3.0-tls` (the same tags are on `ghcr.io/kividbio/kividb`). Used verbatim — see [Image and variant](#image-and-variant) for why the operator never constructs or modifies this value itself. |
| `variant` | string | `standard` | One of `standard`, `tls`, `lua`, `full`. See [Image and variant](#image-and-variant) — informational only, does not affect which image gets pulled. |
| `imagePullPolicy` | string | `IfNotPresent` | `Always`, `IfNotPresent`, or `Never`. |
| `imagePullSecrets` | `[]LocalObjectReference` | — | Standard Kubernetes image pull secrets. |
| `agentImage` | string | the operator's bundled agent image | Override only if you build your own agent image. |
| `exporterImage` | string | `oliver006/redis_exporter:v1.66.0` | Only used when `monitoring.enabled: true`. See [`monitoring`](#monitoring). |
| `port` | int32 | `6380` | RESP port, 1-65535 (0 or unset: 6380). Also written into the rendered `kividb.conf` as `port`. Not the agent's port (8081), nor the exporter's (9121) when `monitoring.enabled`; at most 55535 in a sharded cluster, whose cluster bus listens on `port` + 10000. |
| `terminationGracePeriodSeconds` | int64 | `60` | kividb snapshots on SIGTERM; keep this comfortably above your data size's `SAVE` time. A stopping master first uses up to a third of it (5 to 30 s) to hand its role to a replica, see [Switchovers](#switchovers-and-stopping-a-master). On engine 1.2, a master that still has replicas then waits up to `shutdown-timeout` (10 s) for them to read its last writes before it saves. |

### Image and variant

`image` is the **only** field that determines which container actually
runs — the operator uses it verbatim and never constructs, guesses, or
modifies it. Leave it unset to use the release default
(`docker.io/kividb/kividb:v1.3.0` for operator 0.7.2); set it explicitly
to pin a different tag or variant:

```yaml
spec:
  image: docker.io/kividb/kividb:v1.3.0-tls
```

To move to a later version, just change this value — same as any other
Kubernetes Deployment/StatefulSet image bump (a rolling pod-by-pod
restart, since `VolumeClaimTemplates`/data are untouched).

Editing the referenced `KividbConfig` does the same: kividb only reads
`kividb.conf` at startup, so a change to its directives rolls the pods
one at a time (the pod template carries a `kividb.io/config-hash`
annotation for exactly this purpose).

The operator performs these rollouts itself (the StatefulSet uses the
`OnDelete` update strategy): replicas first, the master last, and the
next pod is only replaced once every pod is Ready and every replica shows
`synced: true` in `status.pods`. When only the master is left, its role
is first handed to an in-sync replica with a lossless switchover (a
`Switchover` event, see [Switchovers](#switchovers-and-stopping-a-master))
and the old master is replaced afterwards, as a replica. A pod that is unready and still on the
old template is replaced without waiting, so a change that fixes a
crash-looping pod is not held up by that pod.

While pods are on an outdated template, the condition
`RolloutProgressing` says where the rollout is. `True`, reason
`ReplacingPod`: it has just replaced a pod (or moved the master role to
replace it next). `True`, reason `WaitingForReplicaSync` (a Ready replica
is not in sync) or `WaitingForPodReady`: it waits, as it does after every
replacement while the new pod syncs, and the message names each pod and
why (its link up or down, how many bytes it is behind the master, when it
last heard from it). After 2 minutes of waiting on the same pods the
condition turns `False` with the same reason, and a `RolloutWaiting`
Warning Event and a log line say the same, again every 10 minutes while
it lasts. Nothing else changes: the rollout still waits, and `Ready`
still describes the cluster's service. `False`, reason `WouldLoseData`:
the only pods left are shard masters with no replica to hand over to,
their append-only file off and holding keys, held until someone acts (see
[Sharded clusters](#sharded-clusters-shards)). The condition goes once
every pod is on the current template. Changes to a `KividbAclConfig` are
applied without a restart unless the `default` user's password changed —
see [Changing the default user's password](#changing-the-default-users-password)
and [TROUBLESHOOTING.md](TROUBLESHOOTING.md#acl--authentication-errors-noauth-wrongpass).

`variant` is a **separate, informational** field — it tells the operator
which kind of build `image` is (`standard`, `tls`, `lua`, or `full`
[TLS+Lua]), so the operator knows whether to wire up variant-specific
pod configuration (currently: TLS cert mounting and CLI flags, driven by
a referenced [`KividbConfig`](#kividbconfig)'s `spec.tls`). It does
**not** change which image tag gets pulled — there is no "tls variant
tag" the operator appends or looks for. If you want a TLS-capable build,
you set `image` to one yourself (e.g.
`docker.io/kividb/kividb:v1.3.0-tls`) *and* set `variant: tls` to match;
the two aren't cross-validated by the API server, since only you know
what a given `image` value actually contains.

The operator surfaces a best-effort check as a **Kubernetes Event**
(visible via `kubectl describe kividbcluster <name>`) rather than a hard
validation error, so a mismatch never blocks reconciling:

- `variant` set to anything other than `standard` → a `Normal`
  `VariantGuidance` event reminding you to confirm `image` actually
  matches.
- A referenced `KividbConfig` has `spec.tls.enabled: true` but `variant`
  is left at `standard` (the default) → a `Warning`
  `TLSVariantMismatch` event — this combination almost certainly means
  the TLS listener won't come up.

Setting `variant: tls`/`full` and pointing `image` at a build that
actually supports it still isn't sufficient today — see the live-tested
caveat below.

> **TLS by engine version:** e2e against `v1.0.3-tls` / `v1.0.3-full`
> confirmed the TLS port is in `LISTEN` when the operator mounts certs
> and passes CLI flags (see `hack/e2e/04-compat-variants.sh`). On
> **v1.0.2** the listener never opened — pin `spec.image` to v1.0.3+ if
> you need TLS. Engines from 1.1.0 read the `tls-*` directives from the
> config file; the operator writes them there and also passes them as
> CLI flags, for the older engines whose `--configfile` dropped them.
> Engine 1.2 reloads certificates with `CONFIG SET` (and on `CONFIG SET
> tls-cert-file` of the same path, a certificate renewed in place), with
> no restart (kividbio/kividb#156); the operator does not use that yet,
> so a renewed certificate takes effect when a pod restarts. Track
> remaining upstream caveats in
> [ROADMAP.md](ROADMAP.md#known-upstream-kividb-issues).

### References to other CRDs

```yaml
spec:
  configRef:
    name: my-cluster-config          # KividbConfig
  aclConfigRef:
    name: my-cluster-acl             # KividbAclConfig
  snapshotConfigRef:
    name: my-cluster-backups         # KividbSnapshotConfig
```

All three are optional `LocalObjectReference`s (name-only, same
namespace):

- Omit `configRef` for kividb's own built-in defaults plus whatever the
  operator itself pins (`port`, `aclfile`, and TLS directives if
  applicable).
- Omit `aclConfigRef` for an open, passwordless default user — fine for
  local/dev, not for anything reachable outside the cluster.
- Omit `snapshotConfigRef` to disable scheduled backups entirely.

If a reference names an object that doesn't exist (or a Secret it names
does not, or that Secret lacks a key it names: the ACL passwords, the TLS
certificate's `certKey`/`keyKey`/`caKey`, or the S3 credentials'
`accessKeyIdKey`/`secretAccessKeyKey`, defaults included), the cluster's
objects are left as they are, with a clear error on `status.conditions` (`Ready` `False`, reason `ReconcileError`, plus a
Warning Event of that reason each time the error changes) — the
cluster does not silently fall back to defaults for a *typo'd* reference
(only for an *absent* one). The same holds for an input the cluster
cannot run with, such as a `port` or TLS port that another listener of
the pod already has, or a backup schedule that is not valid cron
(reason `InvalidSpec`, plus a Warning Event). Failover, role labels and status keep running meanwhile, and
creating or fixing the object is picked up at once: the operator watches
the kinds a cluster references.

### `storage`

```yaml
spec:
  storage:
    size: 10Gi
    storageClassName: standard-rwo   # omit to use the cluster default
    accessModes: ["ReadWriteOnce"]   # default if omitted
```

One PVC per pod, mounted at `/data` (kividb's working directory — see
[ARCHITECTURE.md](ARCHITECTURE.md) for why). **Changing `size` after
creation is not applied to the volumes** — `VolumeClaimTemplates` are
immutable on an existing StatefulSet. A larger `size` sets the condition
`StorageResizePending`, with an Event, until the volumes are grown by hand;
a smaller one is refused (`Ready` False, reason `InvalidSpec`), since a
volume cannot shrink. See
[TROUBLESHOOTING.md](TROUBLESHOOTING.md#storage-pvc-wont-resize-after-changing-specstoragesize)
for the manual resize procedure.

### Persistence: the append-only file

The engine never snapshots on a schedule (`save` is accepted and does
nothing). Without its append-only file, a pod keeps only what it saved at
its last clean shutdown or full sync. An engine that is killed -- out of
memory, a lost node, `kubectl delete pod --grace-period=0 --force` -- comes
back with that, often nothing. In a sharded cluster that is the shard's
data on every copy: the master is back within the node timeout, keeps its
node ID and its slots, so no failover happens, and its replicas resync from
it (in the AKS test, 25,939 acknowledged writes, with the cluster `Ready`
throughout).

So from 0.7.0 the operator writes, for every cluster, sharded or not:

```
appendonly yes
appendfsync everysec
```

unless the referenced [`KividbConfig`](#kividbconfig) sets `appendonly` (or
the engine's own name for it, `aof`) itself. A pod then reloads its data
from its volume however it stopped: every acknowledged write reaches the
file before it is acknowledged (engine 1.2, `aof-ack-after-write yes`), and
the file is synced to disk once a second, so a killed process loses no
acknowledged write and a node that loses power up to about a second. One
exception: if the disk falls more than 5 seconds behind, the engine sends the
reply anyway (counted in `INFO persistence` as `aof_acks_before_write`), and a
process killed just after can lose that write. In our tests that happened
under a bulk load on Azure StandardSSD disks: give write-heavy clusters a
premium SSD, or a disk with provisioned IOPS, through `storage.storageClassName`,
and watch `aof_acks_before_write`. `everysec` is the only policy the engine
applies.

- **The cost.** Writes go through the file: fewer writes a second at high
  concurrency, and the file takes disk space until the engine checkpoints
  it (`auto-aof-rewrite-percentage`, `auto-aof-rewrite-min-size`). Size
  `storage.size` for the dataset's snapshot and its log together.
  `aof-ack-after-write no` (engine 1.2) acknowledges a write once it is
  queued for the file: faster, and a killed engine can lose its last few
  writes.
- **Opting out.** `appendonly: "no"` in the `KividbConfig`. The cluster
  then runs without persistence: the `Persistence` condition turns
  `False` (reason `AppendOnlyDisabled`, with what it risks) and a
  `Warning` Event `PersistenceDisabled` is recorded when it does. Only for
  data that can be lost, such as a cache.
- **Existing clusters** get it with the rolling restart 0.7.0 does anyway
  (the agent token, the config Secret). A pod restarted with it loads its
  `dump.kdb` as before and logs from there on; in the AKS test, turning it
  on through a rollout under load lost no write.
- **A forced delete** (`--grace-period=0 --force`) drops the pod object at
  once, while its container may keep running for a moment; a new pod on
  the same node and volume can start meanwhile, read the log, and the old
  container's last writes are then lost when the replicas follow the new
  one (77 writes in the kind test, with the append-only file on; none
  with an in-place kill). That is Kubernetes giving up its one-pod
  guarantee for a StatefulSet, not something the file can cover.
- **Backups** of a pod with the append-only file hold `dump.kdb` and
  `appendonly.aof`; a restore loads the snapshot and replays the log on
  top (see [BACKUP_RESTORE.md](BACKUP_RESTORE.md)).

What the operator does when a master comes back with less than its
replicas anyway: [When the master restarts behind its replicas](#failover)
for a replicated cluster, and the `MasterRestartedEmpty` check in
[Sharded clusters](#sharded-clusters-shards).

### Scheduling: `tolerations`, `nodeSelector`, `affinity`, `topologySpreadConstraints`, `priorityClassName`

```yaml
spec:
  tolerations:
    - key: "workload"
      operator: "Equal"
      value: "database"
      effect: "NoSchedule"
  nodeSelector:
    disktype: ssd
```

Standard Kubernetes `Toleration[]`/`map[string]string`/`Affinity`,
applied verbatim to every pod. If `affinity` is omitted, the operator
injects a *preferred* (not required) pod anti-affinity rule spreading the
cluster's pods across distinct nodes by `kubernetes.io/hostname` — set
your own `affinity` to override this entirely (there is no way to keep the
default and add to it; an explicit `affinity` replaces it).

`topologySpreadConstraints` (standard `TopologySpreadConstraint[]`) is
applied verbatim to the database pods, and `priorityClassName` to them and
to the pods of the backup CronJob and the restore Job, with no default.
Spread constraints add to `affinity` (or the default anti-affinity) rather
than replace it. A constraint with no `labelSelector` selects no pods, so it
spreads nothing: select the cluster's pods by the `kividb.io/cluster`
label. For example, to spread across zones and keep the pods from being
preempted by lower-priority workloads:

```yaml
spec:
  topologySpreadConstraints:
    - maxSkew: 1
      topologyKey: topology.kubernetes.io/zone
      whenUnsatisfiable: ScheduleAnyway   # DoNotSchedule to require it
      labelSelector:
        matchLabels:
          kividb.io/cluster: my-cluster
  priorityClassName: kividb-high        # a PriorityClass you created
```

To spread each shard's pods apart rather than the cluster's as a whole,
add `matchLabelKeys` (Kubernetes 1.27 and later), which narrows the selector
to the pods with the same `kividb.io/shard` as the pod being placed:

```yaml
spec:
  topologySpreadConstraints:
    - maxSkew: 1
      topologyKey: topology.kubernetes.io/zone
      whenUnsatisfiable: ScheduleAnyway
      labelSelector:
        matchLabels:
          kividb.io/cluster: my-cluster
      matchLabelKeys: [kividb.io/shard]
```

A `priorityClassName` that names no PriorityClass is refused when a pod is
admitted, not when the cluster is applied: partway through a roll, the
StatefulSet deletes a pod to replace it and cannot create the new one, and
that pod stays gone (a `FailedCreate` event on the StatefulSet) until the
PriorityClass exists or the field is changed back. Create the PriorityClass
first.

Changing either rolls the cluster's pods, as any pod template change does.

### `resources` / `agentResources` / `exporterResources`

Standard Kubernetes `ResourceRequirements` for the `kividb` container, the
`agent` sidecar, and the `redis-exporter` sidecar (only relevant when
`monitoring.enabled: true`) respectively:

```yaml
spec:
  resources:
    requests: {cpu: "500m", memory: "1Gi"}
    limits: {cpu: "2", memory: "2Gi"}
  agentResources:
    requests: {cpu: "10m", memory: "32Mi"}
    limits: {cpu: "100m", memory: "128Mi"}
  exporterResources:
    requests: {cpu: "10m", memory: "32Mi"}
    limits: {cpu: "100m", memory: "128Mi"}
```

**Set a memory request and limit for `kividb`, and `maxmemory` below the
limit** (in a `KividbConfig`). Without them the scheduler cannot tell how
much a pod needs, and pods packed onto one node can drive it out of
memory together. A node's out-of-memory killer then picks a kividb, most
likely the one using the most. Leave headroom above `maxmemory` for a full
resync, a backup, and in a sharded cluster a slot move, which each hold
extra copies for a while. On engine 1.2 a server with replicas keeps a
64 MB replication backlog (`repl-backlog-size`), counted in `maxmemory`:
with a `maxmemory` of tens of megabytes, set `repl-backlog-size: "1mb"`
in the `KividbConfig`.

### `services` — master and replica exposure

```yaml
spec:
  services:
    master:
      type: LoadBalancer
      loadBalancerIP: "203.0.113.10"        # cloud-provider support varies
      loadBalancerSourceRanges: ["10.0.0.0/8"]
      annotations:
        service.beta.kubernetes.io/aws-load-balancer-type: "nlb"
    replicas:
      type: ClusterIP   # read-scaling within the cluster; not exposed externally
```

Both default to `ClusterIP` if `type` is omitted. The master Service
(`<cluster>-master`) always selects whichever pod currently holds
`kividb.io/role: master` — no changes needed on failover. The replica
Service (`<cluster>-replicas`) load-balances reads across all replicas.
There's also always a headless Service (`<cluster>-headless`, not
configurable) backing the StatefulSet's stable pod DNS names.

The operator merges what it sets onto each Service's labels and
annotations and leaves every other key alone, so an annotation from
external-dns, a cloud controller or a policy webhook stays (#124). Its
own labels (`app.kubernetes.io/name`, `app.kubernetes.io/instance`,
`app.kubernetes.io/managed-by`, `kividb.io/cluster`, `kividb.io/service`
and `kividb.io/shard`) win over another value. A key in
`annotations` wins too, and is removed from the Service when you remove
it from the spec: the operator lists the keys it set in the Service's
`kividb.io/service-annotations` annotation. Don't edit that one.

The master and replica Services carry the kividb port and, when the
cluster's `KividbConfig` enables TLS, the TLS port (named `tls`). Only the
headless Service also carries the agent port (8081): the agent's API,
which needs the agent token, is never on a Service that clients or the
outside reach.

### The agent token

Each cluster's agents take their own token, derived from the operator's
secret and the cluster's identity (its namespace, name and UID); the
operator's secret stays in its namespace. The token is in the cluster's
auth Secret, `<cluster>-auth`, key `agent-token`: whoever can read
Secrets in a cluster's namespace can drive that cluster's agents, and no
other cluster's. A cluster deleted and made again under the same name gets
a new token. A sharded cluster's shards share their cluster's token.

The operator's secret is the `token-key` of the Secret named by
`--agent-token-secret` (with the chart, `<release>-agent-token` in the
release namespace). The operator creates it at its first start. The GUI
mounts the same Secret and derives each cluster's token as the operator
does.

**Upgrading from 0.7.0 or 0.7.1.** Clusters created by 0.7.0 or 0.7.1
hold a token from the operator's `agent-token` value until their first
reconcile by this version. On its first start the operator gives its
Secret a new, random `token-key` (not one made from `agent-token`, which
is in those clusters' namespaces), and on each cluster's next reconcile
writes that cluster's own token into its auth Secret, keeping the one it
held as `agent-token-previous`. What admins see:

- upgrading rolls every pod of every cluster once, in the normal ordered
  rollout, as a password change does (the token is part of the auth
  generation; the new agent image rolls them anyway);
- for about a minute, until the kubelet updates the mounted Secret, the
  running agents still require the earlier token: the operator and the
  backup Job send it only after a 401 to the cluster's own token, and the
  GUI only while the cluster's `AgentTokenCurrent` reason is `Rolling`
  (see [GUI.md](GUI.md#agent-tokens));
- `AgentTokenCurrent` is `False`, reason `Rolling`, naming the pods still
  on the earlier token, then `True`, reason `OwnToken`, with an
  `AgentTokenRolled` Event, once every running agent takes the cluster's
  own token. The operator then removes `agent-token-previous`. It stops
  sending the previous token 30 minutes after the change in any case
  (Event `AgentTokenFallbackEnded`, condition reason
  `AgentsRefuseToken` or `AgentsUnreachable`): an agent that restarts
  reads the current token from its mount. The 30 minutes run from the
  time in the auth Secret's `kividb.io/agent-token-changed-at`
  annotation; a time later than now counts as now, and the operator
  writes now in its place.

To verify, list every cluster's `AgentTokenCurrent` reason:

```sh
kubectl get kividbcluster -A -o custom-columns='NAMESPACE:.metadata.namespace,NAME:.metadata.name,AGENT_TOKEN:.status.conditions[?(@.type=="AgentTokenCurrent")].reason'
```

- `OwnToken`: every agent of the cluster takes its own token.
- `Rolling`, `AgentsRefuseToken`, `AgentsUnreachable`: the cluster has its
  own token, and the condition's message names the pods that do not take
  it yet (or do not answer). Such a pod takes it once it restarts.
- Empty (`<none>`): the cluster has no `AgentTokenCurrent` condition. It
  has **not received its own token yet**: its auth Secret still holds the
  token it was given by 0.7.0 or 0.7.1. That happens when this operator
  does not reconcile it: its namespace is not among the watched ones
  (`watchNamespace` with the chart, `WATCH_NAMESPACE`), or its reconcile
  fails before the auth Secret is written (see its other conditions and
  Events, and the operator's log). Make the operator watch the namespace,
  or fix what its reconcile reports; the cluster then moves to its own
  token as above, and any pod that still refuses it afterwards takes it
  once rolled (`kubectl rollout restart statefulset <cluster>`, or delete
  the pod). A cluster the operator no longer manages keeps the earlier
  token for as long as it runs.

Once every cluster shows `OwnToken`, remove `agent-token` from the
operator's Secret; nothing uses it any more:

```sh
kubectl -n <operator namespace> patch secret <release>-agent-token \
  --type=json -p '[{"op":"remove","path":"/data/agent-token"}]'
```

**Downgrading** to 0.7.1 (`helm upgrade` with `--reset-values`, or the
0.7.1 chart's own values). 0.7.1 reads the agent token from the
`agent-token` of the operator's Secret and does not start without it
(`has no "agent-token"`). That key is absent on every install made with
this version (the operator creates its Secret with `token-key` only) and
on every upgraded install after `agent-token` was removed as above.
Check, and when it prints nothing, put a random one back before
downgrading:

```sh
kubectl -n <operator namespace> get secret <release>-agent-token \
  -o jsonpath='{.data.agent-token}'
kubectl -n <operator namespace> patch secret <release>-agent-token \
  --type=merge -p "{\"stringData\":{\"agent-token\":\"$(openssl rand -hex 32)\"}}"
```

0.7.1 then writes that value into every cluster's auth Secret as its
agent token, and the pods roll for the older agent image. 0.7.1 has no
fallback: until the kubelet updates a running agent's mount, about a
minute, that agent answers the operator with a 401, and the operator
cannot fail that cluster over meanwhile. Upgrading again moves every
cluster to its own token as above.

**Changing the operator's secret.** Rotating `token-key` rolls every
cluster's token:

```sh
kubectl -n <operator namespace> patch secret <release>-agent-token \
  --type=json -p '[{"op":"remove","path":"/data/token-key"}]'
kubectl -n <operator namespace> rollout restart deployment <release>-manager
```

The operator reads the key at startup and makes a new one when there is
none (or set your own 64-character hex `token-key` instead of removing
it). Each cluster then moves to its new token as on an upgrade: its pods
roll once, and `AgentTokenCurrent` follows it. The GUI reads the key from
its mount again within about two minutes; until then, and until a
cluster's agents have the new token, some of its calls may fail with a
401 and succeed on a retry.

No token is logged, put in an Event or a status, or written into a pod or
Job spec: the agents and the backup Job take theirs with `secretKeyRef`s
to the auth Secret.

### Agent NetworkPolicy (opt-in)

As defence in depth the operator can give each cluster a NetworkPolicy,
`<cluster>-agent`, that lets only the operator's pods, the GUI's and the
cluster's own backup Jobs reach the agent port (8081) of its pods. Off by
default. With the chart:

```yaml
agentNetworkPolicy:
  enabled: true
  # Prometheus, if a ServiceMonitor scrapes the agents' /metrics:
  extraPeers:
    - namespace: monitoring
      podLabels:
        app.kubernetes.io/name: prometheus
```

Without the chart, `kubectl apply -k config/agent-network-policy` (a
`config/default` overlay). Either way the operator runs with
`--agent-network-policy --agent-network-policy-peers=<namespace>/<label>=<value>[,...][;...]`
and its role gains `get`, `watch`, `create` and `update` on
`networking.k8s.io` `networkpolicies`. The operator watches the policies
it made, so an edit or a delete by hand is put back.

Turned off (the option removed, the operator restarted), the operator
removes, once at startup, the policies it made while it was on: those
labelled `app.kubernetes.io/managed-by: kividb-operator`, controlled by a
KividbCluster and named `<cluster>-agent`. It never touches any other
NetworkPolicy. For this its role keeps `list` and `delete` on
`networkpolicies` with the option off; without them it logs the error,
and the policies stay until you delete them.

The policy selects every pod of the cluster (every shard's) and allows:

- the agent port from the peers (the operator's and the GUI's pods,
  `extraPeers`) and from the cluster's backup Job pods;
- everything from the cluster's own pods (replication, the cluster bus);
- the client ports from anywhere: the engine's port, the TLS port, and
  the exporter's (9121) with `spec.monitoring.enabled`.

Before turning it on:

- **Not with hostNetwork.** An operator, GUI or Prometheus pod that runs
  with `hostNetwork: true` connects from its node's address, which no pod
  selector matches: the policy drops its calls to the agents. Do not turn
  the option on with a hostNetwork operator: it could no longer reach the
  agents, and failover would stop.
- **A CNI that enforces NetworkPolicy.** With one that does not (some
  default CNIs, such as flannel on its own), the policy is accepted and
  protects nothing; only the per-cluster token does.
- **Metrics scrapers.** Whatever scrapes the agents' `/metrics` on port
  8081 (Prometheus with `spec.monitoring.serviceMonitor`) must be added as
  a peer (`extraPeers`, or `--agent-network-policy-peers`), or its scrapes
  are dropped. The exporter's port 9121 stays open to all.

Mind that
NetworkPolicies add up: once a policy selects a pod, the pod takes only
what some policy allows, and this one allows the client ports from
everywhere. If your own policies already restrict who reaches the
cluster's pods, leave this off and allow the agent port to the operator's
and GUI's pods in yours. The kubelet's probes and preStop hook reach the
agent from the node, which most CNIs let through regardless.

### `monitoring`

```yaml
spec:
  monitoring:
    enabled: true          # adds a redis_exporter sidecar (port 9121)
    serviceMonitor: true   # also create a Prometheus Operator ServiceMonitor
```

`enabled: true` adds a third container, `redis-exporter`
(`oliver006/redis_exporter`, see [`exporterImage`](#core) /
[`exporterResources`](#resources--agentresources--exporterresources)), to
every pod in the cluster, listening on port 9121. It's the de facto
standard Prometheus exporter for Redis-protocol stores, and pairs with
the commonly used Redis Grafana dashboards without extra relabeling. The
agent sidecar's own lightweight `/metrics` on port 8081 (derived from
`INFO`) is always available regardless of this setting — `enabled` only
gates the heavier, richer exporter.

`serviceMonitor: true` makes a `ServiceMonitor` named after the cluster,
in its namespace and owned by it. It scrapes `/metrics` on the agent port
of every pod (the agent's metrics are always there) and, with
`enabled: true`, on `redis-exporter`'s port too,
through the cluster's headless Service (one per shard in a sharded
cluster). Setting it back to `false` deletes it. The operator sets the
selector, each endpoint's port and path, and its own labels; labels and
fields you add (an endpoint's `interval`, `jobLabel`, the label your
Prometheus selects by) are kept.
A `ServiceMonitor` of the same name the cluster does not own is never
changed or deleted; the Ready condition reports it instead.

It needs the `monitoring.coreos.com` CRDs (Prometheus Operator). Without
them, or once they are removed, the cluster gets one
`ServiceMonitorUnavailable` Warning Event and is otherwise reconciled as
usual. The operator looks for the CRDs again at
most once a minute, so one installed later is picked up within a minute.

It also needs the manager's RBAC rule for `servicemonitors` (in `config/rbac/role.yaml` and the
chart). A manager that predates it, updated without re-applying the
ClusterRole, is not allowed to read them: with `serviceMonitor` off that is
ignored, and with it on the cluster gets the same `ServiceMonitorUnavailable`
Warning Event, once, that names the rule (`get`, `create`, `update` and
`delete` on `servicemonitors`) and quotes the API server's own refusal, since
a 403 is not always RBAC. A cluster already told to install the CRDs is told
about this too.

Prometheus picks up a `ServiceMonitor` only if its `serviceMonitorSelector`
and `serviceMonitorNamespaceSelector` match it. Add the label your
Prometheus selects by to the `ServiceMonitor`, or, with
kube-prometheus-stack's defaults, set
`prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false`.

The chart's `metrics.serviceMonitor.enabled` is the other way: one
`ServiceMonitor` in the operator's namespace for every cluster. Use one
or the other; with both, each pod is scraped twice.

### `failover`

```yaml
spec:
  failover:
    enabled: true                    # default
    unhealthyThresholdSeconds: 30    # default
    restartWaitSeconds: 15           # default; 0 turns the wait off
```

Set `enabled: false` to disable automatic promotion entirely (you'll need
to call the agent's `/promote` and `/replicaof` endpoints yourself, or
patch the `kividb.io/role` pod label and expect the controller to leave it
alone). Lowering `unhealthyThresholdSeconds` makes failover more
aggressive at the cost of being more sensitive to transient blips (a slow
`BGSAVE`, a brief network hiccup). Keep it below about 75 s: the kividb
container's liveness probe restarts an engine that has answered nothing
for about 90 s, and a hung master should be failed over before that, not
come back as the master (see [Liveness](#liveness)).

A master whose pod is gone (deleted with `--grace-period=0 --force`, say),
or replaced by a new pod, does not wait for `unhealthyThresholdSeconds`.
If its engine still answers, the failover holds its writes and goes ahead
(see below). If it no longer answers, its pod may be coming back on the
same volume, holding writes its replicas do not: the failover waits until
the new pod is Ready and has reported (a `FailoverWait` Warning, and
`WaitingForMaster` on the Ready condition), then compares it with its
replicas as for a master that restarted in place, keeping it if it holds
as much. It waits `restartWaitSeconds` at most, counted from when the
master was found gone (or its new pod made), whether the pod comes back or
not: a force-deleted master costs that much at most, and up to 5 s more,
for the wait is checked on each pass. A replacement pod that cannot be
scheduled is not waited for, nor a master with no address or engine run
recorded (the CRD not applied again, or an agent before 0.7.0): nothing
then tells whether its engine is still there. Both are waited for when no
replica was in sync with the master, though (below). The operator does not read
Nodes, so that its RBAC stays as small as it is: the scheduler keeps new
pods off a node that is not Ready, so a replacement pinned there by its
volume shows as unschedulable. The cap covers the rest, a volume that
cannot attach yet in particular: on AKS or EBS a zonal disk lets the
replacement schedule on another node in the zone, where it sits in
`ContainerCreating` (a Multi-Attach error) while the disk is still
attached to the old node, and is never unschedulable. A master that
restarts in place, as the same pod, keeps `unhealthyThresholdSeconds`.

If no Ready replica was in sync with that master the last time the
operator could tell (the one replica of a `replicas: 1` cluster in the
middle of a full resync, say), the wait has no cap. A replica counts as in
sync when, at that check, its link to the master was up, it had heard from
it within 20 s, and it was at most 1 MiB behind its offset. Promoting one
that was not would lose the writes the master acknowledged since that
replica was last in sync (for a replica in the middle of a full resync,
everything after the snapshot it was sent), and they are on the master's
volume. So neither `restartWaitSeconds`, 0 included, nor a replacement that
cannot be scheduled ends the wait: the failover waits until the master
comes back (a `FailoverBlocked` Warning, and `WaitingForMaster` on the
Ready condition, whose message names the annotation below, as events
expire after an hour). A master that restarts in place, as the same pod
(its engine killed for its memory, say), is waited for the same way:
`unhealthyThresholdSeconds` does not end the wait, as it reloads those
writes from its volume. When the master is back it is kept.

A master whose engine still answers is not waited for: its writes are
held, and a replica is promoted only once it has caught up with it,
whether or not it was in sync: that is not read again while the master is
unready, and the replica's link may have broken since. If no replica is near enough to (none has its link up
within 1 MiB of the master's offset), its writes are not held at all; if
the one picked does not catch up within the 5 s the failover waits, the
pause is lifted. Either way no one is promoted (a `FailoverBlocked`
Warning, and `WaitingForReplica` on the Ready condition): the master keeps
serving if it can, and the replica finishes its sync from it. A replica
within 1 MiB that still does not catch up in 5 s has the master's writes
held for up to 5 s on each pass until it does.

With the append-only file off, as the replicas report it, a master that is
gone or restarting comes back with only its last save: it is not waited
for this way, and the failover goes ahead as before. All of this is about
the lag the operator can see, not a promise that no acknowledged write is
ever lost: replication is asynchronous (see below). And it is for
replicated clusters only; a sharded cluster's (`spec.shards`) engine
fails its shards over itself.

That is the trade-off: no acknowledged write that the replicas lack is
lost to a failover, but a master that never comes back (a node or volume
gone for good, an engine killed for its memory every time it reloads)
leaves the cluster without a master until you act. To fail over anyway,
losing those writes (a `FailoverForced` Warning; for a master whose pod is
gone, once `restartWaitSeconds` have passed):

```bash
kubectl annotate kividbcluster my-cluster kividb.io/allow-unsynced-failover=true
```

The operator removes the annotation once the failover has gone through,
and `kividb.io/allow-unread-failover` with it (setting either clears both
then), so a later failover waits again. It also removes it if the master
comes back first: it was set for a failover that did not happen.

The replica promoted is the one that holds the most when the old master's
writes are held, by its offset read then; replicas that hold as much go by
name. `replica-priority` plays no part: a `KividbConfig` directive, it is
the same on every pod. The replicas are asked at once, for 1 s in all. A
replica that does not answer may hold more than the one picked: unless that
one has caught up with the held master, the failover waits for the next
pass (a `FailoverBlocked` Warning, and `WaitingForReplica` on the Ready
condition) until it answers or stops being Ready. That need not happen on
its own: a replica the operator cannot reach (a NetworkPolicy, a network
partition between nodes) stays Ready, because its readiness probe runs from
the kubelet on its own node. The Warning says how long the failover has
been held. To end it, fix the network between the operator and that
replica, delete the replica's pod, or annotate the cluster to fail over
without the replicas that did not answer (a `FailoverForced` Warning),
which loses any writes only they hold:

```bash
kubectl annotate kividbcluster my-cluster kividb.io/allow-unread-failover=true
```

The operator removes the annotation once the failover has gone through, so
it never skips the hold on a later failover.

**What a failover can lose.** Replication is asynchronous: a master
acknowledges a write before its replicas have it. When a master crashes
or its pod is force-deleted, the writes it acknowledged in its last moments
and had not yet streamed are lost with it, and a master that is cut off
(not dead) goes on acknowledging writes on the connections it still has
until it is demoted -- in the AKS test, 150 ms after the promotion, 120
writes. Before it promotes a replica, the operator holds the old master's
writes (`CLIENT PAUSE WRITE` through its agent) at the address the status
last recorded for it (`status.pods[].podIP`), if the engine answering
there still has the run recorded for it (`runID`). That covers a master
pod deleted with `--grace-period=0 --force`: its pod object is gone at
once, but its container keeps running, and taking writes, until its
replicas have left it (176 acknowledged writes lost in the AKS test on
engine 1.2.1; on kind, 689 to 954 per force-delete without the fence,
none with it). As in a switchover, the replica is promoted once it has
everything the old master acknowledged before the pause -- the wait ends
after 5 s, or as soon as the old master stops answering -- and the old
master is then made its replica, its clients disconnected and the pause
lifted, so the writes it held fail rather than land. The pause lasts
`terminationGracePeriodSeconds` (60 s by default, 10 s at least), the
longest the old pod can take to stop, and 5 s more. The operator records
the fenced master in `status.fencedMaster` before the promotion: should
the re-pointing fail, or the operator restart, every pass holds its
writes again and retries until it is done or the engine there is gone --
another engine answers at that address (the pod's replacement has
another one), or none does twice in a row (`FencedMasterNotDemoted`
Warning on the first failure). An address that does not answer holds the
failover up for about 1 s, so a master cut off from the operator is not
held: it acknowledges writes until it is demoted. A force-deleted pod's replacement is a new engine, never
paused, whose data stops at the fence; it rejoins as a replica. A
failover that goes on without the fence -- nothing answers, the engine
refuses the pause, or no address is recorded (a `kividbclusters` CRD
from before `podIP`, which Helm does not upgrade) -- or, with
`kividb.io/allow-unsynced-failover`, before the replica caught up raises a
`FailoverUnfenced` Warning. `min-replicas-to-write` /
`min-replicas-max-lag` narrow this window: a master refuses writes
(`NOREPLICAS`) unless that many replicas acknowledged within the lag. The
operator does not set them in a replicated cluster (it does in a sharded
one, through `spec.cluster.minReplicasToWrite`, default 0), because the
trade-off is availability: with `min-replicas-to-write 1`, a cluster with
one replica stops taking writes whenever that replica restarts -- every
rolling update -- and a master cut off from its replicas stops at once
instead of after the lag. Set them in a [`KividbConfig`](#kividbconfig)
if refusing writes is preferable to losing them; the lag bounds the loss
to about that many seconds, it does not remove it.

**When the master restarts behind its replicas.** With the
[append-only file](#persistence-the-append-only-file) on, the default from
0.7.0, a master that restarts comes back with what it acknowledged. Without
it, a master that restarts -- crashed, OOM-killed, deleted while it could
not hand over -- comes back from its last snapshot, which may be older than
its last acknowledged writes, while its replicas still hold them. If the replicas resynced from
it, those writes would be gone from every copy. The operator recognises
it -- the master's engine restarted (a new `run_id`, or a new pod or
container restart), it came back below the offset it had reached in its
stream or with a new stream, and a replica that was in sync is ahead --
and fails over to the replica holding the most instead; the restarted pod
becomes its replica (`MasterRestartedBehind` and `Failover` Events), with
its writes held until it is. A master that comes back under a new
`master_replid` with the recorded stream as its `master_replid2`, holding
it through `second_repl_offset - 1` at or past the offset recorded there
(engines from 1.3.0, resuming from their saved replication point), went on
with that stream: it stays the master, and its replicas continue from it.
With the append-only file on, a killed
master comes back from it in a new stream. On engine 1.2.0 or later (a
release candidate counts) with `aof-ack-after-write yes`, its default, it
acknowledged a write only once the write was in the file; there, if it
holds at least as many keys as that replica, it stays the master and the
replicas resync from it, dropping anything only they held. Key counts
catch only a lost write that created a key: one that overwrote or deleted
a key the master holds -- in the last second of `appendfsync everysec`
after a power loss, or acknowledged before it reached the file
(kividbio/kividb#243) -- is lost. Any other master is failed away from as
one without the file is: an engine before 1.2.0 (1.1.x acknowledges a
write once it is queued for the file, so a kill loses the last few, which
the replicas hold), one with `aof-ack-after-write no`, and one whose agent
does not report the engine's version and that setting. A master that never
restarted is not failed away from on its offsets, however they compare.
It works when the master pod is recreated, as its replicas then follow
its old address until the operator points them anywhere. When only the
container restarts, in place, with the same address, the replicas
reconnect to it on their own within a second and the engine resyncs them
before the operator can act: that case needs the engine to refuse such a
resync (a replica asking to continue a stream from further than the master
has it).

### Switchovers and stopping a master

A **switchover** moves the master role from a live master to a replica.
The operator does one when a rollout or a `KividbDbOps` restart reaches
the master, when the master's pod is being deleted (by hand, a node drain,
an eviction), when a pod has the `kividb.io/step-down: "true"`
annotation, and when the cluster has the annotation
`kividb.io/switchover-to: <pod>` (the GUI's promote action sets it; the
operator removes it once that pod is the master, or drops it with a
`SwitchoverRequestDropped` Warning if there is no such pod):

```sh
kubectl annotate kividbcluster my-cluster kividb.io/switchover-to=my-cluster-2
```

It loses no acknowledged write:

1. The master stops acknowledging writes: `CLIENT PAUSE <ms> WRITE`.
   Clients' writes wait (reads go on); the pause has a 10 s timeout of its
   own.
2. The operator waits until the replica has applied everything the master
   has (`ROLE` on both: equal offsets, the master's no longer moving, the
   replica's link up), for at most **5 s**.
3. The replica is promoted, the old master becomes its replica, the master
   label (and with it the `<cluster>-master` Service) moves to the new
   master -- onto it before it comes off the old one, so the Service always
   has an endpoint -- and the other replicas follow the new master,
   continuing from where they were.
4. The old master's clients are disconnected so they reconnect through
   the Service, and the pause ends. A write that was waiting on the old
   master gets an error (`READONLY`, or a closed connection), never an
   acknowledgement, and a client that retries reaches the new master.

Writes wait for as long as the replica takes to catch up: milliseconds
for a replica in sync. If it has not caught up in 5 s, nothing changes:
the pause ends, the old master stays the master, a `SwitchoverAborted`
Warning says why, and the next attempt waits 30 s, twice as long after
each abort in a row, up to 10 min (2 s for a master pod being deleted).
The `Switchover` condition (`False`, reason `Aborted`) says why and when
the next try is, until one goes through. A replica is a
candidate only when Ready and `synced`: following the master with
`master_link_status:up`, having heard from it in the last 20 s, and at
most 1 MiB behind. The most caught-up candidate is chosen, or the one
`kividb.io/switchover-to` names. Since kividb 1.2.1 the pause waits for the
writes already in progress, up to 5 s, and is refused if one has not
finished then (a big `FLUSHALL`, say); the operator gives it 7 s, and the
pause lasts that, the catch-up and a margin: 17 s. A pause that is refused,
or gets no answer, calls the switchover off (`SwitchoverAborted`) and it is
tried again. Only on an engine that answers that it does not know `CLIENT
PAUSE ... WRITE` does the operator switch over without the pause, and say
so (`SwitchoverWithoutPause` Warning): writes acknowledged by the old
master during the handover can be lost there.

**Stopping a master.** Both containers of every pod have a `preStop`
hook, the agent's `GET /prestop`. On a master with replicas attached it
waits until the role has moved -- the operator sees the pod being deleted
and switches over at once -- for at most a third of
`terminationGracePeriodSeconds`, between 5 and 30 s (20 s by default); then
the engine stops, as a replica, and saves. On anything else it returns at
once. A `PodDisruptionBudget` named after the cluster (`maxUnavailable:
1`) keeps a drain from evicting two of its pods at once, as each shard's
does in a sharded cluster. While the old master's pod is terminating it
is no longer an endpoint of the master Service; new connections fail for
the moment it takes the operator to move the label (well under a second
once it has seen the deletion). `kubectl delete --force --grace-period=0`
skips all of this: that is a crash, see above.

### Liveness

The kividb container's liveness probe is the agent's `GET /livez`, which
sends `PING` to the engine and passes on **any** reply within 3 s --
`LOADING`, `BUSY` and `NOAUTH` included. Before 0.7.0 it was a TCP check,
which a deadlocked engine passes for ever: the kernel accepts the
connection, and nothing answers. The probe runs every 10 s with a 5 s
timeout and restarts the container after 9 failures in a row, about 90 s
of no answer at all:

- long enough for a slow engine -- under load, loading a full sync,
  running a long script or a save -- since a reply of any kind passes;
- longer than readiness (15 s) plus the failover threshold (30 s), so a
  hung master is failed over first and comes back as a replica;
- and the agent, which proxies the probe, restarts within that time if it
  is the one that failed.

Until the engine has answered once, a startup probe on the same endpoint
stands in (every 10 s, up to 30 minutes), for an engine that loads a large
dataset before it listens. Both need the 0.7.0 agent image: an older
agent has no `/livez`, and the probe would fail.

### Sharded clusters: `shards`

With `spec.shards`, kividb runs in its cluster mode: the 16,384 hash slots
are spread over the shards, each a master and `replicas` replicas, and
clients use any Redis Cluster client.

```yaml
spec:
  shards: 3
  replicas: 1          # per shard: 6 pods
  storage: {size: 20Gi}
  cluster:
    nodeTimeoutMs: 5000          # cluster-node-timeout
    requireFullCoverage: true    # cluster-require-full-coverage
    minReplicasToWrite: 0        # min-replicas-to-write
    minReplicasMaxLagSeconds: 10 # min-replicas-max-lag
    # replicaValidityFactor: 10  # cluster-replica-validity-factor; engine 1.2 or later
    # busSecretRef: {name: my-bus, key: secret}   # generated into <cluster>-bus when unset
```

- **Fixed at creation.** A cluster is sharded, or not, for good:
  `spec.shards` cannot be added to or removed from an existing cluster.
  Its value can change: see "Changing the shard count" below.
- **At most 24 nodes** (`shards × (replicas + 1)`) for now, and a name of
  at most 40 characters. The cap dates from engines whose cluster bus
  opened a new connection for every heartbeat, N × (N − 1) a second
  across the cluster (kividbio/kividb#112). Engine 1.2 keeps one
  connection per peer, which removes that cost; the cap stays until
  larger clusters have been tested.
- **Workloads.** One StatefulSet per shard, `<cluster>-<shard>`, whose pods
  are `<cluster>-<shard>-<n>`, and a PodDisruptionBudget per shard
  (`maxUnavailable: 1`). Pods prefer other nodes than their shard's other
  pods, then than the cluster's.
- **Configuration.** The operator sets every cluster-mode directive
  (`cluster-*`, `min-replicas-*`, `masteruser`/`masterauth`, `replicaof`,
  `tls-cluster`); a `KividbConfig` that sets one is refused. The bus
  secret is always on. The exceptions are the slot migration settings,
  `cluster-slot-migration-handoff-max-lag-bytes` and
  `cluster-slot-migration-write-pause-timeout`, which a `KividbConfig` may
  set: the operator leaves them alone, and the engine applies them from
  the next migration's handoff (kividbio/kividb#111).
- **`replicaValidityFactor`** is `cluster-replica-validity-factor`
  (engine 1.2 or later). When a master fails, a replica whose link to it
  has been down for longer than `nodeTimeoutMs × replicaValidityFactor`
  (plus the replication ping period) does not stand for election: its
  data may be too old to take over with. Unset, the operator writes
  nothing and the engine's default, 10, applies, as in Redis: with the
  default node timeout of 5 s, a replica cut off from its master for more
  than about a minute does not take over, and a shard whose replicas are
  all that stale stays down until its master is back. `0` lets every
  replica stand, however far behind; a larger factor tolerates longer
  partitions. Engines before 1.2 do not know the directive and do not
  start with it, so leave it unset on them.
- **Forming the cluster.** Once every pod is ready, the operator
  introduces the nodes to each other (`CLUSTER MEET`), gives each shard's
  `-0` pod an even share of the slots, and has the shard's other pods
  `CLUSTER REPLICATE` it. Each node announces its pod's DNS name to clients
  (`cluster-announce-hostname`), from the moment it starts.
- **Failover is kividb's.** When a master fails, the engine promotes one of
  its replicas; the operator does not promote anything in cluster mode. It
  reports the move (`status.shards[].masterPod`, `lastFailoverTime`, a
  `Warning` `ShardFailover` Event) and moves the `kividb.io/role` label, so
  `<cluster>-replicas` follows. A move that was asked for -- a rollout's
  or a deleted master's handover, the console's Promote -- is a `Normal`
  `ShardSwitchover` instead, even when it is seen only after the old
  master's pod is gone. From engine 1.2 the election favours the
  replica that has read the most of the master's stream: each replica
  waits an extra second for every other replica ahead of it
  (kividbio/kividb#107); before 1.2 any replica could win, and writes only
  another replica had were lost. Also from 1.2, a replica whose link to
  the master has been down for longer than `nodeTimeoutMs ×
  replicaValidityFactor` (by default 5 s × 10, about a minute) does not
  stand at all, so a shard whose replicas were all cut off that long stays
  down until its master is back (see `replicaValidityFactor` above). After
  a failover, the shard's other replicas continue from the new master's
  backlog rather than resyncing in full (1.2, kividbio/kividb#109).
- **Looking after it.** Every few seconds the operator re-introduces a node
  the others have at an old address (after a cold restart, every pod's IP
  changes), puts a pod that came back empty behind its shard's master, and,
  for a pod that rejoined with a new node ID because its volume was lost,
  forgets the old ID on every node (`status.cluster.staleNodeIDs` while it
  does). It never forgets a node that owns slots, nor one that belongs to a
  pod that exists, even when that pod is down, hung or its agent does not
  answer: a node is that pod's by the node ID the pod last reported
  (`status.pods[].nodeID`, kept while it cannot be asked), its IP or the
  name it announces. Only a pod that answers with a *different* node ID
  has its old one forgotten. A failed node that is no pod's at all (a
  replica removed by lowering `replicas`, or a forgotten node an old
  volume brought back) is forgotten once it has been so for 2 minutes.
- **Status.** `status.shards[]` (each shard's master, its slots, its pods),
  `status.cluster` (`cluster_state`, slots assigned and failed, known
  nodes), and each pod's shard and node ID. `Running` when every slot is
  served and every pod is ready; `Degraded` when the cluster serves but a
  pod is down, or `cluster_state` is `fail`.
- **Restarts.** A change to the pod template (image, resources, config,
  a new password) and a `KividbDbOps` restart replace the pods one at a
  time across the whole cluster, replicas first, and only while every
  slot is served and every other pod is ready and in sync; a wait is
  shown on the `RolloutProgressing` condition, and one of more than 2
  minutes by a `RolloutWaiting` Warning Event, as in a replicated
  cluster (see [Image and variant](#image-and-variant)). The
  `KividbDbOps` restarts of one cluster run one at a time, oldest first;
  the others stay `Pending` (condition `Queued`). A restart that waits
  more than 5 minutes for the rest of the cluster, or 60 for a pod it
  restarted to be back and in sync, fails and names the pod; the pod
  still comes back on its own, and a new restart restarts every pod
  again. A shard's master is never restarted while it is the master: its
  most caught-up replica takes over first with `CLUSTER FAILOVER`, which
  the engine runs without losing a write, and the old master is
  restarted as a replica (a `ShardSwitchover` Event, not a
  `ShardFailover`). The same happens
  when a shard master's pod is deleted (by hand, a drain, an eviction):
  its `preStop` hook holds the engine while the replica takes over (see
  [Stopping a master](#switchovers-and-stopping-a-master)). A shard with
  `replicas: 0` has no one to hand over to: its master restarts in place,
  and its slots are down until it is back (a `RestartingInPlace` Warning
  Event says so first). With the
  [append-only file](#persistence-the-append-only-file) off (`appendonly
  no` in the `KividbConfig`, or the engine reporting it off), the master
  would keep only what its save at shutdown writes in time, so the
  rollout holds it instead, and goes on with the masters it can restart.
  A master that reports no keys has nothing to lose, and is restarted in
  place as with the file on, as long as `terminationGracePeriodSeconds`
  is 10 or more: with less, the engine may be killed before or during
  its save at shutdown, so it is held like the others. A master the
  operator does not hear from (its pod not Ready, or its agent not
  answering) is held too, whatever the `KividbConfig` says, since whether
  its file is on is not known. Once only held masters are left,
  `RolloutProgressing` turns `False`,
  reason `WouldLoseData`, with a `RolloutHeld` Warning Event. Give the
  cluster a replica, turn the file on (`appendonly yes` in the
  `KividbConfig`, and `CONFIG SET appendonly yes` on the running master),
  or annotate the cluster to restart such masters anyway, each with a
  `RestartingWithoutPersistence` Warning:

  ```bash
  kubectl annotate kividbcluster my-cluster kividb.io/allow-restart-without-persistence=true
  ```

  Set it after the hold appears: the operator removes it whenever no pod
  is on an old template, so set before the change it does nothing. A pod
  that has been unready for 30 s on an old template is replaced
  straight away, except a held master whose kividb container still runs
  and has not restarted in that time: it may be loading or overloaded,
  with data in memory, so it stays held, and the hold says it is alive
  but not Ready.
  - **A force-killed master that is back within the node timeout** (5 s
    by default) keeps its slots: the engine never marked it failed, so no
    replica took over. With the [append-only file](#persistence-the-append-only-file)
    on (the default) it comes back with every write it acknowledged, and
    its replica continues from it. Without it, it comes back from its last
    snapshot, often empty, and its replica resyncs from it as soon as it
    has taken a single write: the shard's data is gone on every copy (the
    AKS test, with no persistence: 25,939 writes, cluster `Ready`, no
    Event). The operator watches for this: when a shard master's engine
    started less than 2 minutes ago and a replica of the shard holds more
    than twice its keys, it holds the master's writes (`CLIENT PAUSE
    WRITE`, which also keeps an empty master at no keys, so the replica's
    full-sync guard keeps refusing it) and has that replica take over with
    `CLUSTER FAILOVER FORCE`, then `TAKEOVER` after two tries (at once in
    a cluster of one shard, where the restarted master is the only one
    that could vote). It looks at the master's agent as soon as it
    answers, before the pod is Ready. Events: `MasterRestartedEmpty`
    (Warning), then `MasterRestartedEmptyResolved`, or `ShardDataLost`
    (Warning) when the replica no longer held more by then, or the master
    restarted with less than half of what it had and no replica held more;
    the `MasterRestartedEmpty` condition shows the case while it runs and
    for 10 minutes after. It is a race, and not always won. In a kind test
    without persistence (engine 1.2.0-rc2, 800 writes/s): after a forced
    delete the replica had taken over 0.7 to 1.0 s after the restarted
    engine accepted connections, and the 54 and 65 writes the emptied
    master took in that second were lost, instead of the shard's 4,500
    and 164,000 keys. After an in-place kill (the container restarts with
    the same IP, as on an out-of-memory kill), clients wrote to the master
    within 0.2 s and the replica's first resync went through 0.16 and
    0.43 s after it accepted connections, before the operator could look:
    the shard's data was gone (27,000 and 184,000 keys), reported as
    `ShardDataLost`. Persistence is the fix; this is the safety net, and
    while slots move in or out of the shard it does not compare.
  - **The handover pauses the shard's writes.** During `CLUSTER
    FAILOVER` the master holds its clients' writes until the replica has
    caught up and won its election: on engine 1.2 for up to 10 s. If the
    replica has not won within 5 s it gives the failover up (`Manual
    failover abandoned` in its log) and the master carries on once the
    pause ends; no write is lost either way (kividbio/kividb#185).
  - **When a handover does not happen,** the operator asks again 20 s
    after each request, at most 5 times in a row, then again after 10
    minutes. 15 s after a request that has not moved the master, it emits
    a `Warning` Event `ShardSwitchoverAbandoned`. While a handover is
    pending, the condition `ShardSwitchover` says which shard, which pods
    and which attempt (reason `InProgress`, `Retrying`, or `Stalled` once
    the attempts ran out); it goes when the master has moved. The rolling
    restart waits meanwhile. A `KividbDbOps` restart that has waited 5
    minutes for a master to hand over fails, says so in its status, and
    withdraws its step-down request.
- **Changing the shard count.** Edit `spec.shards` on a running cluster
  and the operator moves slots until they are spread evenly over the new
  count (phase `Rebalancing`, progress in `status.cluster.rebalance`):
  - **Adding shards:** the new shards' StatefulSets come up and join, the
    new pods sort into a master and replicas, and each existing shard
    gives the new ones its share. Going from 3 to 4 shards moves 4,096
    slots, a quarter, and nothing else.
  - **Removing shards:** the shards past the new count give all their
    slots to the others; then their StatefulSets, their volumes
    (PersistentVolumeClaims) and their nodes go. The volumes hold none of
    the cluster's data by then, only the nodes' identity and their view of
    the cluster, which would confuse a shard added later on them.
  - **How slots move:** one move at a time, each a `CLUSTER MIGRATION
    IMPORT` on the destination master. The engine copies the slots' keys,
    streams the writes made meanwhile, pauses writes for an instant and
    hands the slots over; clients never see an `ASK`. The source keeps
    serving the slots until then.
  - **Write load:** on engine 1.2.0, change the shard count only while
    writes are light, or pause them: a move under heavy writes can lose
    some (kividbio/kividb#331, fixed in engine 1.2.1, the default from
    operator 0.7.1).
  - **Failures:** a move that fails leaves the slots with the source,
    and is tried again after 30 s (`status.cluster.rebalance.lastError`,
    a `SlotMoveFailed` Event). If the destination restarts during a move,
    engine 1.2 deletes the keys it had received for slots it does not
    own when it starts again. On 1.1.x they stay on it, unreachable
    (`MOVED`) but counted by `DBSIZE` and saved in its snapshots, until
    those slots are moved to it again (kividbio/kividb#108).
  - **Meanwhile:** rolling restarts wait until the change is done; a
    stuck pod is still replaced. Moves wait for every pod to be ready and
    the cluster to serve every slot. A change can be changed again half
    way: the shards of both counts are kept until the slots are where the
    last one says.
- **Not yet:** `bootstrapFromSnapshot`. A replicated cluster cannot be
  seeded from a sharded cluster's backup either: it is refused before any
  restore Job runs (`status.bootstrap.phase: Failed`, a `BootstrapRefused`
  Event).

**Services**, all ClusterIP; the operator never creates a load balancer:

| Service | Selects | For |
|---|---|---|
| `<cluster>` | every pod | a seed address for cluster clients |
| `<cluster>-shard-<i>` | shard `i`'s pods | one shard |
| `<cluster>-replicas` | every replica | reads from replicas |
| `<pod>` (one per pod) | that pod (`statefulset.kubernetes.io/pod-name`) | a stable address per node |
| `<cluster>-<i>-headless` | shard `i`'s pods, not-ready included | each pod's DNS name, `<pod>.<cluster>-<i>-headless.<ns>.svc`; the only one with the agent port |

#### Access from outside Kubernetes

A cluster client connects to one address, then follows `MOVED` to the
address each node announces: by default the pod's DNS name, which only
resolves inside Kubernetes. To reach the cluster from outside, expose
**every pod** with a Service of your own and label it
`kividb.io/announce: "true"`; the node then announces that Service's
address instead.

```yaml
apiVersion: v1
kind: Service
metadata:
  name: cache-0-0-public
  labels:
    kividb.io/announce: "true"
spec:
  type: LoadBalancer
  selector:
    statefulset.kubernetes.io/pod-name: cache-0-0
  ports:
    - port: 6380        # must be the cluster's client port
      targetPort: 6380
```

- **The address** is the load balancer's (`status.loadBalancer.ingress`,
  hostname first), or the `kividb.io/announce-address` annotation
  (`host` or `host:port`) for a Service without one of its own: a
  NodePort behind an address you know, an ingress controller's TCP route.
- **The port must be the client port.** A node announces one port, to
  clients and to the other nodes alike
  ([kividbio/kividb#110](https://github.com/kividbio/kividb/issues/110)),
  so a Service that serves another port, or an annotation that names one,
  is refused. Engine 1.2 adds `cluster-announce-client-port`, a port for
  clients only, which would lift this; the operator does not use it yet.
- **Which Services count.** By default, every Service in the cluster's
  namespace that has the label and selects one of the cluster's pods. To
  choose them by name, list them in `spec.cluster.announceServices`; the
  operator then reads only those, and each still needs the label:

  ```yaml
  spec:
    shards: 1
    replicas: 1
    cluster:
      announceServices: [cache-0-0-public, cache-0-1-public]
  ```

  Set the list to say exactly which Services count. A pod whose Service
  is not listed announces its DNS name.
- **Hostnames and IPv4 addresses** only.
- **Everyone sees the outside address,** clients inside Kubernetes too,
  since a node announces one address. Inside clients then go through the
  load balancer. If you restrict it with `loadBalancerSourceRanges`, allow
  the pod network as well: kube-proxy applies the ranges to traffic from
  inside the cluster too, and inside clients would time out.
- **The operator never creates, changes or deletes these Services.** It
  reads them, and reconciles when one changes. Deleting one puts the
  pod's DNS name back.
- **Condition `ExternallyAccessible`**, once any pod is exposed or
  `announceServices` is set:

  | Reason | Status | Means |
  |---|---|---|
  | `AllPodsExposed` | True | every pod announces an outside address |
  | `PartiallyExposed` | False | some pods are not exposed: outside clients are sent to every node and cannot reach those |
  | `WaitingForAddress` | False | a Service has no load-balancer address yet |
  | `AnnounceServiceProblem` | False | a Service serves the wrong port, its address cannot be announced, two Services expose one pod, or a Service in `announceServices` exposes no pod |

### `podAnnotations` / `podLabels`

Merged onto every pod's metadata, in addition to the operator's own
`app.kubernetes.io/*`, `kividb.io/cluster` and `kividb.io/role` labels.
The labels the StatefulSet selects its pods by win: a `podLabels` key
that would set `app.kubernetes.io/name`, `app.kubernetes.io/instance`,
`kividb.io/cluster` or, on a sharded cluster, `kividb.io/shard` to
another value is ignored, as the API server refuses a StatefulSet whose
pods its selector does not match. `kividb.io/role` is ignored too: the
operator sets each pod's role itself. A `PodLabelsIgnored` Warning Event
names the keys ignored, once each time they change. Every other key,
`app.kubernetes.io/managed-by` too, is set as given.

### Status fields (read-only, set by the operator)

```yaml
status:
  phase: Running   # Pending | Provisioning | Running | Degraded | FailingOver | Error
  masterPod: my-cluster-1
  pods:
    - name: my-cluster-0
      role: replica
      ready: true
      replicationOffset: 184320
    - name: my-cluster-1
      role: master
      ready: true
      replicationOffset: 184320
      replID: 9179439ba2951dfa54bd550abc5bc2fd1485bbac  # the master's stream
      runID: 3f1c...                                  # the engine's run_id
      incarnation: 6b0e.../0                          # pod UID / container restarts
  lastFailoverTime: "2026-06-12T03:14:22Z"
  observedGeneration: 7
  conditions:
    - type: Ready
      status: "True"
      reason: AllPodsReady
      message: "master=my-cluster-1, 3 pod(s) ready"
    - type: Persistence
      status: "True"             # "False", reason AppendOnlyDisabled, when a KividbConfig sets appendonly no
      reason: AppendOnlyFile
      message: "appendonly yes, appendfsync everysec: ..."
```

`AgentTokenCurrent` says whether every agent of the cluster takes the
cluster's own token (see [The agent token](#the-agent-token)).

Other conditions come and go with what they report: `RolloutProgressing`,
`ShardSwitchover`, `ExternallyAccessible`, `Bootstrapped` (a cluster with
`bootstrapFromSnapshot`, see
[BACKUP_RESTORE.md](BACKUP_RESTORE.md#supported-bootstrap-a-new-cluster-from-a-snapshot-040)),
and, in a sharded cluster,
`MasterRestartedEmpty` (reason `FailingOver`, `Stalled`, `FailedOver` or
`DataLost`) for 10 minutes after a shard master came back with less than
its replica held. A sharded cluster's `status.pods[]` also carry `keys`,
`runID` and `incarnation`, which that check compares with.

Backup outcomes are no longer summarized on `KividbCluster.status` — look
at the [`KividbSnapshot`](#kividbsnapshot-read-only) objects for a given
cluster instead (`kubectl get kdbs -l kividb.io/cluster=my-cluster`),
which carry per-run detail this single-cluster status block couldn't.

## KividbConfig

```yaml
apiVersion: kividb.io/v1alpha1
kind: KividbConfig
metadata:
  name: my-cluster-config
spec:
  directives:
    maxmemory: "1073741824"        # bytes
    threads: "4"
    # appendonly: "no"             # the operator writes appendonly yes unless this says otherwise
    loglevel: "notice"
    notify-keyspace-events: "Ex"
    slowlog-log-slower-than: "10000"
  tls:
    enabled: true
    port: 6443                      # default shown (0 or unset: 6443); 1-65535, see below
    certSecretRef:
      name: my-cluster-tls
      certKey: tls.crt              # default shown
      keyKey: tls.key                # default shown
      caKey: ca.crt                  # no default: leave it unset to skip client-cert verification
```

- `directives`: any directive kividb's `--configfile` accepts (see
  kividb's own `COMMANDS.md`/`--help` for the full list — this operator
  does not maintain a duplicate list and does not validate directive
  *names*, only that you don't set the operator-owned ones below). Values
  are always strings; kividb parses them itself.

  **A directive the engine refuses stops the server at startup.** Since
  1.0.5 an unknown name or a value that does not parse is fatal (`Bad
  directive or wrong number of arguments`, exit 1). Engine 1.2 accepts
  Redis's own settings that mean nothing to KiviDB with a warning, so a
  carried-over `redis.conf` starts, and now applies settings earlier
  versions ignored in the file; a name that is neither KiviDB's nor
  Redis's, or a bad value, still stops it. Check a `KividbConfig` against
  the engine version before you apply it:
  - **On a running cluster,** the change rolls out one pod at a time,
    replicas first, and a pod that crash-loops is not ready, so nothing
    else is replaced: the rollout stalls after the first pod and the
    cluster keeps serving. Fix or revert the `KividbConfig` and the
    stuck pod is replaced. A pod that restarts on its own in the meantime
    reads the new file too (the config is a mounted Secret, updated in
    place), and crash-loops the same way.
  - **On a new cluster, or a restart of every pod** (a cold restart after
    the nodes went away), every pod reads the file at once and every pod
    is down until the directive is fixed.

  **Do not set** `replicaof`, `port`, or `aclfile` — they are overwritten
  by the operator regardless of what's in `directives` (replication
  topology is managed dynamically at runtime, not via the config file;
  `port` and `aclfile` are pinned so the operator's own probes/mounts stay
  correct).

  **Each directive is one line** of the config file, its name, a space
  and its value, and the engine reads the line back word by word: a name
  that is not one plain word (empty, or with whitespace or a quote), or a
  value with a line break, is refused (`InvalidSpec`).

  **`dir`** must stay on the pod's volume, `/data`: the engine keeps its
  snapshot and append-only file in it. A relative `dir`, or an absolute
  one under `/data`, is passed through, and backups and restores use it.
  The engine does not create it, so the pods get an init container,
  `data-dir`, that makes it before the engine starts, with the volume's
  group and mode, and leaves one that is there as it is. One that
  resolves outside `/data` (`/data/../tmp` included, the value read as
  the engine reads it), or that is not one value, is refused, `Ready`
  `False` with reason `InvalidSpec`, and the cluster's objects are left
  as they are (see
  [TROUBLESHOOTING.md](TROUBLESHOOTING.md#a-kividbconfig-dir-off-the-volume-invalidspec)).

  A change to `dir` moves where the engine looks, not its files, and
  takes effect when a pod is replaced. The engine gets a `dir` under
  `/data` on its command line too, so one that restarts in its pod (a
  crash, out of memory) keeps the `dir` it started with. A pod made
  without one (on a cluster with no `dir`, or by operator 0.7.1 or
  earlier) has no such flag, and its engine reads `dir` from the config
  file each time it starts. While a change is held (below), the config
  file keeps the `dir` it has, so such an engine starts where its files
  are. When a change goes ahead on a cluster with replicas, the config
  file gets the new `dir` at once: if such an engine restarts in its pod
  before the rollout replaces it and the new directory is not there, it
  does not start, and its files stay where they are; if the directory is
  there, left over from an earlier `dir`, it starts on whatever that holds
  (older files, or none), comes up Ready, and writes there from then on.
  The files it ran on until then are left where they were, on the volume
  but no longer served, and a backup taken then holds what it now runs
  on.

  A change to `dir` that would move a running pod's files is held where
  nothing could resync them. On a sharded cluster, replicas or not, it is
  not supported yet: each node keeps its `nodes.conf` there too, and
  would come back as a new node. On a replicated cluster with no replica
  Ready and in sync, the new pod would start empty, and the scheduled
  backups would upload that. The rollout reports the hold
  (`RolloutProgressing` `False`, reason `WouldLoseData`, naming each pod
  and where its files are and would go). Until it ends, the StatefulSet
  keeps its current pod template, all of it, and the config file keeps
  its current `dir` line (its other directives are updated): a pod
  recreated meanwhile, by a node drain, an eviction, node loss, `kubectl
  delete pod` or a `KividbDbOps` restart, and an engine that restarts in
  its pod, start in the directory their files are in. Other changes to
  the pod template (an image, resources) wait too; the replica count does
  not. A StatefulSet that is gone while its pods or volumes are (deleted
  with `--cascade=orphan`) is not made again until the hold ends, since it
  would be made from the new template; one scaled to 0 is held for the
  pods it would make again. Holding back only the parts of the template
  that decide where the files are would let the pods roll for the rest,
  restarting a cluster with no replica for a change that is held.

  The way out is to set `dir` back, or, on a replicated cluster whose
  master is Ready, to add a replica (`spec.replicas: 1`). The replica is
  made from the template kept, so it starts in the master's directory and
  syncs there; once it is Ready and in sync the hold ends, and the rollout
  moves the pods one at a time, the replica first, the master after
  handing over to it. While the master is not Ready, setting `dir` back is
  the only way out, since a replica would have nothing to sync from. There
  is no way to have a held pod start empty on the new `dir`: deleting it
  brings it back in the directory its files are in. On a replicated
  cluster with a replica Ready and in sync, a change to `dir` is not held:
  the rollout replaces the replicas first, which resync, and the master
  hands over before its own restart. Either way, a pod whose `dir` moves
  is not replaced as a stuck pod: one not Ready is replaced only as a
  replica, once the others are healthy, so that it resyncs.

  Each StatefulSet records the `dir` its pod template and the config file
  were last applied for (the `kividb.io/data-dir` annotation, on the
  StatefulSet, not its pods). A pod made by operator 0.7.1 or earlier
  has no `data-dir` init container and may run in a `dir` made by hand:
  when a change to `dir` is involved, the operator asks its engine where
  its files are (`CONFIG GET dir`, through the agent, in the background).
  While an engine cannot say (it is not running, or an ACL denies
  `CONFIG` to the default user), the change is held, and the message says
  the operator could not ask: see
  [TROUBLESHOOTING.md](TROUBLESHOOTING.md#where-a-pod-keeps-its-files)
  for how to see where the files are. A change to any other directive is
  never held for this.

  Backups ask the engine where its files are (`CONFIG GET dir`). If an ACL
  denies `CONFIG` to the default user, which the agent uses, a pod whose
  `dir` is under `/data` backs up the directory its own `--dir` names;
  one with no `--dir` backs up `/data`, which, on a pod made by operator
  0.7.1 or earlier with a `dir` set, holds no files or older ones, so
  allow the default user `CONFIG GET` there.

  A `dir` with `$(` in it is refused (`InvalidSpec`): Kubernetes would
  expand it as a variable (`$(POD_NAME)`) on the engine's command line,
  but not where the init container makes the directory, so the two would
  differ. A cluster that already runs with one (operator 0.7.1 passed it
  to the engine as written, so it runs in a directory of that literal
  name, made by hand) gets the condition on upgrade, and none of its
  objects is changed until `dir` is fixed. Fixing it moves the files, so
  take the way out for a `dir` off the volume
  ([TROUBLESHOOTING.md](TROUBLESHOOTING.md#a-kividbconfig-dir-off-the-volume-invalidspec)):
  with replicas, wait until they are in sync, then set a `dir` without
  `$(`; with none, take a copy first.

  **`bind`**: unless you set `bind` or `protected-mode` yourself, the
  operator sets `bind 0.0.0.0`, the address kividb has always listened on.
  kividb v1.1.0 and later enforce protected mode as Redis does: while the
  `default` user has no password and no `bind` was configured, they refuse
  every client that is not on the pod's own loopback, other pods' replication
  included. An explicit `bind` turns that off, so a cluster without a
  password stays reachable inside Kubernetes, as it was on earlier engines.
  Protect such a cluster with a password (`aclConfigRef`) and a
  `NetworkPolicy`.

- `tls`: requires the referencing `KividbCluster`'s `spec.variant` to be
  `tls` or `full` — see [Variants](#variants). `certSecretRef` names a
  Secret matching the standard `kubernetes.io/tls` Secret's default key
  layout, so a cert-manager-issued `Certificate`'s Secret can usually be
  referenced directly without relabeling keys.

  `caKey` has no default. A cert-manager Secret carries `ca.crt`, but the
  operator mounts it, and so asks for client certificates, only when
  `caKey` names it.

  With a CA (`caKey`), kividb v1.1.0 and later **require a client
  certificate** signed by that CA, as Redis does; earlier engines accepted
  TLS clients without one. To accept clients without a certificate, add the
  directive `tls-auth-clients: optional` (verify a certificate when one is
  sent) or `"no"` (never ask). The Services carry the TLS port too (named
  `tls`; see [`services`](#services--master-and-replica-exposure)).
  With TLS enabled, `port` must differ from every other port of the pod:
  the cluster's `spec.port`, the agent's (8081), the exporter's (9121)
  when monitoring is on, and in a sharded cluster the cluster bus port
  (`spec.port` + 10000). A clash is refused before anything is applied.

A `KividbConfig` is standalone: create it once, reference it from as many
`KividbCluster`s as share the same tuning/TLS needs via `spec.configRef`.
Its `status.usedBy` list tracks the names of `KividbCluster`s currently referencing it
(also visible via `kubectl get kdbc -o wide`).
Deleting one while a cluster still references it does not remove it: it
holds the `kividb.io/in-use` finalizer while `status.usedBy` is non-empty,
stays Terminating with the condition `DeletionBlocked` and a Warning Event
(reason `InUse`) naming the clusters, and goes away by itself once none
references it. The same holds for `KividbAclConfig` and
`KividbSnapshotConfig`. See [INSTALL.md](INSTALL.md#uninstalling) for
uninstalling the operator while configs still hold the finalizer.

## KividbAclConfig

> **On kividb before v1.0.5 the `default` user's password does not keep
> unauthenticated clients out.** A client that never sends `AUTH` is
> treated as `default` (see [KIVIDB_ENGINE_ISSUES.md](KIVIDB_ENGINE_ISSUES.md),
> issue 1). v1.0.5 and later enforce it, including v1.3.0, the default image of this release. If you
> pin an older engine with `spec.image`, limit who can reach the cluster's
> Services with a NetworkPolicy.

```yaml
apiVersion: kividb.io/v1alpha1
kind: KividbAclConfig
metadata:
  name: my-cluster-acl
spec:
  requirePassSecretRef:
    name: my-cluster-default-password
    key: password
  users:
    - name: app
      passwordSecretRef:
        name: my-cluster-app-password
        key: password
      keyPatterns: ["~cache:*", "~session:*"]
      channelPatterns: ["&*"]
      commandRules: ["+@all", "-flushall", "-flushdb", "-config"]
    - name: readonly
      noPass: false
      passwordSecretRef:
        name: my-cluster-readonly-password
        key: password
      commandRules: ["+@read"]
```

- If no `users` entry is named `default`, one is synthesized: it uses
  `requirePassSecretRef` if set, otherwise it's `nopass` (open access).
- Every user needs either `noPass: true` or a `passwordSecretRef`.
- Defaults when a user's field is omitted: `keyPatterns: ["~*"]`,
  `channelPatterns: ["&*"]`, `commandRules: ["+@all"]`, `enabled: true`.
- Passwords are hashed (SHA-256, matching kividb's own ACL storage) into
  the operator-managed `<cluster>-auth` Secret; the plaintext only ever
  lives in the Secret(s) you provide via `passwordSecretRef`.
- The `agent` sidecar authenticates its own local RESP connections using
  the **default** user's password (same secret reference), so it can
  still run `PING`/`INFO`/`REPLICAOF`/backups after you turn on auth.
- Referenced the same way as `KividbConfig`: create once, point any
  number of `KividbCluster`s at it via `spec.aclConfigRef`.
  Its `status.usedBy` list tracks the names of `KividbCluster`s currently referencing it
  (visible via `kubectl get kdbacl -o wide`).

### Changing the default user's password

The pods read the default user's password at startup (the agent, the
exporter and, in a sharded cluster, `masterauth`), so a change, a new
password or its removal, restarts them one at a time. So that neither a
client nor a replica is refused meanwhile, both passwords are accepted
until every pod runs with the new one:

1. Before any pod restarts, the pods still on the previous password are
   given the new one live: `ACL SETUSER default #<hash>` adds it next to
   the old one; for a removal, `ACL SETUSER default nopass`. Each is
   annotated `kividb.io/auth-widened: <generation>`. If one cannot be
   (`PasswordOverlapFailed` Warning), the rollout waits.
2. Pods started during the rollout get an ACL file that accepts both
   passwords (or none, when either side has none: a user without a
   password accepts any).
3. When every pod runs with the new password, the ACL file is rendered
   with it alone and every pod reloads it (`PasswordChanged` Event); the
   previous password stops working only then, as soon as the pods have the
   updated file (the kubelet takes up to a minute or two to refresh a
   Secret volume).

Clients can therefore move to the new password at any time after the
operator has seen the change (it reconciles every 10 s). Setting a
password on a cluster that had none keeps it open until the rollout is
over. If the rollout cannot finish, the previous password stays valid.

> **Live-tested caveat:** kividb currently accepts and correctly reports
> (via `ACL GETUSER`) negative `commandRules` entries like `-flushall`,
> but does not actually enforce them — a user configured with
> `+@all -flushall` can still run `FLUSHALL`. Don't rely on negative
> command rules as a security boundary until this is fixed upstream. See
> [ROADMAP.md](ROADMAP.md#known-upstream-kividb-issues-confirmed-by-live-testing-2026-07-23).

## KividbSnapshotConfig

```yaml
apiVersion: kividb.io/v1alpha1
kind: KividbSnapshotConfig
metadata:
  name: my-cluster-backups
spec:
  schedule: "0 * * * *"        # standard cron, hourly
  retention: 24                 # keep the last 24 snapshots; 0 = keep all
  source: master                 # default shown, and recommended -- see below
  timeoutSeconds: 900            # bounds the whole backup+upload run
  s3:
    endpoint: "https://s3.us-east-1.amazonaws.com"
    bucket: "my-kividb-backups"
    region: "us-east-1"
    pathPrefix: "prod"
    forcePathStyle: false        # set true for most self-hosted MinIO
    insecureSkipTLSVerify: false # dev/test self-signed MinIO only
    credentialsSecretRef:
      name: my-cluster-s3-creds
      accessKeyIdKey: accessKeyId        # default shown
      secretAccessKeyKey: secretAccessKey # default shown
  jobResources:
    requests: {cpu: "50m", memory: "64Mi"}
    limits: {cpu: "250m", memory: "256Mi"}
```

`schedule` and `s3` are required. `schedule` is checked the way
Kubernetes checks a CronJob's (five fields, or a descriptor such as
`@hourly`, and no `TZ=` or `CRON_TZ=` prefix); one it would refuse is
reported on each referencing cluster as `InvalidSpec`, and nothing of
that cluster is applied until it is fixed. Any S3-compatible endpoint
works: AWS S3, MinIO, Ceph RGW, Backblaze B2, Cloudflare R2, etc.

### `source`: master or replica

`source` picks which role's pod the scheduled backup Job targets:

- **`master` (default, recommended).** The master always holds the most
  complete, up-to-date data. kividb's own replication currently has no
  guaranteed bound on replica lag, so a replica-sourced snapshot can be
  measurably stale in a way that's hard to predict from outside.
- **`replica`.** Trades that small, variable staleness window for zero
  `BGSAVE` I/O impact on the pod actually serving writes — worth it if
  your workload is write-latency-sensitive and you can tolerate backups
  that lag by an unknown amount. Requires at least one replica (`spec.replicas
  >= 1` on the `KividbCluster`); if none is ready when the schedule fires,
  the run fails rather than silently falling back to the master.

Each scheduled run creates a [`KividbSnapshot`](#kividbsnapshot-read-only)
recording which pod and role it actually used, so you can audit this after
the fact even if `source` or the cluster's replica count changes over
time.

A `KividbSnapshotConfig` is standalone: create once, reference from any
number of `KividbCluster`s via `spec.snapshotConfigRef`.
Its `status.usedBy` list tracks the names of `KividbCluster`s currently referencing it
(visible via `kubectl get kdbsc -o wide`). It also names each cluster
whose `bootstrapFromSnapshot` restores a snapshot this config made, until
that bootstrap completes: the restore Job reads this config, not the
cluster's own `snapshotConfigRef`, so a delete waits for the restore as
it does for a cluster that references the config. See
[BACKUP_RESTORE.md](BACKUP_RESTORE.md) for the manual restore procedure
and how to trigger an out-of-schedule backup.

## KividbSnapshot (read-only)

```yaml
apiVersion: kividb.io/v1alpha1
kind: KividbSnapshot
metadata:
  name: my-cluster-backups-20260721t000004z
spec:
  clusterRef:
    name: my-cluster
  snapshotConfigRef:
    name: my-cluster-backups
status:
  phase: Succeeded              # Pending | InProgress | Succeeded | Failed
  startTime: "2026-07-21T00:00:04Z"
  completionTime: "2026-07-21T00:00:41Z"
  sourcePod: my-cluster-1
  sourceRole: master
  objectKey: "prod/default.my-cluster/my-cluster-1-20260721T000004Z.tar.gz"
  sizeBytes: 483920104
  durationMs: 37211
  error: ""                      # populated only when phase is Failed
```

For a sharded cluster, `objectKey` is the run's `manifest.json` and
`status.shards[]` lists each shard's `index`, `sourcePod`, `sizeBytes`
and, on failure, `error`. See
[BACKUP_RESTORE.md](BACKUP_RESTORE.md#sharded-clusters).

You don't create these — the operator creates exactly one per backup Job
run, named after the owning `KividbSnapshotConfig` and timestamp. List a
cluster's backup history with:

```sh
kubectl get kdbs -l kividb.io/cluster=my-cluster --sort-by=.status.startTime
```

`status` is a genuine subresource (`kubectl edit` on `.spec` won't touch
it) — the operator populates it by reading the backup Job's termination
message, not by scraping logs, so it's available even if you're not
collecting pod logs anywhere. See [ARCHITECTURE.md](ARCHITECTURE.md) for
how that plumbing works.

## KividbDbOps

```yaml
apiVersion: kividb.io/v1alpha1
kind: KividbDbOps
metadata:
  name: my-cluster-restart
spec:
  clusterRef:
    name: my-cluster
  op: restart            # the only op
  restart:
    method: InPlace      # the only method, and the default
status:
  phase: Running         # Pending | Running | Completed | Failed
  restart:               # my-cluster-0 is the master
    completedPods: [my-cluster-1]
    currentPod: my-cluster-2
    pendingPods: [my-cluster-2, my-cluster-0]
```

A rolling restart of the pods of the cluster in the same namespace, one
at a time: the replicas by name, then the master (in a sharded cluster,
the shard masters), except that a replica still to be restarted that is
the only unhealthy pod goes first. Before each pod, every other pod must
be there, Ready and in sync. A master with a replica is asked to hand its
role over first (a switchover, or `CLUSTER FAILOVER` in a shard) and is
restarted as a replica; a master without one is restarted in place. The
next pod goes once the restarted one is back, Ready and in sync and, in a
sharded cluster, once every slot is served. A wait for the rest of the
cluster or for a restarted pod shows on the `WaitingForCluster`
condition; a wait for a handover, in `status.message`.

The op fails, saying which pod, if the rest of the cluster is not healthy
for 5 minutes, if a master has not handed over in 5 minutes (it withdraws
the request), or if a restarted pod is not back in 60 minutes. That pod still
comes back on its own; a new op restarts every pod again.

The ops of one cluster run one at a time, oldest first (one that has
started stays first); the others stay
`Pending` with the condition `Queued`. An op that has finished,
`Completed` or `Failed`, is not run again: to restart again, create a new
one ([sample](../config/samples/kividb.io_v1alpha1_kividbdbops_restart.yaml)).
`kubectl get kdbops` shows each op's cluster, op, phase and age.

`spec.maxRetries` and `spec.restart.onlyPendingRestart` are in the CRD
but the operator does not act on them yet.
