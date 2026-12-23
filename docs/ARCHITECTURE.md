# Architecture

kividb-operator manages `KividbCluster` custom resources: each one is a
single-master, N-replica [kividb](https://kividb.io)
cluster (kividb is a Redis-RESP-compatible store). This document explains
the design decisions behind the operator and walks through exactly what
happens during reconciliation, failover, and backup.

## Six CRDs, not one

A `KividbCluster` does not embed its configuration, ACL users, or backup
settings directly. Those live in three separate, reusable kinds —
`KividbConfig`, `KividbAclConfig`, `KividbSnapshotConfig` — that a cluster
references by name (`spec.configRef`, `spec.aclConfigRef`,
`spec.snapshotConfigRef`). A fourth kind, `KividbSnapshot`, is a
read-only record the operator creates per backup run, and a fifth,
`KividbDbOps`, asks for one operation on a cluster (a rolling restart).
See [CONFIGURATION.md](CONFIGURATION.md) for all six.

This split exists so that:

- Tuning/ACL/backup configuration can be shared across clusters (e.g. one
  `KividbSnapshotConfig` pointing at a shared S3 bucket, referenced by
  several `KividbCluster`s) without copy-pasting the same block into every
  cluster's spec.
- The operator never has to own a ConfigMap or Secret that *you* also feel
  the need to hand-edit — `KividbConfig`/`KividbAclConfig` are the actual
  user-facing objects; the ConfigMap/Secret the operator renders from them
  are pure implementation detail.
- Each kind's schema can evolve independently. Adding a new S3 provider
  quirk to `KividbSnapshotConfig`, for instance, doesn't touch
  `KividbCluster`'s schema at all.

## Why an agent sidecar?

kividb speaks only the RESP protocol on a single TCP port. It has:

- no HTTP health or metrics endpoint,
- no built-in object-storage upload for snapshots,
- and fixed persistence file names — `dump.kdb` and `appendonly.aof`, in
  the directory it changes into at start (`dir`, by default its working
  directory, `/data`); it ignores `dbfilename` and `appendfilename`.

A Kubernetes controller cannot cheaply speak RESP itself for routine probe
traffic, cannot easily run `tar`+S3-upload logic inside the kividb
container image (which ships only the `kividb` binary), and Kubernetes
probes need HTTP/TCP/exec, not an arbitrary binary protocol.

So every kividb pod runs two containers, plus a third when metrics are
requested:

| Container | Image | Role |
|---|---|---|
| `kividb` | `spec.image`, or `docker.io/kividb/kividb:v1.3.0` if unset | The database itself. `workingDir: /data`, `--configfile /etc/kividb/kividb.conf`. |
| `agent`  | `spec.agentImage` (defaults to the operator's own agent image) | A small Go HTTP sidecar (`cmd/agent`) that translates HTTP calls from the controller into RESP commands against `127.0.0.1:<port>`, and owns all S3 backup logic. |
| `redis-exporter` | `spec.exporterImage` (defaults to `oliver006/redis_exporter`), only when `spec.monitoring.enabled: true` | The de facto standard Prometheus exporter for Redis-protocol stores, scraped separately from the agent's own lightweight `/metrics` -- see [CONFIGURATION.md](CONFIGURATION.md#monitoring). |

The `kividb` and `agent` containers mount the same `data`
PersistentVolumeClaim at `/data`, so the agent can read/tar the snapshot
files kividb writes without any network hop. When a `KividbConfig`'s
`dir` is a directory under `/data`, the pod also gets an init container,
`data-dir` (the agent image, `agent make-data-dir`), which makes that
directory before kividb starts: kividb changes into it and does not
create it. kividb gets it as `--dir` too, so a restart in the pod keeps
it. `redis-exporter` talks to
kividb purely over the network (`127.0.0.1:<port>`, same as any Redis
client) and mounts nothing.

The agent's HTTP contract (`internal/agentapi/types.go`) is intentionally
tiny:

```
GET  /healthz     liveness  (process up; never touches kividb)
GET  /readyz      readiness (real RESP PING; gates Service membership)
GET  /status      {role, connected, masterHost, masterPort, replicationOffset, lastSaveUnix, aofEnabled}
POST /promote     REPLICAOF NO ONE
POST /replicaof   {host, port}  ->  REPLICAOF host port
POST /acl/reload  ACL LOAD
POST /backup      BGSAVE, wait, tar.gz, upload to S3, prune old backups
GET  /metrics     Prometheus text exposition, derived from INFO
```

The controller never speaks RESP directly — it only calls this HTTP API,
once per pod per reconcile.

## Role assignment: labels, not ordinals

A naive design ties "master" to StatefulSet ordinal 0. That falls apart the
moment ordinal 0 fails and a replica has to take over permanently (or
until ordinal 0's pod comes back and would otherwise reclaim the role it
no longer deserves).

Instead, every kividb pod carries a label the controller manages directly:

```
kividb.io/role: master   # or: replica
```

The **master Service** (`<cluster>-master`) and **replica Service**
(`<cluster>-replicas`) select purely on this label plus the cluster
identity label. A failover is therefore just: pick a replica, promote it,
move the label. No Service object changes, no DNS changes, no client
reconnect-to-a-different-name required — clients that connect to
`<cluster>-master` keep the same address; Kubernetes' Endpoints controller
updates which pod IP sits behind it.

```mermaid
flowchart LR
    subgraph Services
        M[Service: cluster-master]
        R[Service: cluster-replicas]
    end
    subgraph "StatefulSet: cluster (pods, role is a label, not an ordinal)"
        P0["pod-0\nrole=master"]
        P1["pod-1\nrole=replica"]
        P2["pod-2\nrole=replica"]
    end
    M -. selects role=master .-> P0
    R -. selects role=replica .-> P1
    R -. selects role=replica .-> P2
```

## Reconcile loop

Every `KividbCluster` reconcile (`internal/controller/kividbcluster_controller.go`)
does, in order:

1. Resolve `spec.configRef`/`spec.aclConfigRef`/`spec.snapshotConfigRef`
   to their `KividbConfig`/`KividbAclConfig`/`KividbSnapshotConfig`
   objects (each nil-safe: an unset ref just means "use built-in
   defaults", but a ref naming a *nonexistent* object fails the reconcile
   loudly rather than silently falling back).
2. Resolve every Secret referenced by the `KividbAclConfig` (requirepass +
   per-user passwords) and render the ACL file content in memory
   (`renderACLFile`), hashing passwords with SHA-256 exactly like kividb's
   own `ACL SETUSER ... >password` would.
3. Create/update the `<cluster>-auth` Secret (ACL file) and
   `<cluster>-config` Secret (kividb.conf, rendered from the
   `KividbConfig`'s `spec.directives` plus the operator-owned
   `port`/`aclfile`/TLS directives, and `appendonly yes` /
   `appendfsync everysec` unless the `KividbConfig` says whether the
   append-only file is on — `replicaof` is deliberately never
   written here; topology is runtime-managed, not config-file-managed).
4. Create/update the headless, master and replica Services.
5. Create/update the StatefulSet (pod template only; `Selector`,
   `ServiceName` and `VolumeClaimTemplates` are set once at creation time
   and never touched again, since the Kubernetes API server rejects
   changes to those fields on an existing StatefulSet). The image comes
   from `spec.image` verbatim (`docker.io/kividb/kividb:v1.3.0` if unset — see
   [CONFIGURATION.md](CONFIGURATION.md#image-and-variant) for why
   `spec.variant` never affects this); TLS cert/key/CA are mounted from
   the `KividbConfig`'s `tls.certSecretRef` when `tls.enabled` is true.
6. Create/update (or delete, if `spec.snapshotConfigRef` is unset) the
   backup CronJob, and reconcile the cluster's `KividbSnapshot` records
   (next-next section).
7. List the cluster's pods and run **role reconciliation** (next section).
8. Move the master role if something asks for it (the master pod is being
   deleted, a step-down, a `kividb.io/switchover-to` request: see
   [Planned switchovers](#planned-switchovers)); otherwise, during a
   password change, make the pods still on the previous password accept
   the new one, then move one outdated pod onto the current template.
9. Write `status` (phase, masterPod, per-pod role/ready/offset, conditions).
10. Requeue after 10 seconds — this periodic tick, plus a Pod-watch that
   maps any pod's readiness change back to its owning `KividbCluster` via
   the `kividb.io/cluster` label (`mapPodToCluster`), is what makes
   failover detection happen continuously rather than only when someone
   edits the CR.

## Failover, step by step

`internal/controller/failover.go`'s `reconcileRoles` runs every pass:

1. Call `GET /status` on every *Ready* pod's agent. Unreachable/not-ready
   pods are recorded but not queried.
2. Find whichever pod currently carries `kividb.io/role: master`.
3. **Bootstrap** (no pod carries the label yet, e.g. brand-new cluster):
   pick the ready pod with the lowest offset/name (all-zero on a fresh
   cluster, so effectively the first ready pod), call `POST /promote` on
   it, label it master.
4. **Failure detection**: if the labeled master pod is missing entirely,
   or its `Ready` condition has been `False` for at least
   `spec.failover.unhealthyThresholdSeconds` (default 30s), or its agent
   reports a role other than master, a failover is triggered (unless
   `spec.failover.enabled: false`; a missing master whose engine no
   longer answers is first waited for, step 5). So is one for a master
   that **came back behind its replicas**. This needs evidence that the master's
   engine restarted since the status last recorded it as the master: a
   new engine `run_id` (`status.pods[].runID`) or, from an agent that does
   not report one, a new pod UID or a container restart
   (`status.pods[].incarnation`). Offsets of a master that kept running
   are never taken as lost writes: two readings moments apart, or one
   taken just after a switchover, can disagree without a write being
   lost. The restarted master lost writes if it went on with its stream
   (`status.pods[].replID`, recorded only while the pod reports being that
   stream's master, and cleared when the role moves) from a lower offset,
   or started a new stream, as a killed engine does (a master that comes
   back under a new `master_replid` with the recorded stream as its
   `master_replid2`, holding it through `second_repl_offset - 1` at or
   past the recorded offset, went on with that stream and stays the
   master); and a replica that
   was in sync, and has not been resynced from it yet, holds more. Letting
   the replicas resync from it would drop, on every copy, the writes it
   acknowledged after its last snapshot; the replica holding the most is
   promoted instead and the restarted pod becomes its replica
   (`MasterRestartedBehind` Event). Its writes are held (`CLIENT PAUSE
   WRITE`) from before the promotion until it follows the new master and
   its clients have been disconnected, as in a planned switchover: what it
   acknowledged after coming back is discarded with its data. The status
   keeps a pod's last offset, key count, run and stream while it cannot be
   asked, which is what makes this, and the empty-replica check below,
   work across the pod's restart.
5. **Election**: among the remaining ready pods, the one with the highest
   `replicationOffset`. A master whose pod is gone or replaced (a new
   UID), and whose engine no longer answers, is first waited for until
   its new pod is Ready and has reported, for `failover.restartWaitSeconds`
   at most from when it was found gone (`FailoverWait`): back on its
   volume in time, it goes through step 4's comparison instead. Not when
   its replacement pod is unschedulable, or nothing (no address, no
   engine run) was recorded for it. When no Ready replica was in sync
   with it, neither of those ends the wait, nor does the cap
   (`FailoverBlocked`): only its return, or
   `kividb.io/allow-unsynced-failover`, which lets the capped wait run
   its course (#75). A master restarting in place is held the same way
   past `unhealthyThresholdSeconds`. Not with the append-only file off: it
   comes back with only its last save. Back from such a wait, it is kept.
   A master that still answers is fenced, and a replica is promoted only
   once it has caught up with it, marked in sync or not: that mark is not
   read again while the master is unready, and the replica's link may
   have broken since. None near enough (within 1 MiB, link up), or none
   caught up while the pause held, holds the failover too, with the
   master's writes let go. The cap is what covers a volume that
   cannot attach yet (on AKS or EBS the replacement schedules on another
   node in the zone, then sits in `ContainerCreating` with a Multi-Attach
   error, never unschedulable); it is checked on each pass, so it can be
   overshot by up to the 5 s between passes. A wait that ran out is
   remembered, by master and pod, until the master changes: a failover
   that does not go through after it is tried again at once, without
   another wait. Before promoting anyone, hold the old master's writes
   (`CLIENT PAUSE <ms> WRITE` through its agent, for the pod's
   termination grace period -- 10 s at least -- and 5 s more) at the
   address and to the engine run its status entry recorded
   (`status.pods[].podIP`, `runID`)
   -- after a force-delete its pod object is gone while its container
   still runs, and takes writes, until its replicas have left it. Then
   pick the replica by each one's offset read now with `ROLE` -- the ones
   read at the start of the pass may be from before the master stopped
   streaming -- ties going to the name -- and wait for it to catch up
   with the old master, as a switchover does (5 s at most, less once the
   old master stops answering). The replicas are asked at once, for 1 s
   in all (`liveOffsetBudget`), inside the old master's pause. One that
   does not answer may hold more than the one picked: unless that one
   caught up with the held master, which none can be ahead of, no one is
   promoted on this pass (`FailoverBlocked`, and the old master's pause is
   lifted) -- until it answers, or stops being Ready (its readiness probe
   goes through the same agent). An address that
   does not answer is asked again for 1 s (`fenceRunCheckTimeout`; one
   that refuses the connection, once); a pause that gets no answer, or
   is refused because a write did not finish, is sent again, each try
   given the whole call, for 3 s after the first (`fenceRetryTimeout`). If
   none got through, the master is still recorded and demoted below when
   any try went unanswered: it may have landed. A failover that
   goes on without the fence, or (with `kividb.io/allow-unsynced-failover`)
   before the candidate caught up, raises `FailoverUnfenced`. Record the fenced master in
   `status.fencedMaster`, call `POST /promote` on the candidate (a
   failed call leaves the old master paused: it may have gone through),
   move the `kividb.io/role` label to it, then `POST /replicaof` on the
   old master, disconnect its clients and lift its pause -- on every
   pass, toward a master that is ready and says it is one, until that is
   done or the engine there is gone (another engine answers, or none
   does twice in a row).
6. **Convergence**: for every other ready pod, if its reported
   `masterHost:masterPort` doesn't match the new master's pod IP and
   port, call `POST /replicaof` to repoint it. This also self-heals a
   replica that was manually pointed elsewhere, or an old master that
   comes back after a failover and needs to rejoin as a replica; one that
   kept running since it was last recorded may still hold writes, so its
   clients are disconnected and its pause lifted.
7. Status is stamped with `phase: FailingOver` for the reconcile pass in
   which a failover happened, then reverts to `Running`/`Degraded` once
   things settle, so the transition is visible in `kubectl get
   kividbcluster` / `kubectl describe` (the `Ready` condition and events)
   even though it typically completes within one or two reconciles.

```mermaid
sequenceDiagram
    participant Ctrl as Controller
    participant Old as Old master
    participant New as Best replica
    participant Others as Other replicas

    Ctrl->>Old: GET /status (times out / Ready=False)
    Note over Ctrl: unhealthyThresholdSeconds exceeded
    Ctrl->>New: GET /status (compare offsets)
    Ctrl-->>Old: CLIENT PAUSE WRITE at its last address
    Ctrl->>New: ROLE until it has caught up with Old
    Ctrl->>New: POST /promote  (REPLICAOF NO ONE)
    Ctrl->>Ctrl: patch pod label kividb.io/role=master on New
    Ctrl-->>Old: POST /replicaof New, CLIENT KILL, CLIENT UNPAUSE
    Ctrl->>Others: POST /replicaof {host: New's IP, port}
    Note over Ctrl: master/replica Services now resolve to New automatically
```

### Planned switchovers

A failover is for a master that is gone. When the master is alive and the
role is to move anyway -- a rollout or `KividbDbOps` restart has reached
it, its pod is being deleted (by hand, a drain, an eviction), a
step-down or a `kividb.io/switchover-to` request (the GUI's promote) --
`switchover()` in `internal/controller/switchover.go` moves it without
losing an acknowledged write. kividb answers `FAILOVER` with "not
supported", so the operator runs the steps Redis's `FAILOVER` does:

1. `CLIENT PAUSE <ms> WRITE` on the old master (through the agent's
   `/exec`): it acknowledges no write from here on; reads go on. Since
   kividb 1.2.1 the engine waits for the writes in progress before it
   answers, up to 5 s, so the call is given 7 s (`timeoutMs` on the agent's
   `/exec` asks the agent for 6 s). The engine counts the pause from the
   request, so up to 5 s of it can go to that wait: the pause lasts the
   call, the catch-up and a 5 s margin (17 s), and an operator that dies
   half-way still leaves a master that resumes by itself. A pause that is
   refused, or not answered, aborts the switchover (step 2's
   `SwitchoverAborted`); only an engine that does not know the command is
   switched over without it.
2. Poll `ROLE` on both until the old master's offset stays put and the
   target's applied offset has reached it, with its link `connected` --
   at most 5 s. Otherwise: `CLIENT UNPAUSE`, a `SwitchoverAborted`
   Warning, the old master stays the master, and the next attempt waits
   30 s, doubling with each abort in a row up to 10 min (2 s when the
   master pod is being deleted); the `Switchover` condition says why until
   one goes through.
3. `POST /promote` on the target. It keeps the old master's replication ID
   and offset (as its second ID), so the other replicas continue from it
   with a partial resync.
4. `POST /replicaof` on the old master; if that fails the target is made
   a replica again, the pause lifted, and the old master carries on.
5. The `kividb.io/role=master` label goes onto the target, *then* comes off
   the old master: the master Service always has an endpoint, and the one
   it gains takes writes.
6. The other replicas are pointed at the target; the old master's clients
   are disconnected (`CLIENT KILL TYPE normal`), so they reconnect through
   the Service instead of getting `READONLY` from a replica; `CLIENT
   UNPAUSE`.

A rollout replaces the old master only on a later pass, once it is a
replica. A switchover target must be Ready, `synced` and following the
master with its link up; `synced` itself needs `master_link_status:up`,
something heard from the master within 20 s and a lag under 1 MiB.

For a master pod that is being deleted, both containers have a `preStop`
hook, the agent's `GET /prestop`: while kividb is a master with replicas
attached it waits -- for at most a third of the grace period, 5 to 30 s
-- until the role has moved, so the engine is stopped as a replica. The
operator sees the pod's deletion (a Pod event) and switches over at once.
A `PodDisruptionBudget` (`maxUnavailable: 1`) keeps a drain from taking two
pods at once.

No component other than the controller ever decides who is master —
there is no gossip, no Sentinel-style quorum, no Raft. This is a
deliberate simplicity trade-off matching the scope of this project: the
Kubernetes API server is already the single source of truth for the
`kividb.io/role` label, and the controller is a singleton (leader-elected
if you run more than one operator replica), so there is exactly one
decision-maker at a time.

## Backups

Scheduling itself is delegated entirely to a native Kubernetes `CronJob`
(`<cluster>-backup`) — the operator does not implement its own cron
scheduler. The CronJob's pod runs the **same agent binary** in a different
mode: `agent backup-trigger --targets <every pod's agent> --role master|replica`.
It asks each pod's agent, by its stable name under the headless Service
(`<pod>.<cluster>-headless.<ns>.svc:8081`), for its role, and sends
`/backup` to the first that holds the role the owning
`KividbSnapshotConfig`'s `spec.source` asks for (see
[CONFIGURATION.md](CONFIGURATION.md#source-master-or-replica)). It sends the
agent token, which every agent endpoint but the probes and `/metrics`
requires.

**The agent token.** Each cluster's agents take their own token, derived
from the operator's secret and the cluster's identity: HMAC-SHA256 under
the operator's key of the cluster's namespace, name and UID. The key is
kept in a Secret in the operator's namespace (`<release>-agent-token` with
the chart, key `token-key`; the operator creates it with a random value at
its first start) and stays there. What reaches a cluster's namespace is
that cluster's token only, in its auth Secret (`<cluster>-auth`, key
`agent-token`): its agents read it from there, mounted, on every call,
and its backup Jobs send it. One cluster's token tells nothing about
another's, and a cluster made again under the same name gets a new one.
The operator derives each cluster's token when it calls that cluster's
agents, and so does the GUI, which mounts the operator's Secret as files.
The agent port is on the headless Service only.

When a cluster's token changes (on the first reconcile of a cluster
created by 0.7.0 or 0.7.1, which holds a token from the operator's
`agent-token` value until then, or after a new key), its auth Secret keeps the
token it held before as `agent-token-previous` while the kubelet updates
the agents' mounts. The operator and the backup Job send it only after a
401 to the cluster's own token, and only that cluster's previous token.
The operator asks every running agent of the cluster at once (one agent
timeout in all), with the new token
alone, whether it takes it; once all do, or 30 minutes after the change,
it removes the previous token. The `AgentTokenCurrent` condition says how
far it is. An agent takes only what its mounted Secret holds.

That single HTTP call is all the CronJob pod ever does. It never mounts
the data PVC and never sees S3 credentials — those stay inside whichever
pod is actually targeted, because:

1. The URL targets the **master or replica Service** (per `spec.source`),
   which resolves to a live pod of that role regardless of any failovers
   that happened since the CronJob was created.
2. That pod's own agent sidecar (which already has the data volume mounted
   and the S3 env vars injected by the controller) does the real work:
   `BGSAVE`, poll `LASTSAVE` until it advances, tar+gzip
   `dump.kdb`/`appendonly.aof`, stream directly into S3 via a pipe (no
   full-archive buffering in memory), then prune objects beyond
   `spec.retention`.

### Recording the result: `KividbSnapshot` and the termination message

The CronJob pod's container has no Kubernetes RBAC and makes no API server
calls of its own — yet each run still needs to produce a queryable record
(object key, size, duration, which pod/role it actually hit). The trick:
`agent backup-trigger` writes a small JSON `BackupResult` to
`/dev/termination-log` on every exit path (success *and* failure), and
Kubernetes copies that file's content into
`pod.status.containerStatuses[].state.terminated.message` — a channel the
kubelet already exposes over the API server without the pod itself
needing any permissions.

The controller's own reconcile loop (not the CronJob pod) reads that
termination message back off the completed Job's pod and uses it to
populate a `KividbSnapshot` object's `.status` — via a separate
`Status().Update()` call, since `KividbSnapshot` has a status subresource
and a plain `Update()` would silently drop those fields. This is why
triggering a backup never requires giving the backup Job any secrets or
RBAC beyond what it already needs to reach the agent's HTTP port.

See [BACKUP_RESTORE.md](BACKUP_RESTORE.md) for the restore procedure,
which is manual by design (there is no "restore" verb on the CRD yet —
see [ROADMAP.md](ROADMAP.md)).

## What this operator deliberately does not do

- No replication tuning of its own: whether a replica resyncs in full or
  in part is the engine's business. Since engine 1.0.5 a restarted replica
  continues from the replication ID and offset of its own dataset (a
  partial resync, no dataset transfer). Since 1.2 a promoted replica keeps
  the old master's stream as its second ID, so after a failover (the
  engine's in a sharded cluster, `REPLICAOF NO ONE` from the operator in a
  replicated one) the other replicas continue from its backlog instead of
  resyncing in full (kividbio/kividb#109); on 1.1.x and earlier every
  failover sends them the whole dataset again. A replica that had read
  further than the new master still resyncs in full.
- No multi-region / cross-cluster replication.
- No online storage expansion automation (`spec.storage.size` changes
  after creation are not currently propagated — see TROUBLESHOOTING.md).
- No mutating/validating admission webhook — `spec` validation is
  entirely CRD-schema-based (required fields, enums, defaults). This
  keeps installation simpler (no cert-manager dependency) at the cost of
  weaker cross-field validation (e.g. nothing stops `spec.variant: tls`
  on a `KividbCluster` from referencing a `KividbConfig` whose `tls` block
  is unset or disabled — that combination is only caught, harmlessly, by
  the TLS listener simply never coming up).
- No usage tracking on `KividbConfig`/`KividbAclConfig`/
  `KividbSnapshotConfig` — deleting one while a `KividbCluster` still
  references it surfaces as a reconcile error on that cluster, not a
  blocked delete (see [ROADMAP.md](ROADMAP.md)).
