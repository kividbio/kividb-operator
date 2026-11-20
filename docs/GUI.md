# kividb-operator GUI

<p align="center">
  <img src="../assets/gui.png" alt="kividb-operator GUI dashboard: summary tiles and a card per KividbCluster">
</p>

A management web dashboard for `KividbCluster` objects. It is a single
static Go binary (`cmd/gui`) with HTML/CSS/JS embedded via `embed.FS` —
no Node/npm build step.

The GUI never lists Secrets to the browser. ACL passwords and S3
credentials stay out of the UI. Auth credentials for the GUI itself come
from env (`GUI_AUTH_USERNAME` / `GUI_AUTH_PASSWORD`), typically via a
Kubernetes Secret keyRef in the chart — not by the GUI reading Secrets
through the API.

## What it shows

Light and dark themes (it follows the system until you pick one) and a
layout that works on a phone. Every page refreshes every 10 s.

<p align="center">
  <img src="../assets/gui-mobile.png" alt="The dashboard on a phone" width="260">
</p>

### Dashboard (`/`)

- **Summary tiles**: how many clusters, how many are healthy (`Running`),
  need attention (provisioning, degraded, failing over) or are in `Error`,
  and the memory, commands per second and connected clients of all their
  pods.
- **A card per cluster**: phase, engine version and build, replicas, master,
  a bar of its pods (ready, master), backups, age, and sparklines of the last
  hour's commands per second and memory.
- **Search and a health filter.**

The live figures come from the GUI's own scrapes (below), held in memory:
listing the dashboard is still one `List` of `KividbCluster`s.

### Cluster (`/clusters/{namespace}/{name}`)

<p align="center">
  <img src="../assets/gui-cluster.png" alt="A cluster's page: topology of the master and its replicas, pods, spec and services" width="720">
</p>

- **Actions**: add or remove a replica, promote a replica, take a snapshot,
  a rolling restart, delete. Each asks first, in a dialog; deleting asks for
  the cluster's name. Each rolling restart is a `KividbDbOps`; a second one
  of the same cluster stays `Pending` (condition `Queued`) and starts when
  the one ahead completes, fails or is deleted. **Take snapshot** starts a
  backup run now: a Job from the backup CronJob, so it backs up the pod the
  `KividbSnapshotConfig`'s `source` names, waits its `timeoutSeconds`, and
  shows under Backups like a scheduled run.
- **Overview**: the **topology** (the master and its replicas, with each
  one's readiness, memory, keys, replication offset and node, and how far
  each replica is behind the master), the pods (restart or promote one),
  the spec, the Services and the conditions.
- **Metrics**: commands per second, memory and clients per pod, and each
  replica's replication lag, over 1 h, 6 h or 24 h. Hover for every pod's
  value at that moment. The GUI scrapes each pod's agent (`/metrics`) every
  15 s and keeps 24 h, in memory by default or under `GUI_METRICS_DIR` when
  set (chart: `gui.metrics.persistence.enabled=true`, plus
  `gui.metrics.persistence.storageClass` on clusters without a default
  StorageClass). No Prometheus needed.
<p align="center">
  <img src="../assets/gui-metrics.png" alt="Metrics: commands per second, memory, clients and replication lag per pod" width="720">
</p>

- **Logs**: either container of any pod, the last 200 to 2000 lines, with
  follow mode, highlighting, and errors and warnings in colour.
- **Console**: runs a command on a pod through its agent, as the agent's
  user, and prints the reply as `redis-cli` does. Quotes keep words
  together; ↑ and ↓ go through the history. Commands that can lose data or
  change replication (`FLUSHALL`, `CONFIG`, `REPLICAOF`, …) ask first.
- **Backups**: the snapshot schedule and retention, the last success and
  error, and the snapshots.
- **Events & operations**: the cluster's Events, and its `KividbDbOps`.

**Promote** switches the master to the chosen pod: the GUI asks the
operator for a switchover (the `kividb.io/switchover-to` annotation on the
cluster), which holds writes on the current master until the chosen pod has
applied every one of them, then promotes it, makes the old master its
replica and moves the `kividb.io/role` label (and so the master Service).
Nothing acknowledged is lost. A pod that is not a replica in sync is not
promoted; the view shows when the role has moved. See
[CONFIGURATION.md](CONFIGURATION.md#switchovers-and-stopping-a-master).

**A sharded cluster** (`spec.shards`) gets its own Overview:

<p align="center">
  <img src="../assets/gui-shards.png" alt="A sharded cluster going from 4 shards to 3: the slot map with the slots being moved striped, and a card per shard, the one being removed marked" width="720">
</p>

- **Shards**: one card per shard, each with the slots it owns, its master
  and its replicas, each replica's lag against its own shard's master. A
  shard added or being removed by a change of the shard count is marked.
- **Slot map**: the 16,384 slots, coloured by the shard that owns them.
  The slots being moved stripe.
- **Rebalance**: while the shard count changes, the move under way, how
  many are done and the last error.
- **Tiles and dashboard**: the shard count, the slots served and
  `cluster_state`; keys added up over the shard masters.
- **Actions**:
  - **+ Shard** and **− Shard** change `spec.shards`.
  - **+/− Replica** changes the replicas of every shard.
  - **Promote** a replica: it takes over its shard with `CLUSTER
    FAILOVER`, and no acknowledged write is lost. The GUI reports the
    request, not the result: the engine may give the failover up (from
    1.2, when the replica has not caught up and won its election within
    5 s; the master then carries on), so watch the shard's master in the
    view, which refreshes a few seconds later.
  - **Take snapshot** starts a backup run of every shard: a Job from the
    backup CronJob.
- **Services**: the cluster's, the replicas', each shard's and each
  shard's headless one (not the one per pod).

### New cluster (`/new`)

<p align="center">
  <img src="../assets/gui-create.png" alt="The new-cluster form beside the manifest the API server's dry run returns" width="720">
</p>

A form for a `KividbCluster`: name and namespace, the build (standard, lua,
tls or full), replicas, storage, memory and CPU per pod, storage class,
master Service type, backups (a `KividbSnapshotConfig` in the namespace)
and the Prometheus exporter. Picking a build sets the matching image as
well as `spec.variant`: the operator never derives one from the other.

Beside the form is the manifest, as the API server's dry run of it returns
it: the form is checked, and the server's defaults filled in, as you type,
before anything is created. **Copy** puts it on the clipboard for
`kubectl apply` or a Git repository. On a read-only GUI the form still
works and the manifest is shown, but nothing can be created.

Default engine image when `spec.image` is empty:
`docker.io/kividb/kividb:v1.2.1`.

### JSON API

| Method | Path | Notes |
|--------|------|--------|
| GET | `/api/session` | `writable` (auth is on), `user`, `watchNamespace` |
| GET | `/api/clusters` | Dashboard rows, with `stats` once scraped |
| POST | `/api/clusters` | Create a cluster from the form's JSON; `?dryRun=1` validates and returns the YAML without creating |
| GET | `/api/create-options?namespace=` | Snapshot configs, storage classes and builds for the form |
| GET | `/api/clusters/{ns}/{name}` | Detail payload |
| DELETE | `/api/clusters/{ns}/{name}` | Delete the cluster |
| GET | `/api/clusters/{ns}/{name}/live` | Per-pod agent status: role, offset, memory, keys |
| GET | `/api/clusters/{ns}/{name}/metrics?from=&to=` | 24 h series (unix ms) |
| GET | `/api/clusters/{ns}/{name}/dbops` | DbOps list |
| POST | `/api/clusters/{ns}/{name}/restart` | Create an InPlace restart DbOps |
| POST | `/api/clusters/{ns}/{name}/scale` | `{"replicas": n}` |
| POST | `/api/clusters/{ns}/{name}/promote` | `{"pod": name}` |
| POST | `/api/clusters/{ns}/{name}/snapshot` | Take a snapshot now |
| POST | `/api/clusters/{ns}/{name}/exec` | RESP command (auth required) |
| GET | `/api/clusters/{ns}/{name}/pods/{pod}/logs` | Pod logs (`container`, `tail`) |
| DELETE | `/api/clusters/{ns}/{name}/pods/{pod}` | Restart a pod |
| GET | `/healthz` | Liveness (no auth) |

## Auth

Set both `GUI_AUTH_USERNAME` and `GUI_AUTH_PASSWORD` to require signing in
on every route except `/healthz`, the sign-in page and the static assets.

<p align="center">
  <img src="../assets/gui-login.png" alt="The sign-in page" width="560">
</p>

In a browser you sign in on the GUI's own page (`/login`), which sets a
session cookie for 12 hours: HttpOnly, SameSite=Lax, and Secure when the GUI
is reached over HTTPS (directly, or through a proxy that sets
`X-Forwarded-Proto`). The cookie is signed with a random key the GUI makes
when it starts, and holds nothing derived from the password. A restart of
the GUI, which changing its password needs, ends every session. Ten failed
sign-ins from one address lock it out for five minutes. **Sign out** is in
the top bar.

Scripts can keep using HTTP Basic auth on the API:
`curl -u admin:… https://gui.example/api/clusters`. Chart:

```yaml
gui:
  auth:
    existingSecret: my-gui-auth   # keys: username, password
```

Without auth the GUI is a read-only dashboard: it still serves the read
APIs, and **every write returns 403**: creating a cluster and the console
as well as restart, scale, promote, snapshot and delete. The pages disable
those buttons and say why.

Writes are also refused when the request's `Origin` is a different site,
so a page open in the same browser cannot use your saved credentials
against the GUI.

## Running locally

```sh
export GUI_AUTH_USERNAME=admin GUI_AUTH_PASSWORD=dev
# optional: export GUI_METRICS_DIR=/tmp/kividb-gui-metrics
go run ./cmd/gui
```

Open <http://localhost:8090/>.

| Variable | Default | Meaning |
|----------|---------|---------|
| `GUI_PORT` | `8090` | Listen port |
| `WATCH_NAMESPACE` | (unset) | Restrict to one namespace |
| `GUI_AUTH_USERNAME` / `GUI_AUTH_PASSWORD` | unset | The sign-in credentials (also accepted as Basic auth) |
| `GUI_METRICS_DIR` | unset | Persist 24h metrics JSON here |
| `AGENT_TOKEN_KEY_FILE` | `/etc/kividb-agent-token/token-key` | The operator's agent token key, from its mounted Secret |
| `AGENT_TOKEN_KEY` | unset | The key itself, instead of the file (local runs) |
| `AGENT_TOKEN_FILE` / `AGENT_TOKEN` | `/etc/kividb-agent-token/agent-token` / unset | The operator's `agent-token` value, which clusters created by 0.7.0 or 0.7.1 hold until their first reconcile; sent after a 401 only to clusters whose `AgentTokenCurrent` reason is `Rolling` (see below) |

### Agent tokens

Each cluster's agents take their own token, derived from the operator's
secret and the cluster's identity; the operator's secret stays in its
namespace. The GUI mounts that Secret (read-only, as files, never through
the API: its RBAC has no access to Secrets) and derives each cluster's
token the way the operator does when it calls that cluster's agents (the
console, the live view, a shard promote). The GUI therefore holds the
operator's key: whoever controls the GUI's pod can reach every cluster's
agents, as the GUI itself can through its console. Run it with the same
care as the operator.

Clusters created by 0.7.0 or 0.7.1 hold a token from the operator's
`agent-token` value until their first reconcile by this version. While
such a cluster moves to its own token, the GUI sends that value after a
401 to the cluster's own token, and only then: only while the cluster's
`AgentTokenCurrent` condition is `False` with reason `Rolling`, and for at
most 30 minutes after the condition turned `False` (its
`lastTransitionTime`; a time more than a minute ahead of the GUI's clock
ends it). With any other reason (`AgentsRefuseToken`, `AgentsUnreachable`),
with `True`, or with no condition at all, the GUI sends the cluster's own
token alone: a cluster the operator has not yet reconciled (no
condition) is not reachable from the GUI until it has its own token (see
[CONFIGURATION.md](CONFIGURATION.md#the-agent-token)). After the operator's
key is changed, the GUI reads the new one from its mount within about two
minutes; meanwhile some calls answer 401 and work on a retry.

## Deploying

Helm (`gui.enabled`, default true) creates Deployment, Service, narrow
ClusterRole, optional metrics PVC, and wires auth from
`gui.auth.existingSecret`.

```sh
kubectl create secret generic kividb-gui-auth \
  --from-literal=username=admin --from-literal=password='…' \
  -n kividb-operator-system

helm upgrade --install kividb-operator charts/kividb-operator \
  -n kividb-operator-system --create-namespace \
  --set gui.auth.existingSecret=kividb-gui-auth
```

Plain YAML: `kubectl apply -k config/gui` (update RBAC from
`config/gui/rbac.yaml`). The GUI must run in the operator's namespace,
where the operator creates the agent token Secret the GUI mounts. If that
isn't `kividb-operator-system`, set it first: `kustomize edit set
namespace <ns>` in `config/gui`, or an overlay.

Port-forward:

```sh
kubectl -n kividb-operator-system port-forward svc/kividb-operator-gui 8090:8090
```

### RBAC

`get`/`list`/`watch` on clusters, snapshot configs/snapshots, DbOps, pods,
services, events, statefulsets, cronjobs; `get`/`list` on storageclasses
(the new-cluster form); **`create`, `patch`, `update` and `delete` on
`kividbclusters`**; **`create` on `kividbdbops`**; **`delete` on pods**;
**`get` on `pods/log`**; **`create` on `jobs`** (a snapshot, run from
the backup CronJob); **`create` on `events`** (the `ShardSwitchover` Event of a shard
promote). Never `secrets` via the API clients: the one Secret it reads,
the operator's agent token Secret, is mounted.

## Building the image

```sh
docker build -f Dockerfile.gui -t docker.io/kividb/kividb-operator-gui:0.7.1 .
```
