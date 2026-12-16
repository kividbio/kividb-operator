# Minikube e2e / compat harness

End-to-end suites for [kividb-operator](../../README.md) against a local
minikube cluster. Layout follows the same multi-CRD split as StackGres
(`KividbConfig` / `KividbSnapshotConfig` applied separately from
`KividbCluster`) and the Dragonfly-operator pattern (StatefulSet + sidecar
agent; clients talk to the master Service selected by `kividb.io/role`).

## Prerequisites

| Tool | Notes |
|------|--------|
| `kubectl`, `helm`, `minikube`, `docker` | Cluster + chart install |
| `redis-cli` | PING / SET / GET via port-forward |
| `openssl` | Self-signed TLS Secret for `tls`/`full` variants |
| Optional: `redis-benchmark`, `curl` | Load + metrics scrape |

Start minikube with enough headroom (Prometheus + MinIO + a 3-pod cluster):

```bash
minikube start --cpus=4 --memory=6144 --driver=docker
```

## Required images

| Image | Purpose |
|-------|---------|
| `docker.io/kividb/kividb-operator:${OPERATOR_TAG}` | Manager |
| `docker.io/kividb/kividb-operator-agent:${OPERATOR_TAG}` | Sidecar + backup-trigger |
| `docker.io/kividb/kividb-operator-gui:${OPERATOR_TAG}` | Optional GUI |
| `docker.io/kividb/kividb:v1.3.0` (+ `-tls`, `-lua`, `-full`) | Engine variants |
| `bitnamilegacy/minio`, `bitnamilegacy/minio-client` | In-cluster S3 for snapshots (override with `MINIO_IMAGE` / `MINIO_MC_IMAGE`) |
| `prometheus-community/kube-prometheus-stack` | Optional monitoring |

Build operator images locally, then load them into minikube:

```bash
make docker-build VERSION=0.7.2-local
# or: docker build -t docker.io/kividb/kividb-operator:0.7.2-local -f Dockerfile .
LOAD_IMAGES=1 OPERATOR_TAG=0.7.2-local make e2e
# Pre-GA engine (release candidates are on GHCR only):
#   KIVIDB_VERSION=v1.3.0-rc1 KIVIDB_IMAGE_BASE=ghcr.io/kividbio/kividb LOAD_IMAGES=1 OPERATOR_TAG=0.7.2-local make e2e
```

## Quick start

```bash
# Full suite
./hack/e2e/run-all.sh
# or
make e2e

# Individual steps
make e2e-prereqs
make e2e-deploy
./hack/e2e/03-minio.sh
./hack/e2e/04-compat-variants.sh
./hack/e2e/08-resp-acl-select.sh
```

Results land in `hack/e2e/results/latest.txt` (pass/fail/skip per suite).

## Environment variables

| Variable | Default | Meaning |
|----------|---------|---------|
| `OPERATOR_TAG` | `0.7.2-local` | Manager / agent / GUI image tag |
| `OPERATOR_REGISTRY` | `docker.io/kividb` | Image registry prefix |
| `KIVIDB_VERSION` | `v1.3.0` | Engine tag prefix (a pre-release tag such as `v1.3.0-rc1`) |
| `KIVIDB_IMAGE_BASE` | `docker.io/kividb/kividb` | Engine image repository; `ghcr.io/kividbio/kividb` for release candidates |
| `CLUSTER_DRIVER` | `minikube` | Cluster driver: `minikube` (default) or `kind` |
| `LOAD_IMAGES` | `0` | `1` → load images into cluster (`minikube image load` or `kind load`) |
| `STRICT_TLS` | `0` | `1` → fail if TLS port is not LISTEN (else warn; ROADMAP) |
| `STORAGE_CLASS` | `standard` | PVC StorageClass (minikube default) |
| `PVC_SIZE` | `1Gi` | Per-pod data volume |
| `OPERATOR_NS` | `kividb-operator-system` | Helm release namespace |
| `E2E_NS` | `e2e-ns` | MinIO namespace |
| `E2E_KIVIDB_NS` | `e2e-kividb` | Test cluster namespace |
| `MONITORING_NS` | `monitoring` | kube-prometheus-stack |
| `STOP_ON_FAIL` | `0` | `1` → abort `run-all.sh` on first failure |
| `FENCE_ATTEMPTS` | `8` | Force-deletes `10-force-delete-fence.sh` tries before giving up on reaching a fenced failover |
| `E2E_WRITER_IMAGE` | `python:3.12-alpine` | Image that runs `fence-writer.py` |

### Skip flags (`run-all.sh`)

| Flag | Skips |
|------|--------|
| `SKIP_DEPLOY=1` | `01-deploy-operator.sh` |
| `SKIP_PROMETHEUS=1` | `02-prometheus.sh` |
| `SKIP_MINIO=1` | `03-minio.sh` |
| `SKIP_COMPAT=1` | `04-compat-variants.sh` |
| `SKIP_FAILOVER=1` | `05-failover-load.sh` |
| `SKIP_SNAPSHOT=1` | `06-snapshot-chaos.sh` |
| `SKIP_MONITOR=1` | `07-monitor-memory.sh` |
| `SKIP_RESP_ACL=1` | `08-resp-acl-select.sh` |
| `SKIP_RESTORE=1` | `09-restore-over-aof.sh` (also skipped with `SKIP_MINIO=1`: it needs MinIO) |
| `SKIP_FENCE=1` | `10-force-delete-fence.sh` (skipped in CI: up to `FENCE_ATTEMPTS` force-deletes of about a minute each) |
| `SKIP_UNSYNCED=1` | `11-unsynced-failover.sh` (skipped in CI, and on any driver but kind: it runs `crictl` and `iptables` on the node) |
| `SKIP_DIR=1` | `12-dir-under-data.sh` (with `SKIP_MINIO=1`, as in CI, it checks only that the cluster starts) |

Example: re-run failover only against an already-deployed operator:

```bash
SKIP_DEPLOY=1 SKIP_PROMETHEUS=1 SKIP_MINIO=1 SKIP_COMPAT=1 \
  SKIP_SNAPSHOT=1 SKIP_MONITOR=1 SKIP_RESP_ACL=1 SKIP_FENCE=1 SKIP_UNSYNCED=1 SKIP_DIR=1 \
  ./hack/e2e/run-all.sh
```

## Suite map

| Script | What it covers |
|--------|----------------|
| `00-prereqs.sh` | Tools + minikube running + arch |
| `01-deploy-operator.sh` | Helm install, CRDs; ServiceMonitor enabled when CRD exists |
| `02-prometheus.sh` | Minimal kube-prometheus-stack; then enables chart ServiceMonitor |
| `03-minio.sh` | MinIO Deployment/Service + bucket Job (`minioadmin`/`minioadmin`) |
| `04-compat-variants.sh` | `standard`/`tls`/`lua`/`full` PING + TLS `/proc/net/tcp` + VariantGuidance |
| `05-failover-load.sh` | Load + force-delete master + role election |
| `06-snapshot-chaos.sh` | Minute CronJob, kill source / Job pod, MinIO object check |
| `07-monitor-memory.sh` | Agent `/metrics` under load |
| `08-resp-acl-select.sh` | RESP3 HELLO, ACL deny smoke, SELECT on replica, single-master failover |
| `09-restore-over-aof.sh` | `bootstrapFromSnapshot` over a kept pod-0 volume whose `appendonly.aof` holds writes the snapshot lacks, with `superseded.*` and temp files: the dataset equals the snapshot's, and none of those files are left (#58) |
| `10-force-delete-fence.sh` | Force-delete the master under write load (`fence-writer.py` in a pod, fresh keys each attempt): no acknowledged write lost, and at least one attempt went through a failover that held the old master's writes first (#53) |
| `11-unsynced-failover.sh` | A `replicas: 1` cluster whose replica is cut off from the master (out of sync), then the master's engine and agent killed with SIGKILL and its pod force-deleted, with `restartWaitSeconds: 0`: the failover waits for the master (`FailoverBlocked`) instead of promoting the replica, the master comes back as the master, and no acknowledged write is lost (#75) |
| `12-dir-under-data.sh` | A `KividbConfig` `dir: sub` with a replica: both pods start (the `data-dir` init container makes `/data/sub`) and the engine keeps its files there. With MinIO, a backup of it and a cluster bootstrapped from that backup with the same `dir` start with the data. The kept volume has the files in `/data/sub`, none in `/data`, and `/data/sub` has the mode of `/data` (#112) |

| `07-monitor-memory.sh` | Agent `/metrics`, memory/commands under load, optional Prom targets |

## Notes

- **TLS:** ROADMAP records `-tls`/`-full` not opening a TLS listener on
  v1.0.2. Compat re-checks on `KIVIDB_VERSION` and **warns** by default;
  set `STRICT_TLS=1` to fail the suite if LISTEN is still missing.
- **Replication:** After failover, seed-key presence is best-effort — see
  the upstream replication caveat in `docs/ROADMAP.md`.
- **Secrets:** MinIO uses generated local defaults only
  (`minioadmin` / `minioadmin`). Do not commit real cloud credentials.
- **Resources:** Requests are intentionally tiny (`50m`/`64Mi` class) so
  the suite fits a laptop minikube.
