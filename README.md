# Distributed Parallel Build Infrastructure

A distributed, parallel build system built in Rust. Compiles C++ projects across a fleet of workers coordinated by a scheduler, with content-addressable storage (CAS), Redis-backed job queuing, and Kubernetes-native autoscaling.

---

## Architecture

```
CLI  →  (upload blobs)  →  CAS (gRPC :50051)  →  MinIO (blob store)
CLI  →  (submit build)  →  Scheduler (HTTP :3000)
                               ↓ Redis work queue
                          Worker(s)
                               ↓ Docker API (gcc:13 container)
                               ↓ fetch inputs from CAS
                               ↑ upload outputs to CAS
```

| Component   | Role                                                            |
|-------------|-----------------------------------------------------------------|
| `cas`       | Content-addressable store — uploads/downloads blobs             |
| `scheduler` | Accepts build requests, builds DAG, dispatches jobs             |
| `worker`    | Pops jobs from queue, runs Docker build containers              |
| `cli`       | Hashes files, uploads to CAS, submits actions, watches progress |
| Redis       | Work queue + action cache + pub/sub notifications               |
| MinIO       | S3-compatible blob backend for CAS                              |
| KEDA        | Autoscales worker pods based on Redis queue depth               |

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) — running
- [minikube](https://minikube.sigs.k8s.io/docs/start/) — running
- [kubectl](https://kubernetes.io/docs/tasks/tools/) — configured to point at minikube
- [Helm](https://helm.sh/docs/intro/install/) — for KEDA and Prometheus
- [Rust toolchain](https://rustup.rs/) — stable 1.93+
- `protoc` — required by `tonic-build`

**Install protoc on Windows:**
```powershell
winget install Google.Protobuf
```

---

## One-time Setup

### 1 — Start minikube

```powershell
minikube start --cpus=6 --memory=7g --driver=docker
```

### 2 — Install KEDA

```powershell
helm repo add kedacore https://kedacore.github.io/charts
helm repo update
helm upgrade --install keda kedacore/keda --namespace keda --create-namespace
```

```powershell
kubectl get pods -n keda -w
# Wait until all 3 pods are 1/1 Running, then Ctrl+C
```

### 3 — Deploy infrastructure

```powershell
kubectl apply -f k8s/redis.yaml
kubectl apply -f k8s/minio.yaml
kubectl apply -f k8s/cas.yaml
kubectl apply -f k8s/scheduler.yaml
kubectl apply -f k8s/worker.yaml
kubectl apply -f k8s/worker-scaledobject.yaml
kubectl get pods -w
```

Expected:
```
cas-xxx         1/1   Running
minio-0         1/1   Running
redis-0         1/1   Running
scheduler-xxx   1/1   Running
# worker stays at 0 replicas — KEDA scales it up when jobs arrive
```

### 4 — Build and load Docker images into minikube

> Images must be built inside minikube's Docker daemon, not Docker Desktop's.

```powershell
& minikube -p minikube docker-env --shell powershell | Where-Object { $_ -notmatch "^#" } | Invoke-Expression
docker info | Select-String "Name"   # should say minikube

docker build -f Dockerfile.cas       -t buildfarm/cas:latest       .
docker build -f Dockerfile.scheduler -t buildfarm/scheduler:latest .
docker build -f Dockerfile.worker    -t buildfarm/worker:latest    .

minikube ssh "docker images | grep buildfarm"
kubectl rollout restart deployment/cas deployment/scheduler deployment/worker
kubectl get pods -w
```

### 5 — Create the CAS bucket in MinIO

```powershell
kubectl run mc --image=minio/mc --restart=Never -it --rm `
  --env="MC_HOST_local=http://minioadmin:minioadmin@minio:9000" `
  -- mb local/buildfarm
```

### 6 — Pull the compiler image into minikube

```powershell
minikube ssh "docker pull gcc:13"
```

### 7 — Build the CLI

```powershell
cargo build --release -p cli
```

---

## Every Session — Starting the System

### Step 1 — Start minikube

```powershell
minikube start
```

### Step 2 — Open port-forwards

Open **three separate terminals**, one command each, keep all open:

```powershell
# Terminal 1
kubectl port-forward service/scheduler 3000:3000

# Terminal 2
kubectl port-forward service/scheduler 50052:50052

# Terminal 3
kubectl port-forward service/cas 50051:50051
```

### Step 3 — Verify health

```powershell
kubectl get pods
kubectl logs deployment/scheduler --tail=20
kubectl logs deployment/cas --tail=20
```

---

## Building a C++ Project

```powershell
.\target\release\cli.exe --scheduler http://localhost:3000 --cas http://localhost:50051 build --dir .\test-project
```

Run the same command again without changing files — every action hits the Redis cache and completes in under a second.

### CLI flags

| Flag | Default | Description |
|------|---------|-------------|
| `--scheduler` | `http://localhost:3000` | Scheduler HTTP address |
| `--cas` | `http://localhost:50051` | CAS gRPC address |
| `--dir` | `.` | Project directory to build |
| `--compiler` | `g++` | Compiler inside the container |
| `--flag` | (none) | Extra compiler flags, repeatable |

---

## Rebuilding After Code Changes

```powershell
& minikube -p minikube docker-env --shell powershell | Where-Object { $_ -notmatch "^#" } | Invoke-Expression
docker build -f Dockerfile.cas       -t buildfarm/cas:latest       .
docker build -f Dockerfile.scheduler -t buildfarm/scheduler:latest .
docker build -f Dockerfile.worker    -t buildfarm/worker:latest    .
kubectl rollout restart deployment/cas deployment/scheduler deployment/worker
kubectl rollout status deployment/cas deployment/scheduler deployment/worker
```

CLI-only changes — no Docker rebuild needed:
```powershell
cargo build --release -p cli
```

---

## Observability — Admin Dashboard

### Install Prometheus + Grafana

```powershell
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update
helm upgrade --install monitoring prometheus-community/kube-prometheus-stack `
  --namespace monitoring `
  --create-namespace `
  --set grafana.adminPassword=admin `
  --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false

kubectl get pods -n monitoring -w
```

### Apply ServiceMonitor

```powershell
kubectl apply -f k8s/servicemonitor.yaml
```

### Access Grafana

```powershell
kubectl port-forward -n monitoring service/monitoring-grafana 4000:80
```

Open **http://localhost:4000** — login: `admin` / `admin`

Import dashboard: **+** → **Import** → **Upload JSON file** → `k8s/grafana-dashboard.json`

### Metrics endpoints

```powershell
# Scheduler metrics
kubectl port-forward service/scheduler 19090:9090
curl http://localhost:19090/metrics

# CAS metrics (different local port to avoid conflict)
kubectl port-forward service/cas 29090:9090
curl http://localhost:29090/metrics
```

**CAS metrics:**

| Metric | Type | Description |
|--------|------|-------------|
| `cas_blobs_uploaded_total` | Counter | Total blobs written to MinIO |
| `cas_blobs_downloaded_total` | Counter | Total blobs served to workers |
| `cas_storage_bytes` | Gauge | Approximate bytes currently stored |
| `cas_upload_errors_total` | Counter | Failed upload RPCs |

**Scheduler metrics:**

| Metric | Type | Description |
|--------|------|-------------|
| `build_cache_hits_total` | Counter | Actions served from Redis cache |
| `build_cache_misses_total` | Counter | Actions dispatched to workers |
| `build_duration_seconds` | Histogram | End-to-end build latency (p50/p99) |
| `work_queue_depth` | Gauge | Current Redis queue depth |
| `watchdog_recoveries_total` | Counter | Stale jobs re-queued by watchdog |

### MinIO console

```powershell
kubectl port-forward service/minio 9001:9001
```

Open **http://localhost:9001** — login: `minioadmin` / `minioadmin`

---

## Fault Tolerance Test

```powershell
# Terminal 1: watch pods
kubectl get pods -w

# Terminal 2: submit a build
.\target\release\cli.exe --scheduler http://localhost:3000 --cas http://localhost:50051 build --dir .\test-project

# Terminal 3: kill the worker mid-build
kubectl delete pod -l app=worker --wait=false
```

The watchdog detects the orphaned job, re-queues it, and the build completes.

---

## Autoscaling Test

```powershell
kubectl get pods -w
.\target\release\cli.exe --scheduler http://localhost:3000 --cas http://localhost:50051 build --dir .\test-project
```

KEDA scales workers up when queue depth exceeds 5 jobs per worker (max 20), then back to 0 after 30s cooldown.

---

## Quick Reference

```powershell
# ── Start a session ───────────────────────────────────────────────────────────
minikube start
& minikube -p minikube docker-env --shell powershell | Where-Object { $_ -notmatch "^#" } | Invoke-Expression

# ── Port-forwards ─────────────────────────────────────────────────────────────
kubectl port-forward service/scheduler 3000:3000
kubectl port-forward service/scheduler 50052:50052
kubectl port-forward service/cas 50051:50051
kubectl port-forward -n monitoring service/monitoring-grafana 4000:80   # optional
kubectl port-forward service/minio 9001:9001                            # optional

# ── Submit a build ────────────────────────────────────────────────────────────
cargo build --release -p cli
.\target\release\cli.exe --scheduler http://localhost:3000 --cas http://localhost:50051 build --dir .\test-project

# ── Rebuild images ────────────────────────────────────────────────────────────
& minikube -p minikube docker-env --shell powershell | Where-Object { $_ -notmatch "^#" } | Invoke-Expression
docker build -f Dockerfile.scheduler -t buildfarm/scheduler:latest .
docker build -f Dockerfile.worker    -t buildfarm/worker:latest    .
docker build -f Dockerfile.cas       -t buildfarm/cas:latest       .
kubectl rollout restart deployment/scheduler deployment/worker deployment/cas

# ── Check health ──────────────────────────────────────────────────────────────
kubectl get pods
kubectl logs deployment/scheduler --tail=50
kubectl logs deployment/cas --tail=50
kubectl logs -l app=worker --tail=50

# ── Stop everything ───────────────────────────────────────────────────────────
minikube stop
```

---

## Troubleshooting

**`transport error` connecting to CAS or scheduler**
Port-forward dropped. Re-run it, or keep it alive:
```powershell
while ($true) { kubectl port-forward service/cas 50051:50051; Start-Sleep 2 }
```

**`No such image: gcc:13` in worker logs**
```powershell
minikube ssh "docker pull gcc:13"
```

**`ErrImageNeverPull` on pods**
```powershell
minikube image load buildfarm/scheduler:latest
minikube image load buildfarm/worker:latest
minikube image load buildfarm/cas:latest
kubectl rollout restart deployment/scheduler deployment/worker deployment/cas
```

**`NoSuchBucket` during CAS upload**
```powershell
kubectl run mc --image=minio/mc --restart=Never -it --rm `
  --env="MC_HOST_local=http://minioadmin:minioadmin@minio:9000" `
  -- mb local/buildfarm
```

**Worker stays at 0 replicas**
```powershell
kubectl patch scaledobject worker-scaler --type=merge -p '{"spec":{"minReplicaCount":1}}'
```

**Grafana shows "No data" for scheduler/worker panels**
```powershell
kubectl patch service scheduler -p '{"metadata":{"labels":{"monitored-by":"prometheus"}}}'
kubectl patch service worker    -p '{"metadata":{"labels":{"monitored-by":"prometheus"}}}'
```

**Grafana "CAS Storage Used" shows "No data"**
Edit the panel, replace the PromQL query with:
```
cas_storage_bytes
```
In the **Field** tab set Unit to `bytes (B)` and Max to `10000000`.

**CAS metrics show 0 after pod restart**
Flush MinIO to force real uploads, then run a build:
```powershell
kubectl exec -it $(kubectl get pod -l app=minio -o jsonpath='{.items[0].metadata.name}') -- sh -c "rm -rf /data/buildfarm/*"
.\target\release\cli.exe --scheduler http://localhost:3000 --cas http://localhost:50051 build --dir .\test-project
```

**Port already in use for metrics**
Use a different local port:
```powershell
kubectl port-forward service/cas 29090:9090
curl http://localhost:29090/metrics
```

**`release name already in use` with helm**
```powershell
helm upgrade --install keda kedacore/keda --namespace keda --create-namespace
```

**`protoc not found` during cargo build**
```powershell
winget install Google.Protobuf
```