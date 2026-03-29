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

These steps only need to be done once on a fresh machine.

### 1 — Start minikube

```powershell
minikube start
```

### 2 — Deploy infrastructure

```powershell
kubectl apply -f k8s/redis.yaml
kubectl apply -f k8s/minio.yaml
kubectl apply -f k8s/cas.yaml
kubectl apply -f k8s/scheduler.yaml
kubectl apply -f k8s/worker.yaml
```

Wait for pods to come up:
```powershell
kubectl get pods -w
```

Expected:
```
pod/cas-xxx         1/1   Running
pod/minio-0         1/1   Running
pod/redis-0         1/1   Running
pod/scheduler-xxx   1/1   Running
worker              0/0   (starts at 0 — KEDA scales it up when jobs arrive)
```

### 3 — Create the CAS bucket in MinIO

MinIO does not auto-create buckets. Run this once:

```powershell
kubectl exec -it minio-0 -- mc alias set local http://localhost:9000 minioadmin minioadmin
kubectl exec -it minio-0 -- mc mb local/cas-blobs
```

Verify:
```powershell
kubectl exec -it minio-0 -- mc ls local
# Should show: cas-blobs/
```

### 4 — Pull the compiler image into minikube

```powershell
minikube ssh "docker pull gcc:13"
```

Takes 1–2 minutes. Wait for it to complete before submitting any builds.

### 5 — Enable KEDA worker autoscaling

```powershell
kubectl patch scaledobject worker-scaler --type=merge -p '{"spec":{"minReplicaCount":1}}'
```

### 6 — Build the CLI

```powershell
cargo build --release -p cli
```

Binary will be at `target\release\cli.exe`.

---

## Every Session — Starting the System

### Step 1 — Open port-forwards

Open **three separate PowerShell terminals** and run one command in each. Keep all three open for the entire session.

**Terminal 1 — Scheduler HTTP:**
```powershell
kubectl port-forward service/scheduler 3000:3000
```

**Terminal 2 — Scheduler gRPC (progress stream):**
```powershell
kubectl port-forward service/scheduler 50052:50052
```

**Terminal 3 — CAS gRPC (file uploads):**
```powershell
kubectl port-forward service/cas 50051:50051
```

### Step 2 — Verify health

```powershell
kubectl get pods
```

All pods should be `Running`. If any are in a bad state:
```powershell
kubectl logs deployment/scheduler --tail=20
kubectl logs deployment/cas --tail=20
kubectl logs -l app=worker --tail=20
```

---

## Building a C++ Project

### Submit a build

```powershell
.\target\release\cli.exe --scheduler http://localhost:3000 --cas http://localhost:50051 build --dir .\test-project
```

What happens step by step:
1. CLI walks the project directory and collects all `.cpp`, `.h`, `.hpp` files
2. CLI hashes each file with SHA-256 and uploads blobs to CAS (skips blobs already present)
3. CLI builds `BuildAction` structs and submits them to the scheduler over HTTP
4. Scheduler checks the Redis action cache — hits are skipped, misses are queued
5. KEDA detects queue depth > 0 and scales up worker pods
6. Workers pop jobs, copy input files from CAS into `gcc:13` Docker containers
7. Workers compile each translation unit inside the container
8. Workers upload output `.o` files to CAS, write cache entries to Redis
9. Scheduler receives pub/sub completion signals and updates build progress
10. CLI shows a live progress bar and prints `build complete ✓`

### Cache hit demo

Run the same command again without changing any files:

```powershell
.\target\release\cli.exe --scheduler http://localhost:3000 --cas http://localhost:50051 build --dir .\test-project
```

Every action hits the Redis action cache. The build completes in under a second with no Docker containers created.

### CLI flags reference

| Flag | Default | Description |
|------|---------|-------------|
| `--scheduler` | `http://localhost:3000` | Scheduler HTTP address |
| `--cas` | `http://localhost:50051` | CAS gRPC address |
| `--dir` | `.` | Project directory to build |
| `--compiler` | `g++` | Compiler to use inside the container |
| `--flag` | (none) | Extra compiler flags, repeatable e.g. `--flag -O2 --flag -std=c++17` |

---

## Rebuilding After Code Changes

```powershell
# Point shell at minikube's Docker daemon first
minikube -p minikube docker-env --shell powershell | Invoke-Expression

# Rebuild whichever image changed
docker build -f Dockerfile.cas       -t buildfarm/cas:latest       .
docker build -f Dockerfile.scheduler -t buildfarm/scheduler:latest .
docker build -f Dockerfile.worker    -t buildfarm/worker:latest    .

# Restart the deployment
kubectl rollout restart deployment/cas
kubectl rollout restart deployment/scheduler
kubectl rollout restart deployment/worker

# Wait for rollout
kubectl rollout status deployment/scheduler
```

For CLI-only changes — no Docker rebuild needed:
```powershell
cargo build --release -p cli
```

---

## Observability — Admin Dashboard

### Install Prometheus + Grafana

```powershell
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update

helm install monitoring prometheus-community/kube-prometheus-stack `
  --namespace monitoring `
  --create-namespace `
  --set grafana.adminPassword=admin `
  --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false
```

Wait for pods (takes 1–2 minutes):
```powershell
kubectl get pods -n monitoring -w
```

### Tell Prometheus to scrape your services

Create `k8s/servicemonitor.yaml`:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: buildfarm
  namespace: monitoring
  labels:
    release: monitoring
spec:
  namespaceSelector:
    matchNames:
      - default
  selector:
    matchLabels:
      monitored-by: prometheus
  endpoints:
    - port: metrics
      path: /metrics
      interval: 10s
```

Apply it and label your services:
```powershell
kubectl apply -f k8s/servicemonitor.yaml
kubectl patch service scheduler -p '{\"metadata\":{\"labels\":{\"monitored-by\":\"prometheus\"}}}'
kubectl patch service worker    -p '{\"metadata\":{\"labels\":{\"monitored-by\":\"prometheus\"}}}'
```

### Access Grafana

```powershell
kubectl port-forward -n monitoring service/monitoring-grafana 4000:80
```

Open **http://localhost:4000** — login: `admin` / `admin`

### Import the Build Farm dashboard

In Grafana: **+** → **Import** → **Upload JSON file**

Save this as `k8s/grafana-dashboard.json` and import it:

```json
{
  "title": "Build Farm — Admin Dashboard",
  "uid": "buildfarm-v1",
  "schemaVersion": 38,
  "panels": [
    {
      "type": "stat",
      "title": "Cache Hit Rate",
      "gridPos": { "x": 0, "y": 0, "w": 6, "h": 4 },
      "targets": [{ "expr": "rate(build_cache_hits_total[5m]) / (rate(build_cache_hits_total[5m]) + rate(build_cache_misses_total[5m])) * 100", "legendFormat": "Hit Rate %" }],
      "fieldConfig": { "defaults": { "unit": "percent", "thresholds": { "steps": [{"color":"red","value":0},{"color":"yellow","value":50},{"color":"green","value":80}] } } }
    },
    {
      "type": "stat",
      "title": "Active Workers",
      "gridPos": { "x": 6, "y": 0, "w": 6, "h": 4 },
      "targets": [{ "expr": "kube_deployment_status_replicas_ready{deployment=\"worker\"}", "legendFormat": "Workers Ready" }]
    },
    {
      "type": "stat",
      "title": "Queue Depth",
      "gridPos": { "x": 12, "y": 0, "w": 6, "h": 4 },
      "targets": [{ "expr": "work_queue_depth", "legendFormat": "Jobs Queued" }],
      "fieldConfig": { "defaults": { "thresholds": { "steps": [{"color":"green","value":0},{"color":"yellow","value":10},{"color":"red","value":50}] } } }
    },
    {
      "type": "stat",
      "title": "Watchdog Recoveries",
      "gridPos": { "x": 18, "y": 0, "w": 6, "h": 4 },
      "targets": [{ "expr": "increase(watchdog_recoveries_total[1h])", "legendFormat": "Recoveries (1h)" }]
    },
    {
      "type": "timeseries",
      "title": "Cache Hits vs Misses",
      "gridPos": { "x": 0, "y": 4, "w": 12, "h": 8 },
      "targets": [
        { "expr": "rate(build_cache_hits_total[1m])", "legendFormat": "Hits/s" },
        { "expr": "rate(build_cache_misses_total[1m])", "legendFormat": "Misses/s" }
      ]
    },
    {
      "type": "timeseries",
      "title": "Queue Depth vs Worker Count",
      "gridPos": { "x": 12, "y": 4, "w": 12, "h": 8 },
      "targets": [
        { "expr": "work_queue_depth", "legendFormat": "Queue Depth" },
        { "expr": "kube_deployment_status_replicas_ready{deployment=\"worker\"}", "legendFormat": "Active Workers" }
      ]
    },
    {
      "type": "timeseries",
      "title": "Build Duration (p50 / p99)",
      "gridPos": { "x": 0, "y": 12, "w": 12, "h": 8 },
      "targets": [
        { "expr": "histogram_quantile(0.50, rate(build_duration_seconds_bucket[5m]))", "legendFormat": "p50" },
        { "expr": "histogram_quantile(0.99, rate(build_duration_seconds_bucket[5m]))", "legendFormat": "p99" }
      ],
      "fieldConfig": { "defaults": { "unit": "s" } }
    },
    {
      "type": "gauge",
      "title": "CAS Storage Used",
      "gridPos": { "x": 12, "y": 12, "w": 12, "h": 8 },
      "targets": [{ "expr": "sum(container_fs_usage_bytes{pod=~\"cas-.*\"}) / 1024 / 1024", "legendFormat": "CAS Storage (MB)" }],
      "fieldConfig": { "defaults": { "unit": "MB" } }
    }
  ]
}
```

### MinIO storage console

For live storage usage, object count, and per-file details:

```powershell
kubectl port-forward service/minio 9001:9001
```

Open **http://localhost:9001** — login: `minioadmin` / `minioadmin`

Go to **Buckets → cas-blobs** to see total objects, total storage consumed, and browse individual blobs by hash.

---

## Fault Tolerance Test

Tests at-least-once delivery — the watchdog re-queues jobs from dead workers.

```powershell
# Terminal 1: watch pods
kubectl get pods -w

# Terminal 2: submit a build
.\target\release\cli.exe --scheduler http://localhost:3000 --cas http://localhost:50051 build --dir .\test-project

# Terminal 3: kill the worker mid-build
kubectl delete pod -l app=worker --wait=false
```

Expected: the watchdog (runs every 60s) detects the orphaned job in `processing_queue`, re-queues it to `work_queue`, a new worker pod picks it up, and the build completes successfully.

---

## Autoscaling Test

```powershell
# Watch pods in one terminal
kubectl get pods -w

# Submit build in another
.\target\release\cli.exe --scheduler http://localhost:3000 --cas http://localhost:50051 build --dir .\test-project
```

KEDA checks `work_queue` depth every 30 seconds. When queue depth exceeds 5 jobs per worker, a new pod is added up to 20. After the queue drains, pods scale back to the minimum after the 30-second cooldown.

---

## Quick Reference

```powershell
# ── Start a session ───────────────────────────────────────────────────────────
minikube start
minikube -p minikube docker-env --shell powershell | Invoke-Expression

# ── Port-forwards (each in its own terminal, keep open) ───────────────────────
kubectl port-forward service/scheduler 3000:3000
kubectl port-forward service/scheduler 50052:50052
kubectl port-forward service/cas 50051:50051
kubectl port-forward -n monitoring service/monitoring-grafana 4000:80   # optional
kubectl port-forward service/minio 9001:9001                            # optional

# ── Submit a build ────────────────────────────────────────────────────────────
cargo build --release -p cli
.\target\release\cli.exe --scheduler http://localhost:3000 --cas http://localhost:50051 build --dir .\test-project

# ── Rebuild images after code changes ────────────────────────────────────────
minikube -p minikube docker-env --shell powershell | Invoke-Expression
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
# Ctrl+C in each port-forward terminal, then:
minikube stop
```

---

## Troubleshooting

**`transport error` when connecting to CAS or scheduler**
A port-forward dropped — this is common on Windows. Re-run the `kubectl port-forward` command. To keep it alive automatically:
```powershell
while ($true) { kubectl port-forward service/cas 50051:50051; Start-Sleep 2 }
```

**`No such image: gcc:13` in worker logs**
The compiler image isn't in minikube's Docker daemon. Pull it:
```powershell
minikube ssh "docker pull gcc:13"
```

**`NoSuchBucket` error during CAS upload**
The `cas-blobs` bucket doesn't exist in MinIO. Create it:
```powershell
kubectl exec -it minio-0 -- mc alias set local http://localhost:9000 minioadmin minioadmin
kubectl exec -it minio-0 -- mc mb local/cas-blobs
```

**Build times out, worker shows `Docker container wait error`**
The worker pod and Docker daemon are on separate filesystems — bind mounts don't work in this setup. Make sure you're running the fixed `docker.rs` that uses `upload_to_container` / `download_from_container`. Rebuild the worker image after applying the fix.

**Worker stays at 0 replicas, KEDA shows `ScalingDisabled`**
The deployment was manually scaled to zero. Re-enable:
```powershell
kubectl patch scaledobject worker-scaler --type=merge -p '{"spec":{"minReplicaCount":1}}'
```

**Grafana shows "No data"**
Verify services are labelled correctly:
```powershell
kubectl get service scheduler -o jsonpath='{.metadata.labels}'
```
If the label is missing:
```powershell
kubectl patch service scheduler -p '{\"metadata\":{\"labels\":{\"monitored-by\":\"prometheus\"}}}'
kubectl patch service worker    -p '{\"metadata\":{\"labels\":{\"monitored-by\":\"prometheus\"}}}'
```

**`protoc not found` during cargo build**
```powershell
protoc --version
winget install Google.Protobuf
```