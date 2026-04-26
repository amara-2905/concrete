## Features of the Project
### Parallel Compilation

The scheduler scans `#include` dependencies using `g++ -M`, builds a DAG of compile actions, and dispatches all independent actions simultaneously using `tokio::JoinSet`. Each `.c` / `.cpp` file compiles in its own Docker container on a separate worker pod.

### Content-Addressable Store (CAS)

Every input file and every compiled artifact is stored in MinIO keyed by SHA-256 hash. If the same file appears in two different builds, it is uploaded once and reused. Blobs are compressed with zstd in transit.

### Action Cache

Each compile action is fingerprinted by a SHA-256 hash of its inputs, compiler, and flags. Before dispatching, the scheduler checks Redis for a cached result. A cache hit means zero work - the worker is not involved at all.

### Two-Stage Build Pipeline

Compile actions run in parallel on `worker-compile` pods and write `.o` files to CAS. Once all compile actions complete, a single link action runs on a `worker-link` pod to produce the final binary.

### Pull-Based Load Balancing

Compile jobs go to `compile_queue`, link jobs go to `link_queue`. Workers pull from their queue using `BRPOPLPUSH` - an idle worker picks up the next job immediately, a busy worker stays on its current job. This is the **Join-Idle-Queue (JIQ)** pattern, proven asymptotically optimal for distributed task queues.

### KEDA Autoscaling

KEDA scales `worker-compile` and `worker-link` pods based on Redis queue depth. One new compile worker is added per 5 queued jobs, one new link worker per queued link job. Workers scale back down after 30 seconds of idle.

### Fault Tolerance

Jobs are moved from `compile_queue` to `processing_queue` atomically via `BRPOPLPUSH` before execution begins. If a worker pod dies mid-build, Kubernetes restarts it within seconds. For jobs already in `processing_queue`, a watchdog task on the scheduler scans every 60 seconds and re-queues any job whose timestamp is older than 300 seconds.

### ccache Integration

The toolchain image wraps `g++` and `gcc` with ccache via `/usr/lib/ccache` symlinks. A shared cache volume is bind-mounted from the Kubernetes node into each build container. On repeated builds of unchanged files, ccache serves object files directly without invoking the compiler.

### Observability

Prometheus metrics are exposed on `:9090` from the scheduler, CAS, and worker pods. A Grafana dashboard shows cache hit rate, queue depth, build duration (p50/p99), active workers, watchdog recoveries, and CAS storage used.