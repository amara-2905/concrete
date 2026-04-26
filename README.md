## Distributed Parallel Build Infrastructure

A distributed, parallel build system built in Rust. Compiles C++ projects across a fleet of workers coordinated by a scheduler, with content-addressable storage (CAS), Redis-backed job queuing, and Kubernetes-native autoscaling.

### Component Overview

| Component   | Role                                                            |
|-------------|-----------------------------------------------------------------|
| `cas`       | Content-addressable store - uploads/downloads blobs via gRPC   |
| `scheduler` | Accepts build requests, builds DAG, dispatches jobs to Redis   |
| `worker`    | Pops jobs from queue, runs Docker build containers             |
| `cli`       | Collects source files, submits builds, streams progress        |
| Redis       | Work queue + action cache + pub/sub notifications              |
| MinIO       | S3-compatible blob backend for CAS                             |
| KEDA        | Autoscales worker pods based on Redis queue depth              |

---

### Docs

| File | Description |
|-----|-------------|
| [install.md](docs/install.md) | Tools to install before setup |
| [commands.md](docs/commands.md) | Setup, session startup, and operational commands |
| [features.md](docs/features.md) | Features of the Project |
| [tests.md](docs/tests.md) | Verification and Tests |
