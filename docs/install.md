## Installation
### Docker Desktop
Used to run minikube and build container images.

Download: https://www.docker.com/products/docker-desktop/

### minikube
Runs a local Kubernetes cluster inside Docker.

```powershell
winget install Kubernetes.minikube
```

### kubectl
CLI for interacting with the Kubernetes cluster.

```powershell
winget install Kubernetes.kubectl
```

### Helm
Package manager for Kubernetes - used to install KEDA and Prometheus.

```powershell
winget install Helm.Helm
```

### Rust Toolchain
Download: https://rustup.rs/

### protoc (Protocol Buffer Compiler)
Required by `tonic-build` to generate Rust code from `.proto` files at compile time.

```powershell
winget install Google.Protobuf
```

Verify it's on your PATH:
```powershell
protoc --version
```

### Verify Everything is Installed
```powershell
docker --version
minikube version
kubectl version --client
helm version
rustc --version
protoc --version
```