## Commands to run the Project

### First Time Setup
Start minikube in a Docker Container
```powershell
minikube start --cpus=6 --memory=7g --driver=docker
```

Install Keda for autoscaling of Workers
```powershell
helm repo add kedacore https://kedacore.github.io/charts
helm repo update
helm upgrade --install keda kedacore/keda --namespace keda --create-namespace
kubectl get pods -n keda -w
```

Inside the minikube container build the Docker Images 
```powershell
minikube -p minikube docker-env --shell powershell | Invoke-Expression
docker build -f Dockerfile.cas       -t buildfarm/cas:latest       .
docker build -f Dockerfile.scheduler -t buildfarm/scheduler:latest .
docker build -f Dockerfile.worker    -t buildfarm/worker:latest    .
docker build -f Dockerfile.toolchain -t buildfarm/toolchain:latest .
minikube ssh "docker images | grep buildfarm" # To verify which images are present
```

Apply the Kubernetes Manifests
```powershell
kubectl apply -f k8s/redis.yaml
kubectl apply -f k8s/minio.yaml
kubectl apply -f k8s/cas.yaml
kubectl apply -f k8s/scheduler.yaml
kubectl apply -f k8s/worker.yaml
kubectl apply -f k8s/worker-scaledobject.yaml
kubectl get pods -w
```

Create a bucket in Minio
```powershell
kubectl exec -it minio-0 -- mc alias set local http://localhost:9000 minioadmin minioadmin
kubectl exec -it minio-0 -- mc mb local/buildfarm
kubectl exec -it minio-0 -- mc ls local
```

Pull the Compiler Image
```powershell
minikube ssh "docker pull gcc:13"
```

Build CLI 
```powershell
cargo build --release -p cli
```

Stop minikube after the build process is done
```powershell
minikube stop
```

### Do this every session
Start the minikube container
```powershell
minikube start
```

Run these commands in three different terminals
```powershell
# Terminal - 1
kubectl port-forward service/scheduler 3000:3000

# Terminal - 2
kubectl port-forward service/scheduler 50052:50052

# Terminal - 3
kubectl port-forward service/cas 50051:50051
```

To check which pods are running:
```powershell
kubectl get pods
```

### Build the Project (cpp Project)
```powershell
.\target\release\cli.exe --scheduler http://localhost:3000 build --dir .\test-project --out .\buildfarm-out\app
```

### Verification of the Build Outputs
```powershell
docker run --rm -v "${PWD}:/work" -w /work gcc:13 bash -lc "file ./buildfarm-out/app"
docker run --rm -v "${PWD}:/work" -w /work gcc:13 bash -lc "chmod +x ./buildfarm-out/app && ./buildfarm-out/app"
```

### Rebuild After Code Changes
```powershell
minikube -p minikube docker-env --shell powershell | Invoke-Expression
docker build -f Dockerfile.cas       -t buildfarm/cas:latest       .
docker build -f Dockerfile.scheduler -t buildfarm/scheduler:latest .
docker build -f Dockerfile.worker    -t buildfarm/worker:latest    .
docker build -f Dockerfile.toolchain -t buildfarm/toolchain:latest .
kubectl rollout restart deployment/cas deployment/scheduler deployment/worker-compile deployment/worker-link
kubectl rollout status deployment/scheduler
kubectl rollout status deployment/worker-compile
kubectl rollout status deployment/worker-link
```

### Check Worker Pool Status
```powershell
kubectl get deploy worker-compile worker-link
kubectl get scaledobject worker-compile-scaler worker-link-scaler
kubectl exec redis-0 -- redis-cli LLEN compile_queue
kubectl exec redis-0 -- redis-cli LLEN link_queue
```

### Verify ccache is working
```powershell
minikube ssh "docker run --rm -v /var/lib/buildfarm-ccache:/ccache buildfarm/toolchain:latest ccache -s"
minikube ssh "du -sh /var/lib/buildfarm-ccache"
```

### Dashboard
```powershell
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update
helm upgrade --install monitoring prometheus-community/kube-prometheus-stack `
  --namespace monitoring `
  --create-namespace `
  --set grafana.adminPassword=admin `
  --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false
kubectl get pods -n monitoring -w

kubectl apply -f k8s/servicemonitor.yaml
kubectl patch service scheduler -p '{"metadata":{"labels":{"monitored-by":"prometheus"}}}'
kubectl patch service worker    -p '{"metadata":{"labels":{"monitored-by":"prometheus"}}}'
kubectl patch service cas       -p '{"metadata":{"labels":{"monitored-by":"prometheus"}}}'

kubectl port-forward -n monitoring service/monitoring-grafana 4000:80
```

### MinIO Console
```powershell
kubectl port-forward pod/minio-0 9001:9001
```

### Check Metrics
```powershell
kubectl port-forward service/scheduler 19090:9090
kubectl port-forward service/cas 29090:9090
kubectl port-forward service/worker 39090:9090

curl http://localhost:19090/metrics
curl http://localhost:29090/metrics
curl http://localhost:39090/metrics
```

### Logs
```powershell
kubectl logs deployment/scheduler --tail=50
kubectl logs deployment/cas --tail=50
kubectl logs deployment/worker-compile --tail=50
kubectl logs deployment/worker-link --tail=50
```