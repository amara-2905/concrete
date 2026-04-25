# One-time Setup

```powershell
minikube start --cpus=6 --memory=7g --driver=docker

helm repo add kedacore https://kedacore.github.io/charts
helm repo update
helm upgrade --install keda kedacore/keda --namespace keda --create-namespace
kubectl get pods -n keda -w

minikube -p minikube docker-env --shell powershell | Invoke-Expression
docker build -f Dockerfile.cas       -t buildfarm/cas:latest       .
docker build -f Dockerfile.scheduler -t buildfarm/scheduler:latest .
docker build -f Dockerfile.worker    -t buildfarm/worker:latest    .
minikube ssh "docker images | grep buildfarm"

kubectl apply -f k8s/redis.yaml
kubectl apply -f k8s/minio.yaml
kubectl apply -f k8s/cas.yaml
kubectl apply -f k8s/scheduler.yaml
kubectl apply -f k8s/worker.yaml
kubectl apply -f k8s/worker-scaledobject.yaml
kubectl get pods -w

kubectl exec -it minio-0 -- mc alias set local http://localhost:9000 minioadmin minioadmin
kubectl exec -it minio-0 -- mc mb local/buildfarm
kubectl exec -it minio-0 -- mc ls local

minikube ssh "docker pull gcc:13"

cargo build --release -p cli
```

# Every Session

```powershell
minikube start

kubectl port-forward service/scheduler 3000:3000
kubectl port-forward service/scheduler 50052:50052
kubectl port-forward service/cas 50051:50051

kubectl get pods
```

# Build

```powershell
.\target\release\cli.exe --scheduler http://localhost:3000 build --dir .\test-project
```

# Rebuild After Code Changes

```powershell
minikube -p minikube docker-env --shell powershell | Invoke-Expression
docker build -f Dockerfile.cas       -t buildfarm/cas:latest       .
docker build -f Dockerfile.scheduler -t buildfarm/scheduler:latest .
docker build -f Dockerfile.worker    -t buildfarm/worker:latest    .
kubectl rollout restart deployment/cas deployment/scheduler deployment/worker
kubectl rollout status deployment/scheduler
```

# Dashboard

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

# MinIO Console

```powershell
kubectl port-forward pod/minio-0 9001:9001
```

# Check Metrics

```powershell
kubectl port-forward service/scheduler 19090:9090
kubectl port-forward service/cas 29090:9090
kubectl port-forward service/worker 39090:9090

curl http://localhost:19090/metrics
curl http://localhost:29090/metrics
curl http://localhost:39090/metrics
```

# Logs

```powershell
kubectl logs deployment/scheduler --tail=50
kubectl logs deployment/cas --tail=50
kubectl logs -l app=worker --tail=50
```

# Fault Tolerance Test

```powershell
kubectl get pods -w
.\target\release\cli.exe --scheduler http://localhost:3000 build --dir .\test-project
kubectl delete pod -l app=worker --wait=false
```

# Stop

```powershell
minikube stop
```

.\target\release\cli.exe --scheduler http://localhost:3000 build --dir .\test-project --out .\buildfarm-out\app
docker run --rm -v "${PWD}:/work" -w /work gcc:13 bash -lc "file ./buildfarm-out/app"
docker run --rm -v "${PWD}:/work" -w /work gcc:13 bash -lc "chmod +x ./buildfarm-out/app && ./buildfarm-out/app" | Tee-Object -FilePath .\buildfarm-out\actual-output.txt
@"
Sum: 7
Msg: Hello, BuildFarm!
"@ | Set-Content .\buildfarm-out\expected-output.txt
Compare-Object (Get-Content .\buildfarm-out\expected-output.txt) (Get-Content .\buildfarm-out\actual-output.txt)