## Tests to verify that the Project is working
### Build Verification
Run a build and verify the output binary is correct:
```powershell
.\target\release\cli.exe --scheduler http://localhost:3000 build --dir .\test --out .\buildfarm-out\xxx
```

Verify the binary:
```powershell
docker run --rm -v "${PWD}:/work" -w /work gcc:13 bash -lc "file ./buildfarm-out/xxx"

docker run --rm -v "${PWD}:/work" -w /work gcc:13 bash -lc "chmod +x ./buildfarm-out/clox && ./buildfarm-out/xxx"
```

### Cache Hit Verification
Run the same build twice. The second build should complete in under a second with all actions as cache hits:
```powershell
.\target\release\cli.exe --scheduler http://localhost:3000 build --dir .\test --out .\buildfarm-out\xxx
```
Expected output: progress bar fills immediately showing all actions cached.

### ccache Verification
Run two builds back to back then check ccache stats:
```powershell
# Run this command 2 times
.\target\release\cli.exe --scheduler http://localhost:3000 build --dir .\test --out .\buildfarm-out\xxx

minikube ssh "docker run --rm -v /var/lib/buildfarm-ccache:/ccache buildfarm/toolchain:latest ccache -s"
```
Expected: `Hits` count increases on the second build, `Direct` hits at 100%.

### KEDA Autoscaling Verification
Clear the cache first so jobs actually get dispatched, then watch pods scale:
```powershell
kubectl exec -it redis-0 -- redis-cli flushall
kubectl exec -it minio-0 -- mc rm --recursive --force local/buildfarm

# Terminal 1 - watch pods
kubectl get pods -w

# Terminal 2 - submit build
.\target\release\cli.exe --scheduler http://localhost:3000 build --dir .\test --out .\buildfarm-out\xxx
```
Expected: worker-compile pod count increases during build, scales back down after 30 seconds.

### Fault Tolerance Verification
```powershell
# Terminal 1 - watch pods
kubectl get pods -w

# Terminal 2 - submit build
.\target\release\cli.exe --scheduler http://localhost:3000 build --dir .\test --out .\buildfarm-out\xxx 

# Terminal 3 - kill worker immediately after build is submitted
kubectl delete pod -l app=worker,role=compile --wait=false
```
Expected: Kubernetes recreates the worker pod within 2 seconds. Build completes successfully.

### Load Balancing Verification
Check queue depths during a build:
```powershell
kubectl exec redis-0 -- redis-cli LLEN compile_queue

kubectl exec redis-0 -- redis-cli LLEN link_queue

kubectl get deploy worker-compile worker-link

kubectl get scaledobject worker-compile-scaler worker-link-scaler
```
Expected: compile jobs distributed across worker-compile pods, link jobs to worker-link pods.