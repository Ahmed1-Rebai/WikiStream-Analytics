$ErrorActionPreference = 'Stop'
$k8sDir = $PSScriptRoot

foreach ($tool in @('kubectl')) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
        throw "Required command '$tool' was not found. Install Docker Desktop with Kubernetes enabled, or configure kubectl for your cluster."
    }
}

kubectl cluster-info | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'kubectl cannot reach the active Kubernetes cluster.' }

kubectl apply -f (Join-Path $k8sDir 'namespace.yaml')
if ($LASTEXITCODE -ne 0) { throw 'Namespace creation failed.' }

# Stateful Cassandra pods need stable per-pod DNS to join one ring. Replace the
# old ClusterIP service with the headless service declared in cassandra.yaml.
$cassandraServiceIP = kubectl get service cassandra -n wikistream-ns -o "jsonpath={.spec.clusterIP}" 2>$null
if ($LASTEXITCODE -eq 0 -and $cassandraServiceIP -and $cassandraServiceIP -ne 'None') {
    kubectl delete service cassandra -n wikistream-ns --wait=true
    if ($LASTEXITCODE -ne 0) { throw 'Could not replace the legacy Cassandra service.' }
}

# Free the old single-node Elasticsearch pod's memory before starting the
# three-node StatefulSet. The old Deployment has no mounted persistent volume.
kubectl get deployment elasticsearch -n wikistream-ns -o name 2>$null | Out-Null
if ($LASTEXITCODE -eq 0) {
    kubectl scale deployment elasticsearch -n wikistream-ns --replicas=0
    if ($LASTEXITCODE -ne 0) { throw 'Could not stop the legacy Elasticsearch pod.' }
}

foreach ($manifest in @('kafka.yaml', 'cassandra.yaml', 'elasticsearch.yaml', 'kibana.yaml')) {
    kubectl apply -f (Join-Path $k8sDir $manifest)
    if ($LASTEXITCODE -ne 0) { throw "Applying $manifest failed." }
}

kubectl rollout status statefulset/kafka -n wikistream-ns --timeout=300s
if ($LASTEXITCODE -ne 0) { throw 'Kafka did not become ready.' }
kubectl rollout status statefulset/cassandra -n wikistream-ns --timeout=600s
if ($LASTEXITCODE -ne 0) { throw 'Cassandra did not become ready.' }
kubectl rollout status statefulset/elasticsearch-nodes -n wikistream-ns --timeout=600s
if ($LASTEXITCODE -ne 0) { throw 'Elasticsearch did not become ready.' }

# Retire the earlier single-node deployment after its replacement is healthy.
kubectl delete deployment elasticsearch -n wikistream-ns --ignore-not-found=true

kubectl get pods -n wikistream-ns -o wide
