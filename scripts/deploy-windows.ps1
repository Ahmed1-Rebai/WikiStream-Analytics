$ErrorActionPreference = 'Stop'
$Context = 'docker-desktop'
$Namespace = 'wikistream-ns'

function Invoke-Kubectl {
    param([string[]]$KubectlArguments)
    & kubectl --context $Context @KubectlArguments
    if ($LASTEXITCODE -ne 0) { throw "kubectl failed: $KubectlArguments" }
}

Write-Host "Checking Docker Desktop Kubernetes context '$Context'..."
Invoke-Kubectl -KubectlArguments @('get', 'nodes')

Write-Host 'Deploying the data services with the Windows resource profile...'
Invoke-Kubectl -KubectlArguments @('apply', '-k', 'k8s/overlays/windows/stores')
foreach ($StatefulSet in @('kafka', 'cassandra', 'elasticsearch')) {
    Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'rollout', 'status', "statefulset/$StatefulSet", '--timeout=30m')
}
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'rollout', 'status', 'deployment/kibana', '--timeout=15m')

Write-Host 'Creating or updating the Kafka topics, data model, and dashboard...'
Invoke-Kubectl -KubectlArguments @('apply', '-k', 'k8s/bootstrap')
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'wait', 'job', '--selector', 'app.kubernetes.io/component=bootstrap', '--for=condition=complete', '--timeout=15m')

$Version = (Select-String -Path k8s/pipeline/kustomization.yaml -Pattern 'newTag:\s*(\S+)' | Select-Object -First 1).Matches.Groups[1].Value
if (-not $Version) { throw 'Could not read the application image version.' }
Write-Host "Building local pipeline images (version $Version)..."
docker build --tag "wikistream/producer:$Version" apps/producer
if ($LASTEXITCODE -ne 0) { throw 'Producer image build failed.' }
docker build --target runtime --tag "wikistream/spark:$Version" apps/spark
if ($LASTEXITCODE -ne 0) { throw 'Spark image build failed.' }

Write-Host 'Deploying the producer and Spark streaming pipeline...'
Invoke-Kubectl -KubectlArguments @('apply', '-k', 'k8s/overlays/windows/pipeline')
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'rollout', 'status', 'deployment/producer', '--timeout=10m')
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'rollout', 'status', 'statefulset/spark-driver', '--timeout=15m')

Write-Host 'WikiStream is ready. Use kubectl port-forward for Kibana, Elasticsearch, and Spark UI.'
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'get', 'pods', '-o', 'wide')
