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

Write-Host 'Stopping the producer...'
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'deployment/producer', '--replicas=0', '--timeout=10m')

Write-Host 'Stopping Spark...'
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'statefulset/spark-driver', '--replicas=0', '--timeout=10m')

$Deadline = (Get-Date).AddMinutes(5)
do {
    $Executors = & kubectl --context $Context -n $Namespace get pods -l 'spark-role=executor' -o name
    if ($LASTEXITCODE -ne 0) { throw 'Could not check for Spark executor pods.' }
    if (-not $Executors) { break }
    if ((Get-Date) -ge $Deadline) { throw 'Spark executor pods did not stop within five minutes.' }
    Start-Sleep -Seconds 2
} while ($true)

Write-Host 'Stopping Kibana and the data services...'
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'deployment/kibana', '--replicas=0', '--timeout=10m')
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'statefulset/elasticsearch', '--replicas=0', '--timeout=10m')
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'statefulset/cassandra', '--replicas=0', '--timeout=10m')
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'statefulset/kafka', '--replicas=0', '--timeout=10m')

Write-Host 'All WikiStream workloads are stopped. Persistent volumes and stored data were retained.'
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'get', 'pods')
