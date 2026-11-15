param([switch]$SkipStores)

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

if (-not $SkipStores) {
Write-Host 'Checking for workloads from the earlier Windows setup...'
$KafkaServiceName = & kubectl --context $Context -n $Namespace get statefulset/kafka --ignore-not-found -o 'jsonpath={.spec.serviceName}'
if ($LASTEXITCODE -ne 0) { throw 'Could not inspect the existing Kafka StatefulSet.' }
if ($KafkaServiceName -and $KafkaServiceName -ne 'kafka-headless') {
    Write-Warning 'The existing Kafka StatefulSet uses an older, incompatible layout. Replacing it deletes its pod and any Kafka events stored there; the older setup used temporary pod storage.'
    $ReplaceKafka = Read-Host 'Replace the old Kafka StatefulSet and continue? (y/N)'
    if ($ReplaceKafka -notmatch '^(y|yes)$') { throw 'Deployment stopped. The existing Kafka StatefulSet was left unchanged.' }
    Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'delete', 'statefulset/kafka', '--wait=true')
}

$CassandraClaimName = & kubectl --context $Context -n $Namespace get statefulset/cassandra --ignore-not-found -o 'jsonpath={.spec.volumeClaimTemplates[0].metadata.name}'
if ($LASTEXITCODE -ne 0) { throw 'Could not inspect the existing Cassandra StatefulSet.' }
if ($CassandraClaimName -eq 'data') {
    Write-Host 'Retaining the earlier Cassandra disks and creating fresh disks for the current data model.'
    Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'patch', 'statefulset/cassandra', '--type=merge', '--patch-file', 'scripts/cassandra-pvc-retention.json')
    Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'delete', 'statefulset/cassandra', '--wait=true')
}

$LegacyElasticsearch = & kubectl --context $Context -n $Namespace get statefulset/elasticsearch-nodes --ignore-not-found -o name
if ($LASTEXITCODE -ne 0) { throw 'Could not inspect the earlier Elasticsearch StatefulSet.' }
if ($LegacyElasticsearch) {
    Write-Host 'Scaling down the earlier Elasticsearch StatefulSet. Its existing persistent disks are retained.'
    Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'statefulset/elasticsearch-nodes', '--replicas=0')
}

Write-Host 'Deploying the data services with the Windows resource profile...'
Invoke-Kubectl -KubectlArguments @('apply', '-k', 'k8s/overlays/windows/stores')

Write-Host 'Starting Kafka first...'
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'statefulset/kafka', '--replicas=3')
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'rollout', 'status', 'statefulset/kafka', '--timeout=30m')

Write-Host 'Starting Cassandra...'
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'statefulset/cassandra', '--replicas=3')
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'rollout', 'status', 'statefulset/cassandra', '--timeout=30m')

Write-Host 'Starting Elasticsearch...'
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'statefulset/elasticsearch', '--replicas=3')
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'rollout', 'status', 'statefulset/elasticsearch', '--timeout=30m')

Write-Host 'Starting Kibana...'
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'scale', 'deployment/kibana', '--replicas=1')
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'rollout', 'status', 'deployment/kibana', '--timeout=15m')
} else {
    Write-Host 'Keeping the existing store workloads and continuing with bootstrap and the pipeline.'
}

Write-Host 'Creating or updating the Kafka topics, data model, and dashboard...'
Invoke-Kubectl -KubectlArguments @('-n', $Namespace, 'delete', 'job', '--selector', 'app.kubernetes.io/component=bootstrap', '--ignore-not-found')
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
