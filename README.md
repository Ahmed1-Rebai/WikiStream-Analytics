# WikiStream — run locally on Windows

This guide explains how to start the WikiStream local demo on a Windows PC with Docker Desktop. It is written for a fresh setup, so a classmate can follow it without relying on your machine's settings.

## What this project runs

The Kubernetes cluster runs one Kafka broker, a three-node Cassandra ring, a three-node Elasticsearch cluster, and Kibana. A Python program on your Windows machine reads Wikimedia's live recent-change stream and publishes events to Kafka.

This repository covers project phases 1–3. The Cassandra table and Elasticsearch index are created here, but they will not receive processed records until the Spark ingestion/sink work (phase 4) is added and run. Seeing new events in Kafka proves the producer path is working.

This is a classroom development setup, not a production deployment: Kafka has one broker, its event data is temporary, and Elasticsearch security is disabled for local use. Do not expose these services to the public internet.

## Requirements

Install these on the Windows computer:

1. **Docker Desktop** with its Kubernetes feature enabled. Start Docker Desktop and wait until it says Kubernetes is running.
2. **kubectl**, the Kubernetes command-line client. Docker Desktop commonly installs it; if PowerShell cannot find `kubectl`, install the Kubernetes CLI and reopen PowerShell.
3. **Python 3.10 or newer**, with Python available as `py` in PowerShell.
4. **Git** only if you are cloning the project from a Git repository. Otherwise, unzip/copy the complete `WikiStream` folder.
5. Internet access to download container images and to read Wikimedia EventStreams.

The manifests expect a Kubernetes default `StorageClass` so Kubernetes can create persistent disks for Cassandra and Elasticsearch. Docker Desktop normally provides one. The three Cassandra disks request 8 GiB each and the three Elasticsearch disks request 20 GiB each; these are maximum requested disk capacities, not RAM.

## 1. Open the project folder and check Kubernetes

Open PowerShell and change to the folder containing this README. For example:

```powershell
cd "C:\Users\User\Desktop\Projet No Sql\WikiStream"
```

Check that the Docker Desktop cluster is selected and reachable:

```powershell
kubectl config current-context
kubectl get nodes
kubectl get storageclass
```

With Docker Desktop, the context is usually `docker-desktop` and the node should show `Ready`. If another context is selected, choose Docker Desktop:

```powershell
kubectl config use-context docker-desktop
```

Use Docker Desktop's Kubernetes resource settings to allocate about **7.5 GiB of memory** to Kubernetes for this setup. This is sized for a 16 GB computer; close other memory-heavy applications if pods are repeatedly evicted or fail to start. The containers use reduced JVM heaps (384 MiB for each Cassandra and Elasticsearch node, 256 MiB for Kafka) and memory limits to keep the demo within that budget.

## 2. Deploy the services

Run the provided deployment script from the project folder:

```powershell
powershell -ExecutionPolicy Bypass -File .\k8s\deploy.ps1
```

The first run downloads several large container images and can take a while. Wait until the script finishes. Then check that the pods are ready:

```powershell
kubectl get pods -n wikistream-ns
kubectl get pvc -n wikistream-ns
```

You should eventually see one ready Kafka pod, three ready Cassandra pods, three ready Elasticsearch pods, and one ready Kibana pod. The persistent volume claims should show `Bound`. Elasticsearch may need several minutes on the first start.

If a pod is still starting, watch its status:

```powershell
kubectl get pods -n wikistream-ns --watch
```

Press `Ctrl+C` to stop watching; that does not stop the cluster.

## 3. Create the Cassandra table (first run)

Copy the schema file into the first Cassandra pod, then ask Cassandra to apply it:

```powershell
kubectl cp .\scripts\cassandra_schema.cql wikistream-ns/cassandra-0:/tmp/cassandra_schema.cql
kubectl exec -n wikistream-ns cassandra-0 -- cqlsh -f /tmp/cassandra_schema.cql
```

The script creates the `wikistream` keyspace and events table with replication factor 3, matching the three Cassandra pods. It uses `IF NOT EXISTS`, so it is safe to reapply after a restart.

## 4. Create the Elasticsearch index (first run)

Open a **second PowerShell window**, change to the project folder there too, and keep this port-forward running:

```powershell
kubectl port-forward -n wikistream-ns svc/elasticsearch 9200:9200
```

In the original PowerShell window, create the index with the supplied mapping:

```powershell
curl.exe -X PUT http://localhost:9200/wikimedia_events -H "Content-Type: application/json" --data-binary "@scripts/elasticsearch_mapping.json"
```

The response should include `"acknowledged":true`. Keep the port-forward window open while using Elasticsearch. If the index already exists, Elasticsearch reports that the resource already exists; you can skip this first-run step when restarting a cluster with its existing disks.

## 5. Start the Wikimedia-to-Kafka producer

Open another PowerShell window in the project folder. Create a Python virtual environment and install the project's Python packages:

```powershell
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r .\scripts\requirements.txt
```

In a separate PowerShell window, start the Kafka port-forward and leave it running:

```powershell
kubectl port-forward -n wikistream-ns svc/kafka 9094:9094
```

Back in the Python window, set the Kafka address and a descriptive Wikimedia user agent, then run the producer:

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9094"
$env:WIKIMEDIA_USER_AGENT = "WikiStreamAnalytics/1.0 (educational project)"
.\.venv\Scripts\python.exe .\scripts\producer.py
```

The producer stays active and prints/logs its connection and publishing activity. It needs internet access to Wikimedia. Leave both the producer and Kafka port-forward running. Press `Ctrl+C` in the producer window when you want to stop sending events.

## 6. Check that events are flowing

In another PowerShell window, check the Kafka topic:

```powershell
kubectl exec -n wikistream-ns kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic wikimedia-recentchange
```

Read one event from the topic (this consumes that event from this console reader):

```powershell
kubectl exec -n wikistream-ns kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic wikimedia-recentchange --max-messages 1 --timeout-ms 10000
```

The JSON output should contain a Wikimedia recent-change event. If it times out, check that the producer and Kafka port-forward windows are still running.

Optional health checks:

```powershell
kubectl exec -n wikistream-ns cassandra-1 -- nodetool status
```

The three Cassandra nodes should have status `UN` (up/normal). With the Elasticsearch port-forward still running:

```powershell
curl.exe "http://localhost:9200/_cluster/health?pretty"
```

The cluster should report three nodes and eventually `green` health. Because phase 4 is not included in this local setup yet, the index may have zero documents even though Kafka is receiving events.

## 7. Open Kibana (optional)

Start another port-forward:

```powershell
kubectl port-forward -n wikistream-ns svc/kibana 5601:5601
```

Open [http://localhost:5601](http://localhost:5601) in your browser. Kibana is the browser interface for Elasticsearch. It may take a short time to become available after its pod starts.

## Stop and restart

To stop the demo for now:

1. Press `Ctrl+C` in the producer window.
2. Press `Ctrl+C` in each port-forward window.
3. To stop the Kubernetes workloads and free their memory while keeping the cluster installed, run:

```powershell
kubectl scale statefulset --all --replicas=0 -n wikistream-ns
kubectl scale deployment kibana --replicas=0 -n wikistream-ns
```

To start them again, run the deployment script from the project folder:

```powershell
powershell -ExecutionPolicy Bypass -File .\k8s\deploy.ps1
```

Then start the Kafka and Elasticsearch port-forwards and the producer again as described above. Cassandra/Elasticsearch use persistent volumes, so their data normally remains when pods stop. Kafka stores its local log in temporary pod storage in this demo, so Kafka events can disappear if the Kafka pod is recreated. Stopping Docker Desktop stops the local cluster; start Docker Desktop again and wait for Kubernetes before using `kubectl`.

## Troubleshooting

- **`kubectl` cannot connect / no nodes:** Start Docker Desktop, enable Kubernetes, wait for it to finish starting, and select `docker-desktop` with `kubectl config use-context docker-desktop`.
- **Pods show `Pending`:** Run `kubectl describe pod <pod-name> -n wikistream-ns` and `kubectl get pvc -n wikistream-ns`. A missing default StorageClass or insufficient local resources commonly prevents scheduling or disk binding.
- **Pods show `ImagePullBackOff`:** Check internet access and Docker Desktop's status, then inspect details with `kubectl describe pod <pod-name> -n wikistream-ns`.
- **Port-forward says the local port is already in use:** Stop the earlier port-forward with `Ctrl+C`, or use a different local port and update the corresponding URL/address.
- **Producer cannot connect to Kafka:** Confirm the Kafka pod is ready and that `kubectl port-forward -n wikistream-ns svc/kafka 9094:9094` is still running. The producer uses `localhost:9094`; containers inside Kubernetes use `kafka.wikistream-ns.svc.cluster.local:9092`.
- **Schema/mapping initialization fails:** Confirm all pods are ready. For Elasticsearch, check whether the `wikimedia_events` index already exists; it only needs creation once while its persistent disk is retained.

## Project files

```text
WikiStream/
├── README.md
├── docs/                 Project plan, phases, and architecture notes
├── k8s/                  Kubernetes manifests and deployment script
└── scripts/              Wikimedia producer, Cassandra schema, ES mapping
```

The design and phase details are in [docs/PLAN.md](docs/PLAN.md), [docs/phases.md](docs/phases.md), and [docs/description.md](docs/description.md).
