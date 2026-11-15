# WikiStream Analytics

Every edit made to Wikipedia and its sister projects, anywhere in the world,
captured, stored and visualised within about five seconds.

WikiStream is a **Kappa architecture** running on Kubernetes: one streaming
path from Wikimedia's live event stream to two NoSQL stores chosen for what
each does best, and a real-time dashboard on top.

![WikiStream dashboard](docs/images/dashboard-overview.jpg)
![Map of the edited articles and word cloud](docs/images/dashboard-map.jpg)

> This branch keeps the full project structure and pipeline, with a Windows
> profile for Docker Desktop Kubernetes on a 16 GB PC. The profile uses the
> same three-node Kafka, Cassandra and Elasticsearch services as Linux, with
> smaller heaps and memory limits for a 7.5 GiB cluster allocation.

## Architecture

```mermaid
flowchart LR
    WM([Wikimedia<br/>EventStreams]) -- SSE --> P[Producer]
    P -- idempotent writes --> K[(Kafka<br/>3 brokers · KRaft)]
    K --> S[Spark Structured Streaming<br/>driver + 1 executor on Windows]
    S -- "query 1 · LOCAL_QUORUM" --> C[(Cassandra<br/>3 nodes · RF 3)]
    S -- "query 2 · id = event id" --> E[(Elasticsearch<br/>3 nodes)]
    API([MediaWiki API<br/>coordinates]) -. rate-limited .-> S
    E --> KB[Kibana<br/>dashboard]
```

| Layer | Technology | Role |
|---|---|---|
| Ingestion | Python producer | Bridges the Wikimedia SSE stream to Kafka, byte for byte |
| Log | Apache Kafka 3.9 (KRaft) | Replayable source of truth of the Kappa architecture |
| Processing | Apache Spark 3.5 Structured Streaming | Parses, enriches, geolocates; two independent sinks |
| Wide-column store | Apache Cassandra 5.0 | Immutable ledger, query-driven model, write-heavy (AP) |
| Document store | Elasticsearch 8.15 | Full-text, aggregations and geo search, read-heavy (CP) |
| Visualisation | Kibana 8.15 | Dashboard provisioned from Git |
| Platform | Docker Desktop Kubernetes, Kustomize, PowerShell | Everything declared as code, one command to deploy it |

Docker Desktop runs the services on its local Kubernetes node. The Windows
profile retains three replicas for Kafka, Cassandra and Elasticsearch, but
does not assume multiple nodes or availability zones. This is a local learning
setup; it does not provide host-level redundancy.

Design and trade-offs (data model, exactly-once, CAP, resilience results) are
detailed in [docs/architecture.md](docs/architecture.md).

## Quick start

Requirements: Windows 10/11, Docker Desktop with Kubernetes enabled, `kubectl`,
Python 3.10 or newer, and internet access. In Docker Desktop's Resources
settings, assign about **7.5 GiB of memory** to Kubernetes. Keep Docker Desktop
in Linux container mode and select the `docker-desktop` Kubernetes context.

```powershell
cd path\to\WikiStream
powershell -ExecutionPolicy Bypass -File .\scripts\deploy-windows.ps1
```

The script deploys the services and data model, builds the producer and Spark
images in Docker Desktop, and starts the complete streaming pipeline. The first
run downloads several large images and may take a while. To open the interfaces,
start each port-forward in its own PowerShell window:

When moving from the earlier Windows setup, the script asks before replacing
its incompatible Kafka StatefulSet. Confirming deletes that old Kafka pod and
its temporary event log. For Cassandra, the script retains the earlier disks
and creates fresh disks for the current data model. The old Elasticsearch
StatefulSet is scaled down and its disks are retained.

```powershell
kubectl --context docker-desktop -n wikistream-ns port-forward svc/kibana 5601:5601
kubectl --context docker-desktop -n wikistream-ns port-forward svc/elasticsearch 9200:9200
kubectl --context docker-desktop -n wikistream-ns port-forward svc/spark-ui 4040:4040
```

| Interface | Address |
|---|---|
| Kibana dashboard | <http://localhost:5601> |
| Spark UI (streaming queries, executors) | <http://localhost:4040> |
| Elasticsearch API | <http://localhost:9200> |

The local services run without authentication. Keep the port-forwards bound to
localhost and do not expose these services to a network.

## What the Windows deployment does

| Step | Action | Result |
|---|---|---|
| 1 | `kubectl --context docker-desktop` | Uses the already-running Docker Desktop cluster |
| 2 | Windows Kustomize overlay | Removes multi-node scheduling assumptions and applies lower memory settings ([k8s/overlays/windows](k8s/overlays/windows)) |
| 3 | Bootstrap manifests | Creates Kafka topics, Cassandra schema, Elasticsearch templates and Kibana dashboard ([k8s/bootstrap](k8s/bootstrap)) |
| 4 | Docker builds | Builds the producer and Spark images locally |
| 5 | Pipeline manifests | Starts the producer and Spark streaming job ([k8s/pipeline](k8s/pipeline)) |

The Linux `Makefile` and k3d cluster definition remain in the repository for
the Linux profile. On Windows, use the PowerShell deployment script above.
If the stores are already running and you only need to refresh bootstrap or the
streaming pipeline, run the script with `-SkipStores` to leave them running.

```powershell
kubectl --context docker-desktop -n wikistream-ns get pods -o wide
kubectl --context docker-desktop -n wikistream-ns get pvc
```

## See it work

```powershell
# Check that all workloads are running
kubectl --context docker-desktop -n wikistream-ns get pods

# Confirm Kafka is receiving Wikimedia events
kubectl --context docker-desktop -n wikistream-ns exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic wikimedia-recentchange

# Read one recent event from Kafka
kubectl --context docker-desktop -n wikistream-ns exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic wikimedia-recentchange --max-messages 1 --timeout-ms 10000

# Inspect records for the current UTC hour in Cassandra
$hour = [DateTime]::UtcNow.ToString("yyyy-MM-ddTHH:00:00Z")
kubectl --context docker-desktop -n wikistream-ns exec cassandra-0 -- cqlsh -e "SELECT event_time, title, username, user_kind, length_delta FROM wikistream.wikimedia_events WHERE wiki = 'enwiki' AND event_hour = '$hour' LIMIT 10;"

# Search the index (requires the Elasticsearch port-forward above)
curl.exe -s "http://localhost:9200/wikimedia-events-*/_search" -H "Content-Type: application/json" -d '{"size":5,"_source":["title","wiki","user","geo.location"],"query":{"bool":{"filter":[{"geo_distance":{"distance":"500km","geo.location":{"lat":48.85,"lon":2.35}}}]}}}'
```

## Prove it is robust

The automated crash scenarios in this section use the Linux `Makefile` profile.
Break the platform while the stream is flowing, and let the test show that
it healed and that no event was lost or stored twice:

```bash
make chaos FAILURE=cassandra      # kill a Cassandra node
make chaos FAILURE=kafka          # kill a Kafka broker
make chaos FAILURE=elasticsearch  # kill an Elasticsearch node
make chaos FAILURE=spark          # kill the Spark driver
make chaos FAILURE=producer       # kill the producer
make chaos FAILURE=zone           # power off a whole worker node
```

Each run reports how fresh the data stayed in both sinks during the failure,
waits for the platform to heal, then runs the **exactly-once audit**
(`make reconcile`): for one closed minute it compares the events held by
Kafka with the rows in Cassandra and the documents in Elasticsearch.

```text
Reconciliation for 2026-11-14T00:07 UTC
wiki            records  distinct  cassandra   non-minor  elasticsearch   verdict
commonswiki         540       540        540         534            534   exactly once
wikidatawiki        359       359        359         359            359   exactly once
enwiki              349       349        349         303            303   exactly once
```

## Repository layout

```text
infra/            Cluster as code: k3d topology and preflight checks
k8s/
  namespace/      Namespace
  stores/         Layer 1 — Kafka, Cassandra, Elasticsearch, Kibana
  bootstrap/      Layer 2 — topic, CQL schema, index template, dashboard
  pipeline/       Layer 3 — producer and Spark (driver, RBAC, configuration)
apps/
  producer/       Wikimedia EventStreams -> Kafka bridge
  spark/          Structured Streaming job, its image and its unit tests
scripts/          Chaos tests, exactly-once audit, dashboard export
docs/             Specification, roadmap, architecture notes
Makefile          The single entry point
```

## Configuration worth knowing

- **Geolocation budget.** Wikimedia no longer publishes the IP address of
  anonymous editors, so the map shows where the *edited articles* are, using
  their coordinates from the MediaWiki API. That API grants 10 requests per
  minute to clients that do not identify themselves and 200 to those whose
  `User-Agent` carries a contact. To geolocate more edits, set
  `WIKIMEDIA_USER_AGENT` (with your contact URL or e-mail) and
  `GEO_REQUESTS_PER_MINUTE` in [k8s/pipeline/spark/driver.yaml](k8s/pipeline/spark/driver.yaml).
- **Where the state lives.** `WIKISTREAM_STATE_DIR` (default `.state/`) holds
  the nodes' images and volumes; point it at a disk with room, and less than
  85 % full, before `make up`.
- **Image versions.** Set once in [k8s/pipeline/kustomization.yaml](k8s/pipeline/kustomization.yaml).
- **Dashboard.** Edit it in Kibana, then `make dashboard-export` and commit.

## Documentation

- [docs/description.md](docs/description.md) — specification (French)
- [docs/phases.md](docs/phases.md) — roadmap and status (French)
- [docs/architecture.md](docs/architecture.md) — design decisions and measured results (French)
