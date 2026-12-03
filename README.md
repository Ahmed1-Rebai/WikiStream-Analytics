# WikiStream Analytics

[![CI](https://github.com/Ahmed1-Rebai/WikiStream-Analytics/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Ahmed1-Rebai/WikiStream-Analytics/actions/workflows/ci.yml)

Every edit made to Wikipedia and its sister projects, anywhere in the world,
captured, stored and indexed within about five seconds, then shown on a live
dashboard.

WikiStream is a **Kappa architecture** running on Kubernetes: one streaming
path from Wikimedia's live event stream to two NoSQL stores chosen for what
each does best, and a real-time dashboard on top.

![WikiStream dashboard](docs/images/dashboard-overview.jpg)
![Map of the edited articles and word cloud](docs/images/dashboard-map.jpg)

> This branch holds the full-size platform for Linux, whose cluster is itself
> created from code. The [`windows`](../../tree/windows) branch holds the
> reduced profile for Docker Desktop on a 16 GB Windows PC.

## Architecture

```mermaid
flowchart LR
    WM([Wikimedia<br/>EventStreams]) -- SSE --> P[Producer]
    P -- idempotent writes --> K[(Kafka<br/>3 brokers · KRaft)]
    K --> S[Spark Structured Streaming<br/>driver + 1–3 executors]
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
| Platform | k3d (k3s in Docker), Kustomize, Make | Everything declared as code, one command to build it |

The cluster has one control-plane node and three workers, **each worker
standing for an availability zone**. Kafka, Cassandra and Elasticsearch run
exactly one replica per zone and are rack-aware, so an entire zone can
disappear without interrupting the stream or losing a single event.

Design and trade-offs (data model, exactly-once, CAP, resilience results) are
detailed in [docs/architecture.md](docs/architecture.md).

## Quick start

Requirements: Linux, Docker, [k3d](https://k3d.io) ≥ 5.7, `kubectl`, `make`,
about 18 GB of free memory and 25 GB of disk.

```bash
make up
```

That single command checks the machine, creates the cluster from
[infra/k3d/cluster.yaml](infra/k3d/cluster.yaml), deploys the stores, creates
the data model, builds the two images and starts the pipeline. The first run
downloads about 4 GB of images. Then open:

| Interface | Address |
|---|---|
| Kibana dashboard | <http://localhost:5601> |
| Spark UI (streaming queries, executors) | <http://localhost:4040> |
| Elasticsearch API | <http://localhost:9200> |

All ports are bound to the loopback interface only: the stack runs without
authentication and must not be exposed to a network.

## What `make up` does

| Step | Target | Result |
|---|---|---|
| 1 | `cluster-up` | 4-node k3d cluster, zones labelled, state kept under `.state/` |
| 2 | `preload` | Upstream images pulled once on the host, loaded into every node |
| 3 | `stores` | Kafka, Cassandra, Elasticsearch, Kibana ([k8s/stores](k8s/stores)) |
| 4 | `bootstrap` | Topic, CQL schema, index template, dashboard ([k8s/bootstrap](k8s/bootstrap)) |
| 5 | `images` | Producer and Spark images built and loaded into the cluster |
| 6 | `pipeline` | Producer and Spark streaming job ([k8s/pipeline](k8s/pipeline)) |

Every step is idempotent and can be run on its own. `make help` lists all
targets; the most useful ones day to day:

```bash
make status          # pods and where they run
make cluster-stop    # pause everything, keep all data
make cluster-start   # resume
make cluster-down    # delete the cluster and its data
make test            # unit tests of the Spark job
```

## See it work

```bash
# The raw log: one partition per group of wikis, three replicas each
kubectl -n wikistream-ns exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic wikimedia-recentchange

# The ledger: the latest edits of English Wikipedia during the current hour
kubectl -n wikistream-ns exec cassandra-0 -- cqlsh -e "
  SELECT event_time, title, username, user_kind, length_delta
  FROM wikistream.wikimedia_events
  WHERE wiki = 'enwiki' AND event_hour = '$(date -u +%Y-%m-%dT%H):00:00Z' LIMIT 10;"

# The search index: edits of the last minute located within 500 km of Paris
curl -s localhost:9200/wikimedia-events-*/_search -H 'Content-Type: application/json' -d '{
  "size": 5, "_source": ["title", "wiki", "user", "geo.location"],
  "query": {"bool": {"filter": [
    {"geo_distance": {"distance": "500km", "geo.location": {"lat": 48.85, "lon": 2.35}}}]}}}'
```

## Prove it is robust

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
docs/             Specification, roadmap, architecture, screenshots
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

- [docs/description.md](docs/description.md) — specification and technical architecture
- [docs/phases.md](docs/phases.md) — roadmap and status
- [docs/architecture.md](docs/architecture.md) — design decisions and measured results

## Authors

Ahmed Rebai and Omar Zouari — NoSQL databases course project, 2026–2027.
