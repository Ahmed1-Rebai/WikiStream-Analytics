# Architecture and design decisions

This document explains *why* the platform is built this way, and what was measured. The *what* is in [description.md](description.md), the *how to* in the [README](../README.md).

## 1. Overview: a Kappa architecture

```mermaid
flowchart LR
    WM([Wikimedia EventStreams]) -- SSE --> P[Producer]
    P -- idempotent writes --> K[(Kafka · 3 brokers)]
    K --> Q1[Query: cassandra-ledger]
    K --> Q2[Query: elasticsearch-index]
    subgraph Spark Structured Streaming
      Q1
      Q2
    end
    Q1 -- LOCAL_QUORUM --> C[(Cassandra · 3 nodes)]
    Q2 -- document id = event id --> E[(Elasticsearch · 3 nodes)]
    API([MediaWiki API]) -. coordinates, rate-limited .-> Q2
    E --> KB[Kibana]
```

A Kappa architecture has **a single processing path**, the stream. There is no batch layer to maintain alongside it (Lambda architecture): the Kafka log is the source of truth and it is **replayable**. To recompute a view — a new field, a new index template — the job is restarted from the beginning of the log instead of writing a second pipeline.

What this means here:

- Kafka keeps the events **raw, byte for byte** (24 h). The producer transforms nothing; all the logic lives in Spark, so all the logic can be replayed.
- The two destinations are **views derived** from the same log, fed by two independent streaming queries (separate offsets and checkpoints). If Elasticsearch is unavailable, the Cassandra ledger keeps being fed, and vice versa.
- That independence had to be **built**: the two queries share the same executors, and writes to an unreachable store held them in connection timeouts, starving the other query. A *circuit breaker* therefore checks that Elasticsearch is available before each micro-batch and, if it is not, holds the micro-batch on the driver without launching any task. Each query is also supervised separately: if one fails, it alone is restarted from its checkpoint.

## 2. Polyglot persistence: each store in its role

| | Cassandra | Elasticsearch |
|---|---|---|
| Role | Ledger: everything Wikimedia emitted | Analytical view and search engine |
| Content | All valid events, raw payload included | Non-minor events, enriched (geolocation, latency) |
| Profile | Massive writes, reads by key | Rich reads: text, aggregations, geography |
| Model | Wide columns, one table per query | Documents, one index per day |
| CAP | **AP** — consistency tunable per query | **CP** — refuses writes without a quorum of masters |

### 2.1. Cassandra: a query-driven model

In Cassandra you do not model the data and then the queries: you start from the queries and write **one table per access pattern**, denormalised, so that each query reads a single partition. Spark therefore writes each event to three tables ([schema.cql](../k8s/bootstrap/cassandra/schema.cql)):

| Query | Table | Partition key | Order |
|---|---|---|---|
| What happened on wiki W during hour H? | `wikimedia_events` | `(wiki, event_hour)` | newest first |
| What did contributor U do on day D? | `events_by_user` | `(username, event_day)` | newest first |
| What is the history of page P? | `events_by_page` | `(wiki, title)` | newest first |

Notable choices:

- **Bounded partitions.** Wikidata and Commons receive several events per second. Partitioning by day would produce partitions of several hundred MB; the hourly bucket keeps them under 100 MB, the recommended threshold.
- **Primary key = idempotence.** The clustering key ends with `event_id`. Writing an event again overwrites the same row: this is what makes replays harmless (see §3).
- **Time series.** Time-window compaction (TWCS) and a 7-day TTL: expired SSTables are dropped as a whole, without expensive compaction. The retention is a deployment decision, aligned with Elasticsearch.
- **Topology.** `NetworkTopologyStrategy` with RF 3 and a rack-aware snitch: the three copies of each row are in three different zones.
- **No counters.** Aggregates (edits per wiki, per minute…) are computed by Elasticsearch at read time. A Cassandra counter is not idempotent: a replay would corrupt it.

### 2.2. Elasticsearch: one index per day

An index template ([index-template.json](../k8s/bootstrap/elasticsearch/index-template.json)) applies to `wikimedia-events-YYYY-MM-DD`: 3 primary shards, 1 replica, explicit mapping (`geo_point`, keywords, text). An ILM policy deletes indices older than 7 days: deleting a whole index is instantaneous, whereas deleting documents one by one fragments the segments. Allocation awareness guarantees that a primary shard and its replica are never in the same zone.

## 3. End-to-end exactly-once

"Exactly-once" does not mean that each message travels only once — that is impossible in the presence of failures — but that the **effect** of each event is applied exactly once. Three mechanisms form the chain:

| Hop | Risk | Mechanism |
|---|---|---|
| Wikimedia → Kafka | Stream disconnection, producer restart | Resume with `Last-Event-ID`; after a restart, replay from the timestamp of the newest event in Kafka. Idempotent Kafka producer (`acks=all`). |
| Kafka → Spark | Driver or executor failure in the middle of a micro-batch | Offsets recorded in a persistent checkpoint *before* processing: the interrupted micro-batch is replayed identically. |
| Spark → stores | The replay rewrites events that were already written | Idempotent sinks: primary key in Cassandra, document id = event id in Elasticsearch. |

In other words: *at-least-once* delivery + *idempotent* writes = *exactly-once* effect. The identifier, `meta.id`, is the UUID Wikimedia assigns to each event.

**This is not just a claim: it is verified.** [scripts/reconcile.sh](../scripts/reconcile.sh) compares, for one closed minute and per wiki, the number of distinct events in Kafka, of rows in Cassandra and of documents in Elasticsearch. The audit runs automatically after each scripted failure test (§6).

## 4. CAP theorem: what the platform demonstrates

During a network partition, a distributed system must choose between consistency (C) and availability (A).

**Cassandra — AP, with tunable consistency.** There is no master: every node accepts writes. The consistency level is chosen per query. The pipeline writes with `LOCAL_QUORUM` (2 replicas out of 3): one node can fail without interrupting writes or weakening quorum reads. With two nodes down, a write at `ONE` is still accepted — Cassandra prefers to stay available and reconcile later (*hinted handoff*, *read repair*).

**Elasticsearch — CP.** The cluster elects a master by majority of the eligible nodes (2 out of 3). Without a majority there is no master, and the cluster **refuses writes** rather than risk two diverging halves (*split-brain*). With a single node down, the majority remains and the service continues.

To reproduce as a demonstration, with the stream flowing:

```bash
# One node of each store down: everything continues (quorum everywhere)
make chaos FAILURE=zone

# Two Elasticsearch nodes down: no quorum, no master, no answer...
kubectl -n wikistream-ns scale statefulset/elasticsearch --replicas=1
curl -s -m 5 localhost:9200/_cluster/health
# ...while Cassandra keeps ingesting in real time
kubectl -n wikistream-ns exec cassandra-0 -- cqlsh -e "SELECT event_time, title FROM wikistream.wikimedia_events
  WHERE wiki = 'commonswiki' AND event_hour = '$(date -u +%Y-%m-%dT%H):00:00Z' LIMIT 3;"
# Quorum restored: Elasticsearch catches up, without loss (make reconcile)
kubectl -n wikistream-ns scale statefulset/elasticsearch --replicas=3
```

**Kafka** sides with consistency: with `min.insync.replicas=2` and `unclean.leader.election.enable=false`, a producer using `acks=all` is acknowledged only once at least two brokers hold the event, and an out-of-date replica can never become leader.

## 5. Kubernetes: state managed as code

- **Declarative cluster.** [infra/k3d/cluster.yaml](../infra/k3d/cluster.yaml) describes the nodes, their zones, the published ports and where the state lives. `make cluster-up` is idempotent; `make cluster-down` leaves nothing behind.
- **StatefulSets.** Stable network identity (`cassandra-0`, `kafka-1`…) and a persistent volume per replica: a recreated pod finds its name and its data again. Cassandra starts its nodes one at a time (consistent token allocation); Kafka and Elasticsearch start together, because their quorum requires a majority.
- **Zones.** Kubernetes copies the node's zone onto the pod; each store reads it through the downward API and uses it as its rack. `topologySpreadConstraints` enforces one replica per zone.
- **Three Kustomize layers**, applied in order: stores → data model (idempotent jobs) → pipeline. Generated ConfigMaps carry a hash of their content: changing a configuration automatically redeploys whatever depends on it.
- **Kubernetes-native Spark.** There is no standalone Spark cluster: the driver (a single-pod StatefulSet, so that there are never two) requests its executors from the Kubernetes API, with an RBAC role limited to its namespace. Dynamic allocation adjusts their number from 1 to 3 according to the load.
- **Crash-only principle.** The producer and the driver do not try to survive an unrecoverable error: they stop, Kubernetes restarts them, and they resume exactly where they were. One recovery path, exercised at every restart.

## 6. Resilience: measured results

Protocol of [scripts/chaos.sh](../scripts/chaos.sh), with the live stream flowing (30 to 40 events per second): healthy initial state → failure injection → every 5 seconds for 90 seconds, measure the **freshness** of each store (age of its newest event) → wait for recovery → *exactly-once* audit of the minute of the failure. The quorum-loss test is run by hand, with the commands of §4.

| Injected failure | Max. lag, Cassandra | Max. lag, Elasticsearch | Stream interrupted? | *Exactly-once* audit |
|---|---|---|---|---|
| *(baseline, no failure)* | 3 to 8 s | 3 to 8 s | — | passed |
| 1 Cassandra node killed | 8 s | 8 s | no | passed |
| 1 Kafka broker killed | 7 s | 8 s | no | passed |
| 1 Elasticsearch node killed | 10 s | 10 s | no | passed |
| Producer killed | 6 s | 8 s | no (stream replayed) | passed |
| Spark driver killed | 27 s | 31 s | ≈ 30 s, then catch-up | passed |
| Whole zone powered off (90 s) | 35 s | 57 s | ≈ 60 s to detect, then resumes **with the zone still off** | passed |
| Elasticsearch without quorum (2 of 3 nodes stopped, 125 s) | 6 s | suspended 125 s, then catch-up | Cassandra: no — Elasticsearch: yes (CP) | passed |

"Lag" is the age of the newest event in the store, that is the end-to-end latency seen from outside. Measured on 14 November 2026 on the cluster described in [description.md](description.md).

Reading the results:

- **Losing one node of a store** (Cassandra, Kafka, Elasticsearch): the stream is not interrupted. The quorum remains, the pod is recreated by its StatefulSet, finds its volume again and resynchronises.
- **Losing the producer or the Spark driver:** the producer restarts within seconds and has the Wikimedia stream replayed from the newest event in Kafka; the driver resumes from its checkpoints and catches up. No event is lost.
- **Losing a whole zone:** a Kafka broker, a Cassandra node and an Elasticsearch node disappear at the same time, without warning. Clients take about a minute to detect the failure and fail over, then the stream resumes while the zone is still off. A single-node deployment cannot demonstrate this scenario.
- **Elasticsearch without quorum:** a direct illustration of the CAP theorem. Elasticsearch stops answering rather than risk inconsistency; Cassandra, fed by an independent query, keeps ingesting in real time. Once the quorum is back, the Elasticsearch query resumes where it stopped.

In every case, the audit confirms Kafka = Cassandra = Elasticsearch.

## 7. Observed performance

| Measure | Value |
|---|---|
| Wikimedia stream throughput | 30 to 40 events/s |
| End-to-end latency (edit → indexing) | median ≈ 5 s, 95th percentile ≈ 8 s |
| Micro-batch duration | 1 to 4 s |
| Catch-up after a stop | up to 20,000 events per micro-batch |
| Geolocated articles | ≈ 4 per minute with the anonymous API quota (10 requests/min) |

Latency is dominated by the 5-second trigger of the micro-batches: that is a choice (grouping writes), not a limit.

## 8. Known limits

- **A single physical machine.** The zones are simulated by containers; a failure of the host stops everything.
- **No authentication or encryption.** Services are only published on the loopback interface. A real deployment would enable Elasticsearch security, Cassandra authentication and TLS/SASL on Kafka.
- **Partial geolocation.** It concerns the subject of the articles, not the contributors (whose IP address is no longer published), and depends on the MediaWiki API quota.
- **Short retention.** 24 h in Kafka, 7 days in the stores: suited to a workstation, to be extended for real historical storage.
