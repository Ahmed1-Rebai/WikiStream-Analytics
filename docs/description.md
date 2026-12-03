# Specification and Technical Architecture

**Project:** WikiStream Analytics — a Kappa pipeline and distributed NoSQL architecture for analysing Wikimedia streams.
**Fields:** data engineering, distributed systems, NoSQL databases, DevOps / cloud native.

> This document describes the full platform, whose Kubernetes cluster is itself created from code. The reduced profile for Docker Desktop on a 16 GB Windows PC lives on the `windows` branch.

## 1. Context and problem statement

Big Data systems face the "3 Vs": volume, velocity and variety. Classic relational architectures reach their limits when semi-structured data must be ingested, stored and analysed as it arrives.

WikiStream Analytics answers one question: *how do you design a highly available distributed system that ingests a continuous, unpredictable, worldwide stream of JSON events, while keeping their history and offering search by text, time and place with near-zero latency?*

## 2. Overview

The platform observes Wikimedia in real time with a **Kappa architecture**. It captures every edit made to Wikipedia and its sister projects through the Wikimedia EventStreams API, enriches it, and distributes it to a polyglot NoSQL storage layer (Cassandra and Elasticsearch). The result is a Kibana dashboard showing activity trends and the location of the edited articles, about five seconds after each edit is made.

## 3. Data pipeline

1. **Real-time ingestion.** A Python service running in the cluster listens to Wikimedia EventStreams and publishes each JSON event, byte for byte, to **Apache Kafka**. The producer is idempotent and never loses its place: after a disconnection or a restart, it asks Wikimedia to replay the stream from the newest event already in Kafka.
2. **Stream processing.** **Apache Spark Structured Streaming** consumes the Kafka log, cleans the data and derives its metadata: event time, kind of contributor (bot, anonymous, temporary or registered account), project and language, size of the edit, location.
3. **Polyglot NoSQL storage.** Two independent streaming queries write to:
   * **Apache Cassandra (wide-column):** the immutable historical ledger of all events. Fast, write-heavy ingestion and high availability.
   * **Elasticsearch (document):** the analytical view, without minor edits. Read-heavy indexing engine for full-text and spatial search.
4. **Observability.** **Kibana** displays a live dashboard that is versioned in Git and imported automatically.

### Geolocation: adapting to the data

The project first planned to geolocate contributors from their IP address. That is no longer possible: Wikimedia has replaced the IP address of logged-out editors with **temporary accounts** (`~2026-…`), precisely to protect their privacy. In a sample of 1,349 events from the live stream, none contained an IP address.

The pipeline therefore geolocates the **subject of the edit**: articles about a place carry coordinates, served by the MediaWiki API (`prop=coordinates`). The dashboard map answers the question "which places in the world are being edited?". That API is rate-limited (10 requests per minute for unidentified clients, 200 for clients whose `User-Agent` carries a contact), so the calls are centralised on the Spark driver, behind a rate limiter and a cache. An API failure never fails a micro-batch.

## 4. Orchestration and sizing (Kubernetes)

The whole infrastructure is defined as code and orchestrated on **Kubernetes**: the cluster topology is described in a k3d file, the Kubernetes resources with Kustomize in three layers (stores, data model, pipeline), and everything is driven by a `Makefile`. One command, `make up`, builds the platform from nothing.

### 4.1. Cluster topology

The k3d cluster (k3s in Docker) has **four nodes**: one control-plane node and three workers, each standing for an **availability zone** (`zone-a`, `zone-b`, `zone-c`).

| Node | Role | Workload |
|---|---|---|
| `server-0` | control plane, `tier=platform` | Kibana, Spark driver, producer |
| `agent-0` | `tier=data`, `zone-a` | 1 Kafka broker, 1 Cassandra node, 1 Elasticsearch node |
| `agent-1` | `tier=data`, `zone-b` | same |
| `agent-2` | `tier=data`, `zone-c` | same |

Spark executors are placed freely by the scheduler.

### 4.2. Resource allocation (Linux workstation, 46 GB of RAM)

| Component | Replicas | JVM heap | Memory request | Memory limit |
|---|---|---|---|---|
| Kafka (KRaft, broker + controller) | 3 | 768 MiB | 1 GiB | 1.5 GiB |
| Cassandra | 3 | 1 GiB | 1.5 GiB | 2.5 GiB |
| Elasticsearch | 3 | 1 GiB | 1.5 GiB | 2.5 GiB |
| Kibana | 1 | — | 768 MiB | 1.5 GiB |
| Spark driver | 1 | 1 GiB | 1.5 GiB | 3 GiB |
| Spark executors | 1 to 3 | 1 GiB (+ 512 MiB) | 1.5 GiB | 1.5 GiB |
| Producer | 1 | — | 96 MiB | 256 MiB |

That is about 16 GiB requested at rest, for 13 to 14 GiB actually used. Each store has a 10 GiB persistent volume per node.

### 4.3. Resilience and elasticity

* **Replication:** three copies in Kafka (`min.insync.replicas=2`) and in Cassandra (`NetworkTopologyStrategy`, RF 3); two copies of each Elasticsearch shard (primary and replica), spread over three nodes.
* **Zone placement:** each store runs exactly one replica per zone (`topologySpreadConstraints`) and knows its zone (`broker.rack` in Kafka, rack in Cassandra, *shard allocation awareness* in Elasticsearch). Losing a whole zone leaves a quorum everywhere.
* **Self-healing:** StatefulSets, readiness probes, `PodDisruptionBudget`; the Spark driver resumes from its checkpoints.
* **Spark autoscaling:** dynamic allocation of 1 to 3 executors, created on demand by the driver through the Kubernetes API.
* **Known limit:** the four nodes are containers on one physical machine. The zones are therefore simulated: they demonstrate how the system behaves when a node is lost, not protection against the failure of the host.

## 5. Technical objectives achieved

* **CAP theorem:** the trade-offs are demonstrated — Cassandra (AP, tunable consistency, `LOCAL_QUORUM` writes) and Elasticsearch (CP, quorum of master nodes).
* **NoSQL modelling:** query-driven modelling in Cassandra — one table per access pattern (by wiki and hour, by contributor, by page).
* **Streaming:** end-to-end exactly-once — idempotent producer, checkpointed Kafka offsets, idempotent sinks — verified by an audit that reconciles source and destinations.
* **DevOps:** state management (StatefulSets), fully automated cluster and provisioning, scripted resilience tests.

Design decisions and measured results are detailed in [architecture.md](architecture.md).
