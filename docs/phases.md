# Roadmap

The project was built in five phases, each tested and validated before the next one started. Every task names the command or the file that delivers it.

> Status: **all five phases are complete and verified.**

## Phase 1: Kubernetes infrastructure

**Goal:** a working local Kubernetes cluster, ready to host databases and created entirely from code.

- [x] Declare the cluster: 1 control-plane node and 3 workers, one per zone — [infra/k3d/cluster.yaml](../infra/k3d/cluster.yaml).
- [x] Check the machine before creating the cluster (kernel limits, memory, disk, ports) — [infra/preflight.sh](../infra/preflight.sh).
- [x] Create the cluster and its dedicated namespace `wikistream-ns` — `make cluster-up`, then `make stores`.

## Phase 2: NoSQL stores and Kafka

**Goal:** deploy the databases and the message log as StatefulSets — `make stores`, layer [k8s/stores](../k8s/stores).

- [x] Deploy Kafka in KRaft mode with 3 brokers (replication factor 3, `min.insync.replicas=2`), without ZooKeeper.
- [x] Deploy Apache Cassandra as a rack-aware StatefulSet of 3 nodes.
- [x] Deploy Elasticsearch as a StatefulSet of 3 nodes with shard allocation awareness, and Kibana.
- [x] Spread each store over the zones, one replica each, and limit voluntary disruptions (`PodDisruptionBudget`).

## Phase 3: NoSQL modelling and ingestion

**Goal:** create the tables and indices, and start capturing data — `make bootstrap`, layer [k8s/bootstrap](../k8s/bootstrap).

- [x] Create the Kafka topic `wikimedia-recentchange` (6 partitions, 3 replicas).
- [x] Create the Cassandra keyspace and tables (RF 3) from a query-driven model: `wikimedia_events`, `events_by_user`, `events_by_page` — [schema.cql](../k8s/bootstrap/cassandra/schema.cql).
- [x] Install the Elasticsearch index template with a `geo_point` field and a 7-day retention — [index-template.json](../k8s/bootstrap/elasticsearch/index-template.json).
- [x] Containerise and start the producer that sends EventStreams events to the Kafka topic — [apps/producer](../apps/producer).

## Phase 4: Stream processing (Spark Structured Streaming)

**Goal:** connect the streams. Spark reads Kafka, transforms the data, and writes to Cassandra and Elasticsearch — `make images pipeline`, [apps/spark](../apps/spark) and layer [k8s/pipeline](../k8s/pipeline).

- [x] Write the PySpark job: two independent streaming queries, one per destination.
- [x] Add the transformations: cleaning, kind of contributor, project and language, exclusion of minor edits from the search index, geolocation of the edited article (Wikimedia no longer publishes IP addresses).
- [x] Configure the Spark–Cassandra and Spark–Elasticsearch connectors as idempotent sinks, for exactly-once delivery.
- [x] Deploy Spark natively on Kubernetes: a driver with persistent checkpoints, executors created on demand (1 to 3).
- [x] Test the transformations — `make test` (30 unit tests).

## Phase 5: Visualisation and resilience tests

**Goal:** build the final dashboard and prove that the system is robust.

- [x] Configure the Kibana data view — imported by `make bootstrap`.
- [x] Create the map, the bots-versus-humans chart and the word cloud, plus indicators, a timeline and the end-to-end latency — [dashboard.ndjson](../k8s/bootstrap/kibana/dashboard.ndjson).
- [x] Crash tests: kill a Cassandra pod, a Kafka pod, an Elasticsearch pod, the Spark driver or the producer while the stream is flowing — `make chaos FAILURE=cassandra` (or `kafka`, `elasticsearch`, `spark`, `producer`).
- [x] Zone crash test: power off a whole worker node, that is one replica of each store at the same time — `make chaos FAILURE=zone`.
- [x] Prove that no event is lost or duplicated: Kafka / Cassandra / Elasticsearch reconciliation audit — `make reconcile`.

The measured results are in [architecture.md](architecture.md#6-resilience-measured-results).
