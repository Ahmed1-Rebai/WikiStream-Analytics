# Implementation Plan: WikiStream Analytics

Status of the `linux` branch. Details and commands for each task are in
[phases.md](phases.md).

## Phase 1: Infrastructure Setup (K8s)
- [x] Declare the cluster as code: k3d, 1 control-plane node + 3 zoned workers.
- [x] Preflight checks and one-command creation (`make cluster-up`).
- [x] Create Namespace `wikistream-ns`.

## Phase 2: Services Deployment
- [x] Deploy Kafka as a 3-broker KRaft StatefulSet (replication factor 3).
- [x] Deploy Cassandra (StatefulSet, 3 rack-aware nodes).
- [x] Deploy Elasticsearch (3 zone-aware nodes) and Kibana.

## Phase 3: Ingestion Logic
- [x] Define and apply the CQL schema for Cassandra (three query tables, RF=3).
- [x] Define and apply the Elasticsearch index template, including `geo_point`.
- [x] Containerise and run the Wikimedia-to-Kafka producer in the cluster.

## Phase 4: Stream Processing
- [x] Spark Structured Streaming job: parse, enrich, geolocate.
- [x] Idempotent Cassandra and Elasticsearch sinks (exactly-once end to end).
- [x] Kubernetes-native Spark: persistent checkpoints, 1 to 3 executors.

## Phase 5: Visualisation and Resilience
- [x] Kibana dashboard provisioned from Git (map, bots vs humans, word cloud).
- [x] Scripted crash tests: Cassandra, Kafka, Elasticsearch, Spark, producer, whole zone.
- [x] Exactly-once audit: Kafka vs Cassandra vs Elasticsearch.

---
**Linux profile:** full-size stores (3 replicas each, one per zone) on a k3d
cluster created from code. The zones are simulated on one physical machine:
they demonstrate node-failure behaviour, not protection against host failure.
