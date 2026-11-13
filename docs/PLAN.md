# Implementation Plan: WikiStream Analytics

## Phase 1: Infrastructure Setup (K8s)
- [x] Create Namespace `wikistream-ns`.
- [x] Ensure local Kubernetes (via Docker Desktop) is active.
- [x] Install required Helm repositories (Bitnami); the repository is configured locally.

## Phase 2: Services Deployment
- [x] Deploy Kafka as a single-broker KRaft StatefulSet for the 16 GB local machine.
- [x] Deploy Cassandra (StatefulSet, 3 nodes).
- [x] Deploy Elasticsearch (3 nodes) and Kibana.

## Phase 3: Ingestion Logic
- [x] Define and apply the CQL schema for Cassandra (`wikimedia_events`, RF=3).
- [x] Define and apply the Elasticsearch mapping, including `geo_point`.
- [x] Implement and start `producer.py` for Wikimedia API ingestion to Kafka.

---
**Local profile:** Cassandra and Elasticsearch use reduced JVM heaps to fit the available Docker Desktop allocation. This profile supports the Phase 1–3 demo; Kafka is a single broker and the stack is not production HA.
