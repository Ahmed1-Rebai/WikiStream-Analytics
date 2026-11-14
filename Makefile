# WikiStream Analytics — single entry point for the Linux profile.
# Run `make help` for the list of targets.

SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

CLUSTER   ?= wikistream
NAMESPACE ?= wikistream-ns
K3D_CONFIG := infra/k3d/cluster.yaml
K3S_IMAGE  := $(shell awk '$$1 == "image:" {print $$2}' $(K3D_CONFIG))

# Where the cluster keeps its state (datastore, images, persistent volumes).
export WIKISTREAM_STATE_DIR ?= $(CURDIR)/.state

# Always address the cluster explicitly: never act on whatever context
# happens to be current in the user's kubeconfig.
KUBECTL := kubectl --context k3d-$(CLUSTER)
KNS     := $(KUBECTL) --namespace $(NAMESPACE)

# The image version is set once, in the pipeline kustomization.
VERSION        := $(shell awk '$$1 == "newTag:" {print $$2; exit}' k8s/pipeline/kustomization.yaml)
PRODUCER_IMAGE := wikistream/producer:$(VERSION)
SPARK_IMAGE    := wikistream/spark:$(VERSION)

NODES := server-0 agent-0 agent-1 agent-2

##@ General

.PHONY: up
up: cluster-up preload stores bootstrap images pipeline status urls ## Build everything, from nothing to a running pipeline

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"} \
		/^##@/ {printf "\n\033[1m%s\033[0m\n", substr($$0, 5)} \
		/^[a-zA-Z_-]+:.*##/ {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

##@ Cluster (infrastructure as code)

.PHONY: preflight
preflight: ## Check that this machine can host the cluster
	@infra/preflight.sh

.PHONY: cluster-up
cluster-up: preflight ## Create the k3d cluster from infra/k3d/cluster.yaml (idempotent)
	@if k3d cluster list $(CLUSTER) >/dev/null 2>&1; then \
		echo "Cluster '$(CLUSTER)' already exists; making sure it is started."; \
		k3d cluster start $(CLUSTER); \
	else \
		for node in $(NODES); do mkdir -p "$(WIKISTREAM_STATE_DIR)/$$node"/{k3s,kubelet}; done; \
		k3d cluster create --config $(K3D_CONFIG); \
	fi
	@$(KUBECTL) wait node --all --for=condition=Ready --timeout=180s
	@$(MAKE) --no-print-directory cluster-status

.PHONY: cluster-status
cluster-status: ## Show nodes with their tier and zone
	@$(KUBECTL) get nodes -L wikistream.io/tier -L topology.kubernetes.io/zone

.PHONY: cluster-stop
cluster-stop: ## Stop the cluster, keeping all of its state
	k3d cluster stop $(CLUSTER)

.PHONY: cluster-start
cluster-start: ## Start a stopped cluster
	k3d cluster start $(CLUSTER)
	@$(KUBECTL) wait node --all --for=condition=Ready --timeout=180s

.PHONY: cluster-down
cluster-down: ## Delete the cluster and all of its state (destructive)
	k3d cluster delete $(CLUSTER)
	@# Node state is written by root inside the node containers; remove it the same way.
	@if [ -d "$(WIKISTREAM_STATE_DIR)" ]; then \
		docker run --rm -v "$(WIKISTREAM_STATE_DIR)":/state --entrypoint /bin/sh $(K3S_IMAGE) \
			-c 'rm -rf /state/server-0 /state/agent-0 /state/agent-1 /state/agent-2'; \
		rmdir "$(WIKISTREAM_STATE_DIR)" 2>/dev/null || true; \
	fi
	@echo "Cluster '$(CLUSTER)' and its state are gone."

##@ Platform (stores -> data model -> pipeline)

.PHONY: preload
preload: ## Pull upstream images once on the host and load them into every node
	@images="$$(for layer in stores bootstrap; do kubectl kustomize k8s/$$layer; done | awk '$$1 == "image:" {print $$2}' | sort -u)"; \
	for image in $$images; do \
		docker image inspect "$$image" >/dev/null 2>&1 || docker pull "$$image"; \
	done; \
	k3d image import $$images --cluster $(CLUSTER)

.PHONY: stores
stores: ## Deploy Kafka, Cassandra, Elasticsearch and Kibana, then wait for them
	$(KUBECTL) apply -k k8s/stores
	$(KNS) rollout status statefulset/kafka --timeout=30m
	$(KNS) rollout status statefulset/cassandra --timeout=30m
	$(KNS) rollout status statefulset/elasticsearch --timeout=30m
	$(KNS) rollout status deployment/kibana --timeout=30m

.PHONY: bootstrap
bootstrap: ## Create the Kafka topic, Cassandra schema, Elasticsearch template and Kibana dashboard
	@# Jobs are immutable: replace the previous run instead of patching it.
	$(KNS) delete job --selector app.kubernetes.io/component=bootstrap --ignore-not-found
	$(KUBECTL) apply -k k8s/bootstrap
	$(KNS) wait job --selector app.kubernetes.io/component=bootstrap --for=condition=complete --timeout=10m

.PHONY: images
images: ## Build the producer and Spark images and load them into the cluster
	docker build --tag $(PRODUCER_IMAGE) apps/producer
	docker build --target runtime --tag $(SPARK_IMAGE) apps/spark
	k3d image import $(PRODUCER_IMAGE) $(SPARK_IMAGE) --cluster $(CLUSTER)

.PHONY: pipeline
pipeline: ## Deploy the producer and the Spark streaming job, then wait for them
	$(KUBECTL) apply -k k8s/pipeline
	$(KNS) rollout status deployment/producer --timeout=5m
	$(KNS) rollout status statefulset/spark-driver --timeout=10m

.PHONY: pipeline-restart
pipeline-restart: ## Restart the pipeline (e.g. after `make images` rebuilt the same version)
	$(KNS) rollout restart deployment/producer statefulset/spark-driver
	$(KNS) rollout status deployment/producer --timeout=5m
	$(KNS) rollout status statefulset/spark-driver --timeout=10m

##@ Operate

.PHONY: status
status: ## Show the pods and where they run
	@$(KNS) get pods -o wide

.PHONY: urls
urls: ## Print the addresses of the user interfaces
	@echo "Kibana dashboard   http://localhost:5601"
	@echo "Spark UI           http://localhost:4040"
	@echo "Elasticsearch      http://localhost:9200"

.PHONY: reconcile
reconcile: ## Audit one closed minute: Kafka vs Cassandra vs Elasticsearch (exactly-once)
	scripts/reconcile.sh $(MINUTE)

.PHONY: chaos
chaos: ## Resilience test, e.g. `make chaos FAILURE=cassandra` (kafka, elasticsearch, spark, producer, zone)
	scripts/chaos.sh $(FAILURE)

.PHONY: dashboard-export
dashboard-export: ## Save the dashboard edited in Kibana back into the repository
	scripts/export-dashboard.sh

.PHONY: test
test: ## Run the Spark job's unit tests (inside the Spark image)
	docker build --target test --tag wikistream/spark-test:$(VERSION) apps/spark
