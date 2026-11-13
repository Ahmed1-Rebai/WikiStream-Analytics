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

NODES := server-0 agent-0 agent-1 agent-2

##@ General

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
