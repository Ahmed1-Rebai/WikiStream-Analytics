# Feuille de Route : WikiStream Analytics
**Comment utiliser ce document :** Ce fichier divise la construction du projet en 5 phases strictes. On ne passe jamais à la phase suivante tant que la précédente n'est pas testée et validée. Chaque tâche cochée indique la commande ou le fichier qui la réalise.

> État sur la branche `linux` : **les cinq phases sont terminées et vérifiées.** La branche `windows` (profil réduit Docker Desktop) couvre les phases 1 à 3.

---

## Phase 1 : Préparation de l'Infrastructure K8s
**Objectif :** Avoir un cluster Kubernetes local fonctionnel, prêt à recevoir des bases de données, entièrement créé par le code.
**Tâches :**
1. [x] Décrire le cluster de façon déclarative : 1 nœud de contrôle + 3 nœuds de travail, un par zone — [infra/k3d/cluster.yaml](../infra/k3d/cluster.yaml).
2. [x] Vérifier le poste avant de créer le cluster (limites noyau, mémoire, disque, ports) — [infra/preflight.sh](../infra/preflight.sh).
3. [x] Créer le cluster et le *Namespace* dédié `wikistream-ns` — `make cluster-up`.

---

## Phase 2 : Déploiement du Cluster NoSQL et Kafka
**Objectif :** Déployer les bases de données (StatefulSets) et le broker de messages — `make stores`, couche [k8s/stores](../k8s/stores).
**Tâches :**
1. [x] Déployer Kafka en KRaft à 3 brokers (facteur de réplication 3, `min.insync.replicas=2`), sans ZooKeeper.
2. [x] Déployer Apache Cassandra en StatefulSet de 3 nœuds, conscient des racks.
3. [x] Déployer Elasticsearch en StatefulSet de 3 nœuds avec *shard allocation awareness*, et Kibana.
4. [x] Répartir chaque base à raison d'un réplica par zone et limiter les interruptions volontaires (`PodDisruptionBudget`).

---

## Phase 3 : Modélisation NoSQL et Script d'Ingestion (Kafka Producer)
**Objectif :** Créer les tables/index et commencer à capter la donnée — `make bootstrap`, couche [k8s/bootstrap](../k8s/bootstrap).
**Tâches :**
1. [x] Créer le topic Kafka `wikimedia-recentchange` (6 partitions, 3 réplicas).
2. [x] Créer le Keyspace et les tables Cassandra (RF=3) selon un modèle guidé par les requêtes : `wikimedia_events`, `events_by_user`, `events_by_page` — [schema.cql](../k8s/bootstrap/cassandra/schema.cql).
3. [x] Appliquer le modèle d'index Elasticsearch avec un champ `geo_point` et une rétention de 7 jours — [index-template.json](../k8s/bootstrap/elasticsearch/index-template.json).
4. [x] Conteneuriser et démarrer le producteur qui envoie les événements EventStreams au topic Kafka — [apps/producer](../apps/producer).

---

## Phase 4 : Stream Processing (Spark Structured Streaming)
**Objectif :** Connecter les flux. Spark lit Kafka, transforme la donnée, et écrit dans Cassandra et Elastic — `make images pipeline`, [apps/spark](../apps/spark) et couche [k8s/pipeline](../k8s/pipeline).
**Tâches :**
1. [x] Coder le job PySpark : deux requêtes de streaming indépendantes, une par destination.
2. [x] Ajouter la logique de transformation : nettoyage, type de contributeur, projet et langue, exclusion des modifications mineures de l'index de recherche, géolocalisation de l'article modifié (les adresses IP n'étant plus publiées par Wikimedia).
3. [x] Configurer les connecteurs Spark-Cassandra et Spark-Elasticsearch (Sinks), idempotents pour garantir l'*exactly-once*.
4. [x] Déployer Spark nativement sur Kubernetes : driver avec checkpoints persistants, exécuteurs créés à la demande (1 à 3).
5. [x] Tester les transformations — `make test` (30 tests unitaires).

---

## Phase 5 : Visualisation (Kibana) et Tests de Résilience
**Objectif :** Créer le Dashboard final et prouver que le système est robuste.
**Tâches :**
1. [x] Configurer la Data View (Index Pattern) dans Kibana — importée par `make bootstrap`.
2. [x] Créer la carte géographique, le camembert (bots vs humains) et le nuage de mots, complétés par des indicateurs, une chronologie et la latence de bout en bout — [dashboard.ndjson](../k8s/bootstrap/kibana/dashboard.ndjson).
3. [x] *Crash Test :* tuer un pod Cassandra, un pod Kafka, un pod Elasticsearch, le driver Spark ou le producteur pendant que le flux tourne — `make chaos FAILURE=cassandra` (ou `kafka`, `elasticsearch`, `spark`, `producer`).
4. [x] *Crash Test de zone :* éteindre un nœud de travail entier, soit un réplica de chaque base en même temps — `make chaos FAILURE=zone`.
5. [x] Prouver qu'aucun événement n'est perdu ni dupliqué : audit de réconciliation Kafka / Cassandra / Elasticsearch — `make reconcile`.

Les résultats mesurés figurent dans [architecture.md](architecture.md#6-résilience--résultats-mesurés).
