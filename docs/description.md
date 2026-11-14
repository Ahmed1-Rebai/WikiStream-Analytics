# Cahier des Charges et Architecture Technique

**Titre du Projet :** WikiStream Analytics : Pipeline Kappa et Architecture NoSQL Distribuée pour l'Analyse des Flux Wikimedia.
**Domaine :** Data Engineering, Systèmes Distribués, Bases de Données NoSQL, DevOps / Cloud Native.

> Ce document décrit le **profil Linux** (branche `linux`) : la plateforme complète, dont le cluster lui-même est créé par le code. Le profil réduit pour Docker Desktop sur un PC Windows de 16 Go est décrit dans la branche `windows`.

## 1. Contexte et Problématique
À l'ère du Big Data, les organisations font face au défi des "3 V" (Volume, Vélocité, Variété). Les architectures relationnelles classiques atteignent leurs limites lorsqu'il s'agit d'ingérer, de stocker et d'analyser des flux de données non structurées en temps réel.
Le projet **WikiStream Analytics** répond à la problématique suivante : *Comment concevoir un système distribué hautement disponible, capable d'ingérer un flux mondial continu et imprévisible de données JSON, tout en permettant une historisation massive et une recherche spatio-temporelle avec une latence quasi nulle ?*

## 2. Description Générale
Le projet consiste à concevoir et orchestrer une plateforme d'observabilité en temps réel basée sur le modèle d'**Architecture Kappa**. Le système capte chaque modification apportée à Wikipédia dans le monde (via l'API Wikimedia EventStreams), l'enrichit, et la distribue vers un stockage polyglotte NoSQL (Cassandra et Elasticsearch). L'aboutissement est un tableau de bord dynamique Kibana monitorant les tendances et la géolocalisation des articles modifiés, environ cinq secondes après chaque modification.

## 3. Le Pipeline de Données (Data Pipeline)
1. **Ingestion Temps Réel :** Un service Python, déployé dans le cluster, écoute l'API Wikimedia EventStreams et publie chaque événement JSON, octet pour octet, dans **Apache Kafka**. Le producteur est idempotent et ne perd jamais sa position : après une coupure ou un redémarrage, il demande à Wikimedia de rejouer le flux depuis le dernier événement présent dans Kafka.
2. **Stream Processing :** **Apache Spark (Structured Streaming)** consomme le flux Kafka, nettoie les données et en extrait les métadonnées : horodatage de l'événement, type de contributeur (bot, anonyme, compte temporaire, compte enregistré), projet et langue, taille de la modification, géolocalisation.
3. **Stockage Polyglotte NoSQL (Data Sink) :** deux requêtes de streaming indépendantes écrivent dans :
   * **Apache Cassandra (Wide-Column) :** Registre historique immuable de tous les événements. Ingestion rapide (Write-Heavy) et haute disponibilité.
   * **Elasticsearch (Document) :** Vue analytique (les modifications mineures en sont exclues), moteur d'indexation pour la recherche textuelle et spatiale (Read-Heavy).
4. **Observabilité :** **Kibana** affiche un tableau de bord dynamique, versionné dans Git et importé automatiquement.

### Géolocalisation : une adaptation à la réalité des données
Le projet prévoyait de géolocaliser les contributeurs à partir de leur adresse IP. Ce n'est plus possible : Wikimedia a remplacé l'adresse IP des contributeurs non connectés par des **comptes temporaires** (`~2026-…`), précisément pour protéger leur vie privée. Sur un échantillon de 1 349 événements du flux réel, aucun ne contenait d'adresse IP.

Le pipeline géolocalise donc le **sujet de la modification** : les articles consacrés à un lieu portent des coordonnées, fournies par l'API MediaWiki (`prop=coordinates`). La carte du tableau de bord répond ainsi à la question « quels endroits du monde sont en train d'être édités ? ». Cette API étant limitée en débit (10 requêtes par minute pour un client non identifié, 200 pour un client dont le `User-Agent` porte un contact), les appels sont centralisés sur le driver Spark, derrière un limiteur de débit et un cache ; un échec de l'API ne fait jamais échouer un micro-batch.

## 4. Orchestration et Dimensionnement (Kubernetes)
L'ensemble de l'infrastructure est défini par le code (IaC) et orchestré sur **Kubernetes (K8s)** : topologie du cluster décrite dans un fichier k3d, ressources Kubernetes décrites avec Kustomize en trois couches (stockages, modèle de données, pipeline), le tout piloté par un `Makefile`. Une seule commande, `make up`, construit la plateforme à partir de rien.

### 4.1. Topologie du cluster
Le cluster k3d (k3s dans Docker) compte **quatre nœuds** : un nœud de contrôle et trois nœuds de travail, chacun représentant une **zone de disponibilité** (`zone-a`, `zone-b`, `zone-c`).

| Nœud | Rôle | Charge |
|---|---|---|
| `server-0` | plan de contrôle, `tier=platform` | Kibana, driver Spark, producteur |
| `agent-0` | `tier=data`, `zone-a` | 1 broker Kafka, 1 nœud Cassandra, 1 nœud Elasticsearch |
| `agent-1` | `tier=data`, `zone-b` | idem |
| `agent-2` | `tier=data`, `zone-c` | idem |

Les exécuteurs Spark sont placés librement par l'ordonnanceur.

### 4.2. Allocation des ressources (poste Linux, 46 Go de RAM)

| Composant | Réplicas | Heap JVM | Demande mémoire | Limite mémoire |
|---|---|---|---|---|
| Kafka (KRaft, broker + contrôleur) | 3 | 768 Mio | 1 Gio | 1,5 Gio |
| Cassandra | 3 | 1 Gio | 1,5 Gio | 2,5 Gio |
| Elasticsearch | 3 | 1 Gio | 1,5 Gio | 2,5 Gio |
| Kibana | 1 | — | 768 Mio | 1,5 Gio |
| Driver Spark | 1 | 1 Gio | 1,5 Gio | 3 Gio |
| Exécuteurs Spark | 1 à 3 | 1 Gio (+ 512 Mio) | 1,5 Gio | 1,5 Gio |
| Producteur | 1 | — | 96 Mio | 256 Mio |

Soit environ 16 Gio demandés au repos, pour 13 à 14 Gio réellement utilisés. Chaque base dispose d'un volume persistant de 10 Gio par nœud.

### 4.3. Résilience et Élasticité
* **Réplication :** facteur de réplication 3 partout — topic Kafka (`min.insync.replicas=2`), keyspace Cassandra (`NetworkTopologyStrategy`), index Elasticsearch (1 réplica par shard, sur 3 nœuds).
* **Répartition par zone :** chaque base place exactement un réplica par zone (`topologySpreadConstraints`) et connaît sa zone (`broker.rack` pour Kafka, rack Cassandra, *shard allocation awareness* pour Elasticsearch). La perte d'une zone entière laisse un quorum partout.
* **Auto-rétablissement :** StatefulSets, sondes de disponibilité, `PodDisruptionBudget` ; le driver Spark reprend depuis ses checkpoints.
* **Auto-scaling Spark :** allocation dynamique de 1 à 3 exécuteurs, créés à la demande par le driver via l'API Kubernetes.
* **Limite assumée :** les quatre nœuds sont des conteneurs sur une seule machine physique. Les zones sont donc simulées : elles démontrent le comportement du système face à la perte d'un nœud, pas une protection contre la panne de la machine hôte.

## 5. Objectifs Techniques Validés
* **Théorème CAP :** Démonstration des compromis — Cassandra (AP, cohérence réglable, écritures en `LOCAL_QUORUM`) et Elasticsearch (CP, quorum de nœuds maîtres).
* **Modélisation NoSQL :** *Query-Driven Modeling* dans Cassandra — une table par motif d'accès (par wiki et par heure, par contributeur, par page).
* **Streaming :** *Exactly-Once* de bout en bout — producteur idempotent, offsets Kafka checkpointés, sinks idempotents — vérifié par un audit de réconciliation source/destinations.
* **DevOps :** Gestion de l'état (StatefulSets), cluster et provisionnement entièrement automatisés, tests de résilience scriptés.

Les choix de conception et les résultats mesurés sont détaillés dans [architecture.md](architecture.md).
