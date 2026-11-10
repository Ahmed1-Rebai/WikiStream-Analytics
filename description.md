# Cahier des Charges et Architecture Technique

**Titre du Projet :** WikiStream Analytics : Pipeline Kappa et Architecture NoSQL Distribuée pour l'Analyse des Flux Wikimedia.
**Domaine :** Data Engineering, Systèmes Distribués, Bases de Données NoSQL, DevOps / Cloud Native.

## 1. Contexte et Problématique
À l'ère du Big Data, les organisations font face au défi des "3 V" (Volume, Vélocité, Variété). Les architectures relationnelles classiques atteignent leurs limites lorsqu'il s'agit d'ingérer, de stocker et d'analyser des flux de données non structurées en temps réel.
Le projet **WikiStream Analytics** répond à la problématique suivante : *Comment concevoir un système distribué hautement disponible, capable d'ingérer un flux mondial continu et imprévisible de données JSON, tout en permettant une historisation massive et une recherche spatio-temporelle avec une latence quasi nulle ?*

## 2. Description Générale
Le projet consiste à concevoir et orchestrer une plateforme d'observabilité en temps réel basée sur le modèle d'**Architecture Kappa**. Le système capte chaque modification apportée à Wikipédia dans le monde (via l'API Wikimedia EventStreams), l'enrichit, et la distribue vers un stockage polyglotte NoSQL (Cassandra et Elasticsearch). L'aboutissement est un tableau de bord dynamique Kibana monitorant les tendances et la géolocalisation des contributeurs à la seconde près.

## 3. Le Pipeline de Données (Data Pipeline)
1. **Ingestion Temps Réel :** Un script Python écoute l'API Wikimedia et publie chaque événement JSON dans **Apache Kafka**.
2. **Stream Processing :** **Apache Spark (Structured Streaming)** consomme le flux Kafka, nettoie les données et extrait les métadonnées (IP, géolocalisation, statut bot/humain).
3. **Stockage Polyglotte NoSQL (Data Sink) :** Spark écrit simultanément dans :
   * **Apache Cassandra (Wide-Column) :** Registre historique immuable. Ingestion rapide (Write-Heavy) et haute disponibilité.
   * **Elasticsearch (Document) :** Moteur d'indexation pour la recherche textuelle et spatiale (Read-Heavy).
4. **Observabilité :** **Kibana** affiche des tableaux de bord dynamiques interactifs.

## 4. Orchestration et Dimensionnement (Kubernetes)
L'ensemble de l'infrastructure est défini par le code (IaC avec Helm/Kustomize) et orchestré sur **Kubernetes (K8s)**.

### 4.1. Spécifications Matérielles et Allocation (Environnement Local)
Le cluster est dimensionné pour fonctionner sur une machine physique robuste tournant sous **Linux Mint** (CPU : AMD Ryzen 5, RAM : 48 Go DDR5, Stockage : 1.5 To NVMe).
Pour garantir la stabilité, la mémoire (JVM Heap) est strictement limitée via les manifestes K8s :
* **Kubernetes (k3d/Minikube) :** ~4 Go
* **Cassandra (3 Pods StatefulSet) :** ~6 Go total (Limité à 1Go de Heap par Pod)
* **Elasticsearch (3 Pods : 1 Master, 2 Data) :** ~7.5 Go total (Limité à 1.5Go de Heap par Pod)
* **Kafka + Zookeeper (2 Pods) :** ~2 Go total
* **Spark (3 Pods : 1 Master, 2 Workers) :** ~5 Go total
* **Kibana (1 Pod) :** ~1 Go
* **Total Estimé :** 14 Pods critiques consommant environ **26 à 28 Go de RAM**, laissant ~20 Go libres pour l'OS et l'IDE.

### 4.2. Résilience et Élasticité
* **Tolérance aux pannes :** Utilisation de *Pod Anti-Affinity* et d'un Replication Factor de 3 pour Cassandra et Elastic.
* **Auto-scaling :** Le Horizontal Pod Autoscaler (HPA) adaptera le nombre de Workers Spark en cas de pic d'éditions sur Wikipédia.

## 5. Objectifs Techniques Validés
* **Théorème CAP :** Démonstration des compromis (Cassandra pour AP, Elasticsearch pour CP).
* **Modélisation NoSQL :** Query-Driven Modeling dans Cassandra.
* **Streaming :** *Exactly-Once Delivery* avec Kafka et Spark.
* **DevOps :** Gestion de l'état (StatefulSets) et provisionnement automatisé.