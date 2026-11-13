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
Le poste disponible dispose de **16 Go de RAM**. Docker Desktop expose un cluster Kubernetes local à un seul nœud avec environ **7,5 Gio de mémoire allocatable**. Les manifests de démonstration sont donc réglés ainsi :
* **Cassandra (3 pods StatefulSet) :** heap de 384 Mio par pod, demande de 512 Mio et limite de 1 Gio par pod.
* **Elasticsearch (3 pods StatefulSet) :** heap de 384 Mio par pod, demande de 768 Mio et limite de 1 Gio par pod.
* **Kafka (1 pod KRaft) :** broker unique, heap de 256 Mio et limite de 512 Mio; aucun pod ZooKeeper.
* **Kibana (1 pod) :** demande de 256 Mio et limite de 768 Mio.
* **Spark :** non déployé dans les phases 1–3; il faudra réduire ou réallouer les ressources avant d'ajouter les workers Spark sur ce cluster.

Ce profil à mémoire réduite convient à une démonstration et à un débit modeste. Les trois pods Cassandra et Elasticsearch partagent le même nœud physique : cela montre l'auto-rétablissement des pods, mais ne fournit pas de tolérance à la panne du nœud.

### 4.2. Résilience et Élasticité
* **Réplication :** Cassandra utilise un replication factor de 3; Elasticsearch fonctionne avec trois nœuds.
* **Limite du cluster local :** les pods partagent un seul nœud et aucun anti-affinity ne peut les répartir sur plusieurs machines; une panne de nœud arrête toute la plateforme.
* **Auto-scaling Spark :** à configurer lors de la phase 4, après ajustement du budget mémoire disponible.

## 5. Objectifs Techniques Validés
* **Théorème CAP :** Démonstration des compromis (Cassandra pour AP, Elasticsearch pour CP).
* **Modélisation NoSQL :** Query-Driven Modeling dans Cassandra.
* **Streaming :** *Exactly-Once Delivery* avec Kafka et Spark.
* **DevOps :** Gestion de l'état (StatefulSets) et provisionnement automatisé.
