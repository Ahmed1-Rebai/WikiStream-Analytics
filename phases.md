# Feuille de Route : WikiStream Analytics
**Comment utiliser ce document :** Ce fichier divise la construction du projet en 5 phases strictes. Ne passe jamais à la phase suivante tant que la précédente n'est pas testée et validée. Tu peux copier-coller les "Prompts pour l'Agent IA" pour me demander de générer le code exact au moment voulu.

---

## Phase 1 : Préparation de l'Infrastructure K8s
**Objectif :** Avoir un cluster Kubernetes local fonctionnel sur Linux Mint, prêt à recevoir des bases de données.
**Tâches :**
1. Installer Docker et `k3d` (ou Minikube) sur Linux Mint.
2. Créer un cluster local avec suffisamment de ressources allouées.
3. Créer un *Namespace* dédié (ex: `wikistream-ns`).

---

## Phase 2 : Déploiement du Cluster NoSQL et Kafka
**Objectif :** Déployer les bases de données (StatefulSets) et le broker de messages.
**Tâches :**
1. Déployer Apache Kafka (via Helm Chart de Bitnami).
2. Déployer Apache Cassandra (3 nœuds, configuration des variables `MAX_HEAP_SIZE="1G"`).
3. Déployer Elasticsearch et Kibana (configuration `ES_JAVA_OPTS="-Xms1536m -Xmx1536m"`).

---

## Phase 3 : Modélisation NoSQL et Script d'Ingestion (Kafka Producer)
**Objectif :** Créer les tables/index et commencer à capter la donnée.
**Tâches :**
1. Rédiger le script CQL pour Cassandra (Création du Keyspace et de la table `wikimedia_events`).
2. Configurer l'index Elasticsearch (Mapping pour les champs textuels et `geo_point` pour la latitude/longitude).
3. Coder un script Python (`producer.py`) qui se connecte à l'API EventStreams et envoie les JSON dans le topic Kafka.

---

## Phase 4 : Stream Processing (Spark Structured Streaming)
**Objectif :** Connecter les flux. Spark lit Kafka, transforme la donnée, et écrit dans Cassandra et Elastic.
**Tâches :**
1. Coder le job PySpark.
2. Ajouter la logique de transformation (filtrer les modifications mineures, géolocaliser les IPs si possible).
3. Configurer les connecteurs Spark-Cassandra et Spark-Elasticsearch (Sinks).

---

## Phase 5 : Visualisation (Kibana) et Tests de Résilience
**Objectif :** Créer le Dashboard final et prouver que le système est robuste.
**Tâches :**
1. Configurer l'Data View (Index Pattern) dans Kibana.
2. Créer la carte géographique, les camemberts (bots vs humains) et le nuage de mots.
3. *Crash Test :* Tuer manuellement un pod Cassandra et un pod Kafka pendant que le flux tourne, pour prouver à tes professeurs que le système survit (Auto-healing).
