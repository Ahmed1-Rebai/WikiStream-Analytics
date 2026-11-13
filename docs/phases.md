# Feuille de Route : WikiStream Analytics
**Comment utiliser ce document :** Ce fichier divise la construction du projet en 5 phases strictes. Ne passe jamais à la phase suivante tant que la précédente n'est pas testée et validée. Tu peux copier-coller les "Prompts pour l'Agent IA" pour me demander de générer le code exact au moment voulu.

---

## Phase 1 : Préparation de l'Infrastructure K8s
**Objectif :** Avoir un cluster Kubernetes local fonctionnel, prêt à recevoir des bases de données. Le poste actuel utilise Windows avec Kubernetes activé dans Docker Desktop.
**Tâches :**
1. [x] Utiliser le cluster Docker Desktop actif (`docker-desktop`, nœud `Ready`).
2. [x] Allouer environ 7,5 Gio de mémoire Kubernetes sur le PC 16 Go.
3. [x] Créer le *Namespace* dédié `wikistream-ns`.

---

## Phase 2 : Déploiement du Cluster NoSQL et Kafka
**Objectif :** Déployer les bases de données (StatefulSets) et le broker de messages.
**Tâches :**
1. [x] Déployer Kafka en KRaft à un seul broker pour tenir dans le budget mémoire local.
2. [x] Déployer Apache Cassandra en StatefulSet de 3 pods, avec `MAX_HEAP_SIZE="384M"`.
3. [x] Déployer Elasticsearch en StatefulSet de 3 pods avec `ES_JAVA_OPTS="-Xms384m -Xmx384m"`, et Kibana.

---

## Phase 3 : Modélisation NoSQL et Script d'Ingestion (Kafka Producer)
**Objectif :** Créer les tables/index et commencer à capter la donnée.
**Tâches :**
1. [x] Créer le Keyspace et la table Cassandra `wikimedia_events` (RF=3).
2. [x] Appliquer le mapping Elasticsearch avec un champ `geo_point` optionnel.
3. [x] Coder et démarrer `producer.py` pour envoyer les événements EventStreams au topic Kafka.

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
