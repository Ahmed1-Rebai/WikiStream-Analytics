# Architecture et choix de conception

Ce document explique *pourquoi* la plateforme est construite ainsi, et ce qui a été mesuré. Le *quoi* est dans [description.md](description.md), le *comment faire* dans le [README](../README.md).

## 1. Vue d'ensemble : une architecture Kappa

```mermaid
flowchart LR
    WM([Wikimedia EventStreams]) -- SSE --> P[Producteur]
    P -- écritures idempotentes --> K[(Kafka · 3 brokers)]
    K --> Q1[Requête « cassandra-ledger »]
    K --> Q2[Requête « elasticsearch-index »]
    subgraph Spark Structured Streaming
      Q1
      Q2
    end
    Q1 -- LOCAL_QUORUM --> C[(Cassandra · 3 nœuds)]
    Q2 -- id du document = id de l'événement --> E[(Elasticsearch · 3 nœuds)]
    API([API MediaWiki]) -. coordonnées, débit limité .-> Q2
    E --> KB[Kibana]
```

Une architecture Kappa n'a qu'**un seul chemin de traitement**, le flux. Il n'y a pas de couche batch à maintenir en parallèle (architecture Lambda) : le journal Kafka est la source de vérité et il est **rejouable**. Pour recalculer une vue — nouveau champ, nouveau modèle d'index — on relance le job depuis le début du journal au lieu d'écrire un second pipeline.

Conséquences concrètes dans ce projet :

- Kafka conserve les événements **bruts, octet pour octet** (24 h). Le producteur ne transforme rien ; toute la logique vit dans Spark, donc toute la logique est rejouable.
- Les deux destinations sont des **vues dérivées** du même journal, alimentées par deux requêtes de streaming indépendantes (offsets et checkpoints séparés). Si Elasticsearch est indisponible, le registre Cassandra continue d'être alimenté, et inversement.
- Cette indépendance a dû être **construite** : les deux requêtes partagent les mêmes exécuteurs, et les écritures vers une base injoignable les monopolisaient en attentes de connexion, affamant l'autre requête. Un *disjoncteur* vérifie donc la disponibilité d'Elasticsearch avant chaque micro-batch et, s'il est injoignable, retient le micro-batch sur le driver sans lancer aucune tâche. Chaque requête est en outre supervisée séparément : si elle échoue, elle seule est relancée depuis son checkpoint.

## 2. Persistance polyglotte : à chaque base son rôle

| | Cassandra | Elasticsearch |
|---|---|---|
| Rôle | Registre : tout ce que Wikimedia a émis | Vue analytique et moteur de recherche |
| Contenu | Tous les événements, charge utile brute incluse | Événements non mineurs, enrichis (géolocalisation, latence) |
| Profil | Écritures massives, lectures par clé | Lectures riches : texte, agrégations, géographie |
| Modèle | Colonnes larges, une table par requête | Documents, un index par jour |
| CAP | **AP** — cohérence réglable par requête | **CP** — refuse d'écrire sans quorum de maîtres |

### 2.1. Cassandra : un modèle guidé par les requêtes

Dans Cassandra, on ne modélise pas les données puis les requêtes : on part des requêtes, et on écrit **une table par motif d'accès**, dénormalisée, de sorte que chaque requête lise une seule partition. Spark écrit donc chaque événement dans trois tables ([schema.cql](../k8s/bootstrap/cassandra/schema.cql)) :

| Requête | Table | Clé de partition | Tri |
|---|---|---|---|
| Que s'est-il passé sur le wiki W pendant l'heure H ? | `wikimedia_events` | `(wiki, event_hour)` | plus récent d'abord |
| Qu'a fait le contributeur U le jour J ? | `events_by_user` | `(username, event_day)` | plus récent d'abord |
| Quel est l'historique de la page P ? | `events_by_page` | `(wiki, title)` | plus récent d'abord |

Choix notables :

- **Partitions bornées.** Wikidata et Commons reçoivent plusieurs événements par seconde. Partitionner par jour produirait des partitions de plusieurs centaines de Mo ; le compartiment horaire les maintient sous 100 Mo, seuil de bonne pratique.
- **Clé primaire = idempotence.** La clé de regroupement se termine par `event_id`. Réécrire un événement écrase la même ligne : c'est ce qui rend les rejeux inoffensifs (voir §3).
- **Séries temporelles.** Compaction par fenêtres de temps (TWCS) et TTL de 7 jours : les SSTables expirées sont supprimées d'un bloc, sans compaction coûteuse. La rétention est une décision de déploiement, alignée sur celle d'Elasticsearch.
- **Topologie.** `NetworkTopologyStrategy` avec RF = 3 et un snitch conscient des racks : les trois copies de chaque ligne sont dans trois zones différentes.
- **Pas de compteurs.** Les agrégats (éditions par wiki, par minute…) sont calculés par Elasticsearch à la lecture. Un compteur Cassandra n'est pas idempotent : un rejeu le fausserait.

### 2.2. Elasticsearch : un index par jour

Un modèle d'index ([index-template.json](../k8s/bootstrap/elasticsearch/index-template.json)) s'applique à `wikimedia-events-AAAA-MM-JJ` : 3 shards primaires, 1 réplica, mapping explicite (`geo_point`, mots-clés, texte). Une politique ILM supprime les index de plus de 7 jours : supprimer un index entier est instantané, là où supprimer des documents un à un fragmente les segments. L'*allocation awareness* garantit qu'un shard primaire et son réplica ne sont jamais dans la même zone.

## 3. Exactly-once de bout en bout

« Exactly-once » ne signifie pas que chaque message ne circule qu'une fois — c'est impossible en présence de pannes — mais que **l'effet** de chaque événement est appliqué exactement une fois. Trois mécanismes s'enchaînent :

| Tronçon | Risque | Mécanisme |
|---|---|---|
| Wikimedia → Kafka | Coupure du flux, redémarrage du producteur | Reprise par `Last-Event-ID` ; après redémarrage, rejeu depuis l'horodatage du dernier événement présent dans Kafka. Producteur Kafka idempotent (`acks=all`). |
| Kafka → Spark | Panne du driver ou d'un exécuteur en plein micro-batch | Offsets enregistrés dans un checkpoint persistant *avant* le traitement : le micro-batch interrompu est rejoué à l'identique. |
| Spark → bases | Le rejeu réécrit des événements déjà écrits | Sinks idempotents : clé primaire dans Cassandra, identifiant de document = identifiant d'événement dans Elasticsearch. |

Autrement dit : livraison *au moins une fois* + écritures *idempotentes* = effet *exactement une fois*. L'identifiant utilisé, `meta.id`, est l'UUID attribué par Wikimedia à chaque événement.

**Ce n'est pas qu'une affirmation : c'est vérifié.** [scripts/reconcile.sh](../scripts/reconcile.sh) compare, pour une minute close et par wiki, le nombre d'événements distincts dans Kafka, le nombre de lignes dans Cassandra et le nombre de documents dans Elasticsearch. L'audit est exécuté automatiquement après chaque test de panne (§6).

## 4. Théorème CAP : ce que la plateforme démontre

En cas de partition réseau, un système distribué doit choisir entre cohérence (C) et disponibilité (A).

**Cassandra — AP, avec cohérence réglable.** Il n'y a pas de nœud maître : tout nœud accepte les écritures. Le niveau de cohérence se choisit par requête. Le pipeline écrit en `LOCAL_QUORUM` (2 réplicas sur 3) : un nœud peut tomber sans interrompre les écritures ni perdre la cohérence des lectures en quorum. Avec deux nœuds en panne, une écriture en `ONE` reste acceptée — Cassandra préfère rester disponible, quitte à réconcilier plus tard (*hinted handoff*, *read repair*).

**Elasticsearch — CP.** Le cluster élit un maître à la majorité des nœuds éligibles (2 sur 3). Sans majorité, il n'y a plus de maître et le cluster **refuse les écritures** plutôt que de risquer deux moitiés divergentes (*split-brain*). Avec un seul nœud en panne, la majorité subsiste et le service continue.

À reproduire en démonstration, flux en marche :

```bash
# Un nœud de chaque base en moins : tout continue (quorum partout)
make chaos FAILURE=zone

# Deux nœuds Elasticsearch en moins : plus de quorum, plus de maître, plus de réponse...
kubectl -n wikistream-ns scale statefulset/elasticsearch --replicas=1
curl -s -m 5 localhost:9200/_cluster/health
# ...tandis que Cassandra continue d'ingérer en temps réel
kubectl -n wikistream-ns exec cassandra-0 -- cqlsh -e "SELECT event_time, title FROM wikistream.wikimedia_events
  WHERE wiki = 'commonswiki' AND event_hour = '$(date -u +%Y-%m-%dT%H):00:00Z' LIMIT 3;"
# Retour du quorum : Elasticsearch rattrape son retard, sans perte (make reconcile)
kubectl -n wikistream-ns scale statefulset/elasticsearch --replicas=3
```

**Kafka** se place du côté de la cohérence : avec `min.insync.replicas=2` et `unclean.leader.election.enable=false`, un producteur en `acks=all` n'obtient un accusé que lorsque deux brokers ont l'événement, et un réplica en retard ne peut jamais devenir leader.

## 5. Kubernetes : l'état géré par le code

- **Cluster déclaratif.** [infra/k3d/cluster.yaml](../infra/k3d/cluster.yaml) décrit les nœuds, leurs zones, les ports publiés et l'emplacement de l'état. `make cluster-up` est idempotent ; `make cluster-down` ne laisse rien derrière.
- **StatefulSets.** Identité réseau stable (`cassandra-0`, `kafka-1`…) et volume persistant propre à chaque réplica : un pod recréé retrouve son nom et ses données. Cassandra démarre ses nœuds un par un (allocation cohérente des jetons) ; Kafka et Elasticsearch démarrent ensemble, car leur quorum exige une majorité.
- **Zones.** Kubernetes copie la zone du nœud sur le pod ; chaque base la lit par l'API *downward* et s'en sert comme rack. `topologySpreadConstraints` impose un réplica par zone.
- **Trois couches Kustomize**, appliquées dans l'ordre : stockages → modèle de données (jobs idempotents) → pipeline. Les ConfigMaps générées portent une empreinte de leur contenu : modifier une configuration redéploie automatiquement ce qui en dépend.
- **Spark natif Kubernetes.** Pas de cluster Spark autonome : le driver (un StatefulSet d'un seul pod, pour qu'il n'y en ait jamais deux) demande ses exécuteurs à l'API Kubernetes, avec un rôle RBAC limité à son namespace. L'allocation dynamique ajuste leur nombre de 1 à 3 selon la charge.
- **Principe « crash-only ».** Producteur et driver ne tentent pas de survivre à une erreur irrécupérable : ils s'arrêtent, Kubernetes les relance, et ils reprennent exactement là où ils en étaient. Un seul chemin de reprise, exercé à chaque redémarrage.

## 6. Résilience : résultats mesurés

Protocole de [scripts/chaos.sh](../scripts/chaos.sh), flux réel en marche (30 à 40 événements par seconde) : état initial sain → injection de la panne → mesure, toutes les 5 secondes pendant 90 secondes, de la **fraîcheur** de chaque base (âge de l'événement le plus récent) → attente du rétablissement → audit *exactly-once* de la minute de la panne.

| Panne injectée | Retard max. Cassandra | Retard max. Elasticsearch | Flux interrompu ? | Audit *exactly-once* |
|---|---|---|---|---|
| *(référence, sans panne)* | 3 à 8 s | 3 à 8 s | — | conforme |
| 1 nœud Cassandra tué | 8 s | 8 s | non | conforme |
| 1 broker Kafka tué | 7 s | 8 s | non | conforme |
| 1 nœud Elasticsearch tué | 10 s | 10 s | non | conforme |
| Producteur tué | 6 s | 8 s | non (rejeu du flux) | conforme |
| Driver Spark tué | 27 s | 31 s | ≈ 30 s, puis rattrapage | conforme |
| Zone entière éteinte (90 s) | 35 s | 57 s | ≈ 60 s de détection, puis reprise **zone toujours éteinte** | conforme |
| Elasticsearch sans quorum (2 nœuds sur 3 arrêtés, 125 s) | 6 s | suspendu 125 s, puis rattrapage | Cassandra : non — Elasticsearch : oui (CP) | conforme |

« Retard » : âge de l'événement le plus récent présent dans la base, soit la latence de bout en bout vue de l'extérieur. Mesures relevées le 14 novembre 2026 sur le cluster décrit dans [description.md](description.md).

Lecture des résultats :

- **Perte d'un nœud d'une base** (Cassandra, Kafka, Elasticsearch) : le flux ne s'interrompt pas. Le quorum subsiste, le pod est recréé par son StatefulSet, retrouve son volume et se resynchronise.
- **Perte du producteur ou du driver Spark** : le producteur redémarre en quelques secondes et fait rejouer le flux Wikimedia depuis le dernier événement présent dans Kafka ; le driver reprend depuis ses checkpoints et rattrape son retard. Aucun événement n'est perdu.
- **Perte d'une zone entière** : un broker Kafka, un nœud Cassandra et un nœud Elasticsearch disparaissent simultanément et sans préavis. Les clients mettent environ une minute à détecter la panne et à basculer, puis le flux reprend alors que la zone est toujours éteinte. C'est le scénario que le profil à nœud unique ne peut pas démontrer.
- **Elasticsearch sans quorum** : illustration directe du théorème CAP. Elasticsearch cesse de répondre plutôt que de risquer l'incohérence ; Cassandra, alimenté par une requête indépendante, continue d'ingérer en temps réel. Au retour du quorum, la requête Elasticsearch reprend là où elle s'était arrêtée.

Dans tous les cas, l'audit confirme l'égalité Kafka = Cassandra = Elasticsearch.

## 7. Performances observées

| Mesure | Valeur |
|---|---|
| Débit du flux Wikimedia | 30 à 40 événements/s |
| Latence de bout en bout (modification → document indexé) | médiane ≈ 5 s, 95ᵉ centile ≈ 8 s |
| Durée d'un micro-batch | 1 à 4 s |
| Rattrapage après arrêt | jusqu'à 20 000 événements par micro-batch |
| Articles géolocalisés | ≈ 4 par minute avec le quota anonyme de l'API (10 requêtes/min) |

La latence est dominée par le déclencheur de 5 secondes des micro-batchs : c'est un choix (regrouper les écritures) et non une limite.

## 8. Limites assumées

- **Une seule machine physique.** Les zones sont simulées par des conteneurs ; la panne de la machine hôte arrête tout.
- **Pas d'authentification ni de chiffrement.** Les services ne sont publiés que sur l'interface de bouclage. Un déploiement réel activerait la sécurité d'Elasticsearch, l'authentification Cassandra et TLS/SASL sur Kafka.
- **Géolocalisation partielle.** Elle concerne le sujet des articles, non les contributeurs (dont l'adresse IP n'est plus publiée), et dépend du quota de l'API MediaWiki.
- **Rétention courte.** 24 h dans Kafka, 7 jours dans les bases : adaptée à un poste de travail, à allonger pour une historisation réelle.
