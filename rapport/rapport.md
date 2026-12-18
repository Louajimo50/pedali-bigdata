---
title: "Pedali.ma — Plateforme Big Data de mobilité partagée"
subtitle: "Écosystème Big Data 2 — 5e année EMSI — 2026-2027"
author: "Binôme : MOHAFID Yassine — BARKAT Aymane"
date: "Jalon 1 : 29/11/2026 — Jalon 2 : 20/12/2026"
---

# Introduction

Pedali.ma exploite des vélos, vélos électriques et trottinettes en libre-service à Casablanca, Rabat, Marrakech et
Tanger. L'API Spring Boot et PostgreSQL restent le système opérationnel. Notre plateforme analytique s'y ajoute sans le
remplacer : les événements de trajet passent par **Kafka** (topic `trips`, 3 partitions), sont traités par **Spark 3.5.3**
(1 Master, 2 Workers) et sont stockés dans **MinIO** selon une architecture Bronze / Silver / Gold (JSON → Parquet → Delta).
Le réseau stations–trajets est ensuite analysé avec **GraphFrames** (PySpark) et **GraphX** (Scala).

Le générateur `producer.py` produit des événements `RESERVED → UNLOCKED → ENDED | CANCELLED | FAULT_REPORTED` sur un
référentiel de 400 stations. Il injecte environ 5 % de retards (1 à 15 min), environ 2 % de doublons et quatre
scénarios : flux pendulaires, station qui se vide (`S-CAS-073`), boucle touristique à Marrakech
(`S-MAR-004 → 010 → 014`) et véhicule défectueux (`V-SC-0666`). L'environnement complet se lance avec
`docker compose up -d --build` (voir README).

# Partie 1 — Cluster et positionnement

**Déploiement.** Docker Compose démarre Kafka (KRaft), un Spark Master, deux Workers (2 cœurs et 1 Go chacun), le
Spark History Server, MinIO (avec le client `mc`), Jupyter/PySpark et le tableau de bord. La SparkSession créée dans
Jupyter affiche : Spark **3.5.3**, master `spark://spark-master:7077`, `appName = pedali-part1-cluster`,
`sc.defaultParallelism = 4` (2 executors de 2 cœurs). L'interface du Master (port 8080) liste 2 Workers *ALIVE*
(figure 1) et le client `mc` liste le bucket `lake` et ses couches *(annexe, preuves A1 et A2)*.

![Figure 1 — Spark Master UI : 2 Workers ALIVE, 4 cœurs, 2 Go](../results/captures/01_spark_master_ui.png)

**Rôles dans notre déploiement.**

- **Driver** : processus Python/JVM lancé dans le conteneur `jupyter` (mode client). Il exécute notre programme, construit
  le DAG, le découpe en stages et en tâches, les planifie (DAGScheduler / TaskScheduler) et récupère les résultats
  des actions (`collect`, `show`). Il héberge la Spark UI (port 4040).
- **Cluster Manager** : le **Master standalone** (`spark-master:7077`). Il connaît les ressources déclarées par les Workers
  et attribue des executors à chaque application. Il ne lance aucun calcul lui-même.
- **Workers / Executors** : chaque Worker lance, pour notre application, un **executor** (JVM, 2 cœurs, 640 Mo) qui exécute
  les tâches sur ses partitions, garde les données en cache et participe aux shuffles. Le job de test répartit ses tâches
  sur `spark-worker-1` et `spark-worker-2`.
- **SparkContext / SparkSession** : point d'entrée créé dans le driver. Il se connecte au Master, demande les executors,
  porte la configuration (S3A vers MinIO, Delta, event log) et crée les RDD et DataFrames.

**Deux limites de MapReduce/Hadoop corrigées par Spark, appliquées au projet.**

1. *Écriture sur disque entre chaque étape.* Un enchaînement MapReduce écrit sur HDFS après chaque job. Nos traitements
   enchaînent plusieurs étapes (dédoublonnage, filtre, agrégations multiples, jointure, PageRank itératif sur 20 tours).
   Spark garde les résultats intermédiaires en mémoire (`cache`) et pipeline les transformations étroites dans un même
   stage. Pour PageRank, MapReduce aurait besoin d'un job complet par itération.
2. *Uniquement du batch.* MapReduce ne traite que des lots. Pedali a besoin d'indicateurs **en quasi temps réel** depuis
   Kafka : Structured Streaming réutilise le même moteur et la même API DataFrame en micro-batches, avec watermark,
   fenêtres et garanties exactly-once. Spark réunit aussi dans un seul moteur le SQL (Catalyst), le streaming et
   les graphes (GraphX/GraphFrames), là où Hadoop demande des outils séparés (Hive, Storm, Giraph).

# Partie 2 — SparkCore (RDD)

`producer.py --mode file --n 50000` génère 50 000 événements sur 7 jours, copiés dans `lake/bronze/history/`.
Le RDD est construit avec `sc.textFile` puis `map(json.loads)`. Les doublons `(trip_id, status)` sont éliminés par
`reduceByKey`, puis `filter(status == ENDED)` ne garde que les trajets terminés.

Sur 50 000 lignes, il reste 49 045 événements uniques (955 doublons), dont **15 153 trajets terminés**.

| Ville | CA total (MAD) | | Ville / véhicule | BIKE | EBIKE | SCOOTER |
|---|---:|---|---|---:|---:|---:|
| Casablanca | 117 039,95 | | Casablanca | 28,2 min | 20,2 min | 21,0 min |
| Marrakech | 46 046,30 | | Marrakech | 20,7 min | 14,6 min | 16,4 min |
| Rabat | 44 141,50 | | Rabat | 21,1 min | 15,6 min | 15,9 min |
| Tanger | 32 032,10 | | Tanger | 22,0 min | 14,6 min | 17,2 min |

La durée moyenne est calculée en un seul passage : `reduceByKey` sur des paires (somme, nombre), puis `mapValues`.
`aggregateByKey((0,0), seqOp, combOp)` donne le même résultat. **Top 5 des stations de départ** (`takeOrdered`) :
S-MAR-010 (163), S-MAR-014 (162), S-CAS-073 (161), S-MAR-004 (153), S-CAS-006 (99). Les scénarios injectés ressortent
dès cette étape : les trois stations de la boucle touristique et la station qui se vide.

**Lineage et DAG.** `toDebugString()` affiche deux `ShuffledRDD` : le premier vient du `reduceByKey` de dédoublonnage,
le second du `reduceByKey` de l'agrégation. Chaque `+-` marque une dépendance large, donc une frontière de stage.
Le job de la durée moyenne comporte **3 stages** : lecture, parsing et pré-agrégation du dédoublonnage ; dédoublonnage,
filtre et pré-agrégation par (ville, véhicule) ; agrégation finale et `mapValues` *(figure 2, preuve A3)*.
Après le `cache()`, les jobs suivants sautent les premiers stages (affichés *skipped*).

![Figure 2 — DAG du job de la durée moyenne (Spark UI) : 3 stages, le premier sauté car le RDD est en cache](../results/captures/02_dag_partie2_job4.png)

- *Transformations (lazy)* : `textFile`, `map`, `filter`, `reduceByKey`, `aggregateByKey`, `mapValues`, `values`,
  `cache`. Elles ne font qu'ajouter un nœud au DAG.
- *Actions* : `count`, `collect`, `takeOrdered`. Chacune déclenche un job.

**Shuffle de `reduceByKey`.** Les paires d'une même clé (ville, ou ville et véhicule) se trouvent dans toutes les
partitions. Chaque tâche map combine d'abord localement ses valeurs (combiner : somme et compteur), puis écrit des
fichiers de shuffle partitionnés par hachage de la clé. Les tâches du stage suivant lisent ces blocs à travers le réseau,
entre les deux executors. La pré-agrégation locale réduit fortement le volume échangé, ce que `groupByKey` ne ferait pas.

**Tolérance aux pannes.** Un RDD ne stocke pas ses données. Il stocke sa recette (le lineage) : parents et fonction
appliquée. Si un executor disparaît, le driver recalcule seulement les partitions perdues en rejouant le lineage
depuis la source (fichier dans MinIO) ou depuis les fichiers de shuffle encore disponibles. Aucune réplication des
données intermédiaires n'est nécessaire.

# Partie 3 — Spark SQL et DataFrames

Les trajets et les stations sont lus avec un **schéma explicite** (`StructType`, `event_time` en `TimestampType`), sans
inférence. On évite ainsi une lecture complète supplémentaire et des types incertains.

Le CA par ville calculé avec l'API DataFrame et avec `spark.sql` (vue temporaire `trips`) est **identique** à celui de
la Partie 2 : les deux syntaxes produisent le même plan Catalyst. La jointure trajets terminés × stations, sur la station
de départ, donne le CA par type de zone et par ville. Extrait :

| Ville | 1re zone | 2e zone | 3e zone |
|---|---|---|---|
| Casablanca | résidentiel 2 285 trajets / 43 044 MAD | centre d'affaires 2 036 / 34 344 | gare 684 / 11 883 |
| Marrakech | résidentiel 744 / 13 133 | tourisme 956 / 12 664 | centre d'affaires 722 / 9 692 |
| Rabat | résidentiel 835 / 13 548 | centre d'affaires 821 / 11 882 | université 373 / 5 343 |
| Tanger | résidentiel 683 / 11 064 | centre d'affaires 660 / 8 683 | université 236 / 3 567 |

Le jeu nettoyé (dédoublonné, enrichi de `district`, `zone_type`, `trip_band` et `date`) est écrit en Parquet dans
`lake/silver/trips_history/city=…/` (4 partitions visibles dans MinIO).

**UDF vs `when/otherwise`.** L'UDF Python oblige à sérialiser chaque ligne de la JVM vers un worker Python (pickle et
socket), puis à désérialiser le résultat. Elle reste opaque pour Catalyst : pas de génération de code, pas de *pushdown*.
L'expression `when/otherwise` est une expression native : Tungsten la compile dans le code généré du stage (whole-stage
codegen) et elle s'exécute entièrement dans la JVM sur le format binaire interne.

**`explain(True)` sur la jointure** *(preuve A4, fichier `results/part3_explain.txt`)* :

- *Plan logique analysé* : `Join Inner (start_station = station_id)` entre `Filter(status = ENDED) ← Deduplicate ← Relation json`
  et `Project ← Relation json (stations)`, puis `Aggregate [zone_type, city]` et `Sort`.
- *Plan optimisé par Catalyst* : *predicate pushdown* (`status = ENDED` et `isnotnull` poussés jusqu'au scan),
  *column pruning* (seules 7 colonnes des trajets sur 13 et 2 des stations sur 8 sont lues), `Deduplicate` réécrit en
  `Aggregate first(...)`, ajout de `isnotnull(start_station)` avant la jointure.
- *Plan physique* : **`BroadcastHashJoin … BuildRight`**. Le référentiel stations (≈ 70 Ko) est sous le seuil
  `spark.sql.autoBroadcastJoinThreshold` (10 Mo) : il est diffusé à chaque executor et la jointure évite tout shuffle
  du côté des trajets. Si on désactive le broadcast, Spark choisit un `SortMergeJoin`, avec un `Exchange hashpartitioning`
  et un `Sort` de chaque côté. Le plan est encadré par `AdaptiveSparkPlan` (AQE), qui fusionne les partitions de
  shuffle (`AQEShuffleRead coalesced`).

**RDD vs DataFrame vs Dataset.**

| | RDD | DataFrame | Dataset (Scala/Java) |
|---|---|---|---|
| Typage | objets du langage, sans schéma | `Row` avec schéma, vérifié à l'exécution | objets typés, vérifiés à la compilation |
| Optimisation | aucune (le code utilisateur est opaque) | Catalyst (réécritures, pushdown, choix de jointure) et Tungsten (codegen, mémoire binaire hors tas) | Catalyst et Tungsten (avec des encoders) |
| PySpark | lambdas exécutées dans des workers Python (sérialisation) | exécution dans la JVM, Python ne fait que décrire le plan | indisponible en Python |

**Temps mesurés** (`results/timings.json`, cluster de 4 cœurs) :

| Mesure | RDD (P2) | DataFrame / SQL (P3) |
|---|---:|---:|
| Pipeline complet lecture → dédoublonnage → CA par ville (sans cache) | 3,18 s | 3,16 s |
| CA par ville seul | 1,38 s (RDD `ended` en cache) | 7,5 s DF / 4,2 s SQL (1re exécution, sans cache) |
| `trip_band` sur 300 000 lignes | — | UDF Python **39,8 s** / `when/otherwise` **6,7 s** (×6) |
| Jointure stations | — | BroadcastHashJoin **0,8 s** / SortMergeJoin forcé **29,1 s** |

À volume égal, sans cache, RDD et DataFrame sont au même niveau sur ce petit fichier (15 Mo). Le coût est dominé par la
lecture et le parsing JSON dans les deux cas. Les écarts nets viennent des optimisations : l'UDF Python est 6 fois plus
lente que l'expression native, et le choix de la jointure par Catalyst (broadcast) divise le temps par 38.
Les mesures « CA par ville seul » ne sont pas comparables entre elles (cache côté RDD, première exécution et chargement
des classes côté DataFrame). Sur un volume plus gros, l'avantage du DataFrame augmente : lecture colonnaire Parquet,
pushdown, aucune sérialisation Python.

# Partie 4 — Structured Streaming depuis Kafka

`spark.readStream.format("kafka")` lit le topic `trips` ; `from_json(value, TRIP_SCHEMA)` produit des colonnes typées.
Quatre requêtes tournent en parallèle dans la même session : flux brut vers la console (`append`), flux brut vers
`lake/bronze/trips_raw/` en JSON avec son propre checkpoint, comptage par ville et statut (`complete`), comptage par
fenêtre de 5 min avec un watermark de 10 min (`update`), accompagné d'un journal des événements en retard
*(preuve A5 : plusieurs micro-batches successifs)*.

Avec `--rate 20`, les micro-batches de 10 s contiennent 180 à 210 événements (débit d'entrée de 18 à 21 événements/s,
traitement de 50 à 290 lignes/s, 0,7 à 3,7 s par batch en régime établi). Le premier batch de chaque requête est plus
long (50 à 80 s), car il inclut le démarrage des executors et la lecture de l'arriéré. La couche Bronze reçoit des
fichiers JSON (`raw`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`) partitionnés par `ingest_date`.

**Watermark de 10 min : sort d'un événement en retard de 15 min** (extrait de `results/part4_late_events.log`) :

```
[batch 1] T-61401301 RESERVED Rabat event_time=13:27:06 arrive=13:42:06 retard=15m00s
          watermark=13:31:54 -> IGNORE (event_time < watermark)
[batch 1] T-61401293 UNLOCKED Tanger event_time=13:32:37 arrive=13:42:10 retard=9m33s
          watermark=13:31:54 -> accepte (encore au-dessus du watermark)
```

Le watermark du batch N vaut max(event_time vus jusqu'au batch N-1) − 10 min, soit environ 13:41:54 − 10 min =
13:31:54. L'événement de 13:27:06 arrive 15 min trop tard : son `event_time` est sous le watermark. Spark le retire de
l'agrégation fenêtrée (compteur `numRowsDroppedByWatermark` du `StreamingQueryProgress`) et la fenêtre 13:25-13:30,
déjà finalisée et dont l'état a été purgé, ne sera jamais modifiée. L'événement en retard de 9 min 33 s reste
au-dessus du watermark : il est intégré et la ligne de sa fenêtre est réémise en mode `update`. Sur la durée du test,
50 événements en retard ont été ignorés et 76 acceptés. Ce compromis est voulu : le watermark borne la mémoire de
l'état et garantit qu'une fenêtre sera finalisée, au prix des événements arrivés trop tard.

**Modèle source → transformation → sink.** Structured Streaming traite le flux comme une **table infinie** à laquelle
chaque événement Kafka ajoute une ligne. On écrit une requête DataFrame ordinaire sur cette table (filtre, agrégation,
jointure). À chaque *trigger*, le moteur l'exécute de façon **incrémentale** sur les nouvelles lignes seulement,
en conservant dans un *state store* l'état nécessaire (compteurs, fenêtres ouvertes). Il écrit ensuite la mise à jour
de la table de résultat dans le sink. Les offsets lus et l'état sont journalisés dans le checkpoint.

**Micro-batch vs continu.** Avec `trigger(processingTime="10 seconds")`, un micro-batch démarre toutes les 10 s et
traite tous les offsets disponibles (plafonnés par `maxOffsetsPerTrigger`). La latence est de l'ordre de la seconde, avec
toutes les opérations disponibles (agrégations, watermark, jointures) et le exactly-once. Avec
`trigger(continuous="1 second")` (expérimental), des tâches longue durée traitent chaque enregistrement dès son arrivée
(latence d'environ 1 ms) et l'intervalle ne sert qu'aux checkpoints. Ce mode n'accepte que les projections et filtres
(pas d'agrégation) et garantit seulement le *at-least-once*. Pour nos indicateurs fenêtrés, le micro-batch est donc le seul
choix possible.

**Modes de sortie.** `append` n'émet que les lignes définitives : flux brut, ou fenêtres fermées par le watermark.
`update` n'émet que les lignes de résultat modifiées depuis le dernier batch (compteurs de fenêtres en cours).
`complete` réémet toute la table de résultat à chaque batch. Ce mode est réservé aux agrégations et l'état n'est
jamais purgé (le watermark n'y a pas d'effet), ce qui convient à notre petite table ville × statut.

# Partie 5 — Pipeline de production Spark–Kafka

Chaîne : Kafka → `withWatermark("event_time", "10 minutes")` → `dropDuplicatesWithinWatermark(["trip_id","status"])`
(variante Spark 3.5 de `dropDuplicates` dont l'état est purgé selon le watermark, sans ajouter `event_time` à la clé) →
jointure stream-static avec le référentiel stations (diffusé) pour ajouter `district`, `zone_type` et `trip_band` →
**Silver** Parquet partitionné par `city` et `date`. Trois requêtes Gold lisent la même chaîne :

| Requête | Fenêtre | Sortie |
|---|---|---|
| `gold_kpi_city_10min` | tumbling 10 min par ville : trajets terminés, CA, durée et distance moyennes | Delta, `update` + `MERGE` sur (city, window_start) |
| `gold_kpi_city_sliding` | glissante 10 min / 5 min : taux de pannes et d'annulation = événements / trajets distincts | Delta, `update` + `MERGE` |
| `gold_user_sessions` | `session_window` de 5 min d'inactivité par `user_id` : durée, trajets enchaînés | Delta, `append` (seul mode accepté) |

**Débit et latence (Silver).** Le run 1 démarre sur un arriéré de 10 000 messages : le batch 0 (5 000 lignes,
démarrage compris) prend 77 s, le batch 1 44 s (113 lignes/s). Après la reprise, en régime établi, la requête Silver
traite **112 à 388 lignes/s** (batches de 5 000 lignes en 13 à 45 s), soit 5 à 20 fois le débit du producteur
(20 événements/s). Les 4 requêtes partagent les 4 cœurs du cluster, et les requêtes Gold avec `MERGE` Delta sont nettement
plus lentes : 150 à 185 s pour leur premier batch.

**Reprise après arrêt (question 6).** Le run 1 a été arrêté pendant l'écriture du batch 2 : la copie du fichier
`_spark_metadata/2` sur MinIO a été interrompue (`InterruptedIOException`), une panne réelle donc. Le producteur a continué
à publier. Au redémarrage, chaque requête reprend avec le **même `id`** (lu dans `checkpoints/…/metadata`) et un nouveau
`runId`. Spark constate que `offsets/2` existe sans `commits/2` et **rejoue le batch 2 avec exactement les mêmes offsets**
(1 135 lignes), puis consomme l'arriéré (batches 3 à 7). Le contenu de `offsets/7` :
`{"trips":{"2":12071,"1":12094,"0":11962}}`, plus le watermark (`batchWatermarkMs`) et la configuration figée
(`spark.sql.shuffle.partitions = 4`). Le listener recopie ces mêmes valeurs dans le consumer group
`pedali-silver_trips_clean`, et `kafka-consumer-groups.sh --describe` montre un CURRENT-OFFSET égal par partition aux
offsets du checkpoint, avec le LAG restant *(preuve A8)*. La capture finale a été prise pendant un troisième run
(26/11, requêtes Silver et tumbling) : `offsets/13` = `{"2":16602,"1":16679,"0":16790}` et `pedali-silver_trips_clean`
affiche les mêmes CURRENT-OFFSET (LAG 54 à 58 messages). Le contrôle relancé après ce run sur 53 695 messages
(`results/part5_check3.log`) donne encore 0 doublon et 0 perte inexpliquée (149 événements écartés par le watermark).

**Comptages avant et après redémarrage** (`results/part5_check1.log` et `part5_check2.log`, contrôle Kafka relu en batch sur la plage traitée) :

| Contrôle | Avant arrêt (batch 1) | Après reprise (batch 7) |
|---|---:|---:|
| Messages Kafka dans la plage traitée | 9 998 | 36 127 |
| Clés distinctes `(trip_id, status)` | 9 797 | 35 402 |
| Lignes dans Silver | 9 797 | 35 339 |
| **Doublons dans Silver** | **0** | **0** |
| Clés absentes de Silver | 0 | 63, toutes arrivées avec plus de 10 min de retard (watermark) |
| **Pertes inexpliquées** | **0** | **0** |

Les 725 doublons injectés par le producteur sont supprimés par `dropDuplicatesWithinWatermark`. Les 63 événements
manquants ont tous un retard (horodatage Kafka − `event_time`) compris entre 10 et 15 min : ils sont écartés
volontairement par le watermark, il ne s'agit pas d'une perte. La table Gold `kpi_city_10min` se relit en batch
(`spark.read.format("delta")`) et `DESCRIBE HISTORY` liste ses versions (`WRITE` à la création, puis un `MERGE` par
micro-batch) *(preuve A7)*.

**Exactly-once de bout en bout.**

1. *Source rejouable* : Kafka conserve les messages (rétention 7 jours) et on peut les relire à partir de n'importe quel
   offset.
2. *Checkpoint* : avant chaque micro-batch, le driver écrit dans `offsets/<batchId>` la plage exacte qu'il va lire, plus le
   watermark. Il écrit `commits/<batchId>` une fois le sink validé. L'état des agrégations est versionné dans `state/`.
   Après une panne, le batch non commité est rejoué avec **les mêmes offsets** et le même état.
3. *Sink idempotent ou transactionnel* : le sink fichier Silver n'expose que les fichiers inscrits dans
   `_spark_metadata/<batchId>`, donc un batch rejoué n'ajoute pas de doublons. Le sink Delta `append` inscrit l'identifiant
   de la requête et le `batchId` dans le journal de transactions (`txn`) et ignore un batch déjà écrit. Le `MERGE`
   sur la clé (ville, début de fenêtre) est idempotent : rejouer le batch réécrit les mêmes valeurs.

Un **sink console** n'offre pas cette garantie : il n'a ni transaction ni mémoire des batches déjà affichés. Un batch
rejoué après une panne est réaffiché (*at-least-once*), et ce qui a été imprimé ne peut pas être annulé.

# Partie 6 — Analyse de graphes avec GraphX et GraphFrames

**Modèle.** Sommets = stations `(id, name, city, district, zone_type, capacity, lat, lon)`. Arêtes orientées `TRIP`
`src → dst`, agrégées par couple de stations : `trips`, `avg_duration_s`, `avg_distance_km`, `trips_matin`,
`trips_journee`, `trips_soir`. Une seconde table `edges_period` agrège par `(src, dst, period)` ; les périodes sont
définies en heure locale (matin 6 h-10 h, soir 16 h-20 h, journée le reste). Les arêtes orphelines (stations
décommissionnées) sont exclues et les boucles (départ = arrivée) sont stockées à part (`graph_input/loops`).
Pour GraphX, chaque station reçoit un `VertexId` (Long) obtenu par `zipWithIndex` sur les identifiants triés.

**Graphe obtenu** (Silver `trips_history`, 8 jours) : 15 153 trajets terminés, dont 23 orphelins exclus et 209 boucles
traitées à part. Il reste **400 sommets et 10 895 arêtes** portant 14 921 trajets : Casablanca 160 stations / 5 164 arêtes,
Rabat 90 / 2 261, Marrakech 80 / 2 019, Tanger 70 / 1 451. Contrôles : aucune arête orpheline restante, aucune arête
entre deux villes. GraphX trouve 4 composantes connexes, une par ville. Casablanca a 2 composantes fortement
connexes (159 stations + `S-CAS-073`) : la station qui se vide n'a **aucune arrivée**, on ne peut donc pas y revenir.

**Motifs (GraphFrames `find`).**

| Motif | Résultat | Lecture |
|---|---|---|
| Aller-retour `(a)-[e1]->(b); (b)-[e2]->(a)` | 2 128 paires | En tête : Jemaa el-Fna ↔ Palais Bahia (129 trajets, asymétrie 0,98, car la boucle se parcourt dans un seul sens). Ensuite, paires de stations d'une même gare ou d'un même quartier d'affaires (10 à 12 trajets). |
| Boucle `(a)->(b)->(c)->(a)`, ≥ 3 trajets par arête | 61 boucles | **1ʳᵉ : Jemaa el-Fna → Jardin Majorelle → Palais Bahia** (au moins 127 trajets par arête), la 2ᵉ n'en a que 5 : le scénario touristique se détache nettement. |
| Corridors (≥ 99ᵉ percentile = 4 trajets) | 205 arêtes | Les 3 arêtes de la boucle touristique (127-128 trajets), puis `S-CAS-073 → Hay Hassani 15`, puis des liaisons entre gares et centres d'affaires. |

**Centralité.** Les stations de plus fort degré sont les gares de Casablanca (Casa-Port 03 : 131 voisins entrants et
sortants). Le PageRank (20 itérations, `resetProbability = 0,15`) place en tête **Rabat-Agdal (2,20)**, Casa-Port 03
(2,09), Casa-Port 02, Rabat-Ville 02 et la Gare de Marrakech : 9 gares ou centres d'affaires dans le top 10. Le
PageRank **pondéré** par le nombre de trajets (GraphX, multigraphe) fait entrer dans le top 10 les trois stations de la
boucle touristique ; sa corrélation de Spearman avec le PageRank non pondéré vaut 0,938.

**Flux pendulaires.** Trajets des zones résidentielles vers les zones d'emploi, comparés au sens inverse : 1 436
contre 165 le matin (ratio 8,7), 383 contre 1 517 le soir (0,25), 911 contre 679 en journée. Sur les 8 jours, les
stations d'emploi gagnent +1 212 véhicules le matin et en perdent 1 159 le soir.

**Recommandations de rééquilibrage.** Seuil : |solde net par jour et par période| / capacité ≥ **0,10**. Avec 0,25,
seule `S-CAS-073` était signalée et aucune station à délester n'apparaissait. Priorité = |ratio| × √(PageRank relatif
dans la ville). On utilise le PageRank classique pour une station à délester, et celui du graphe inversé (importance
comme point de départ) pour une station à réapprovisionner. Avec le PageRank classique, `S-CAS-073` n'arrivait que 5ᵉ,
parce qu'elle ne reçoit aucun trajet. Résultat : **73 stations × périodes à traiter, 45 à réapprovisionner et 28 à
délester**. Le profil horaire confirme le scénario pendulaire : 38 stations à réapprovisionner le matin, presque toutes
résidentielles, et 23 à délester le soir.

| Priorité | Ville | Période | Station | Solde/jour | Capacité | Ratio | Action |
|---:|---|---|---|---:|---:|---:|---|
| 0,623 | Casablanca | journée | S-CAS-073 Hay Hassani | −8,63 | 20 | −0,43 | réapprovisionner |
| 0,415 | Casablanca | soir | S-CAS-073 Hay Hassani | −5,75 | 20 | −0,29 | réapprovisionner |
| 0,407 | Casablanca | matin | S-CAS-073 Hay Hassani | −5,63 | 20 | −0,28 | réapprovisionner |
| 0,233 | Casablanca | journée | S-CAS-045 Maarif 03 | +3,13 | 16 | +0,20 | délester |
| 0,211 | Marrakech | soir | S-MAR-058 Massira 02 | +2,75 | 12 | +0,23 | délester |
| 0,188 | Casablanca | matin | S-CAS-100 Aïn Sebaâ 03 | −1,75 | 10 | −0,18 | réapprovisionner |

Chaque recommandation indique le corridor qui explique le déséquilibre et une justification lisible. Pour `S-CAS-073` en journée :
corridor `S-CAS-073 → S-CAS-087 (Hay Hassani 15, 5 trajets)`, justification « perd 8.6 vehicules/jour en periode journee
pour 20 bornes (ratio -0.43, seuil 0.1) ; PageRank sortant x2.08 la moyenne de la ville ».
Les **89 mouvements de camion** sont appariés de façon gloutonne, par priorité décroissante, dans la même ville et la
même période. Une station à réapprovisionner est servie d'abord par les stations à délester les plus proches, puis par
les autres stations en excédent d'au moins 1 véhicule par jour, enfin par le dépôt. Sur 113 véhicules par jour : 24
viennent de stations à délester, 82 de stations excédentaires et 7 seulement du dépôt. La distance moyenne d'un
transfert est de 3,8 km. Le matin, les excédents se trouvent dans les gares et les centres d'affaires : ils reçoivent
beaucoup de vélos, mais leur grande capacité (30 bornes et plus) les maintient sous le seuil. Le soir, le surplus des
23 stations à délester dépasse les besoins : l'excédent restant retourne au dépôt.

**Comparaison GraphX / GraphFrames** (`results/part6_comparison.txt`). Sur le même graphe, les degrés entrants,
sortants et pondérés sont identiques pour les 400 stations. Les PageRank coïncident : somme 400 dans les deux cas, écart
maximal 1,25·10⁻⁹ après normalisation, corrélations de Pearson et de Spearman égales à 1,000000, top 10 identique. C'est
attendu, car `GraphFrame.pageRank` convertit le graphe en `Graph` GraphX et appelle la même implémentation.

| Étape | GraphFrames (PySpark) | GraphX (Scala) |
|---|---:|---:|
| Degrés | 2,8 – 5,0 s | 2,4 s |
| PageRank, 20 itérations | 13,7 – 21,5 s | 6,7 s (pondéré : 8,0 s) |
| Motif aller-retour / boucle de 3 stations | 1,4 – 3,5 s / 2,0 s | — (pas d'équivalent direct) |
| Composantes connexes / fortement connexes | — | 0,6 s / 3,8 s |
| Plus courts chemins vers la gare principale | — | 0,7 s (1,3 à 1,6 saut en moyenne, 3 au plus) |

Les fourchettes viennent de plusieurs exécutions sur un cluster de 4 cœurs partagé. GraphX est 2 à 3 fois plus rapide
sur le PageRank : il évite la conversion DataFrame ↔ RDD et les allers-retours Python ↔ JVM. GraphFrames est plus
expressif : une requête de motif tient en une ligne, là où GraphX demanderait des `aggregateMessages` ou des jointures
de triplets écrites à la main. Le résultat est un DataFrame, qu'on filtre, joint et écrit directement en Parquet.
GraphX permet en revanche un PageRank pondéré via le multigraphe (une arête par trajet), plus fidèle au trafic. En
résumé : GraphFrames convient à l'exploration et aux motifs, GraphX aux algorithmes itératifs sur de gros graphes.

![Figure 3 — Réseau de Marrakech : taille = PageRank, épaisseur = trajets ; la boucle touristique Jemaa el-Fna → Majorelle → Bahia ressort](../results/part6_network_Marrakech.png)

**Exports.** Tous les résultats sont écrits dans `lake/gold/graph_analysis/result_type=<type>/city=<ville>/` (Parquet) :
`gf_motif_roundtrip`, `gf_motif_triangle`, `gf_corridors`, `gf_degrees`, `gf_net_balance`, `gf_pagerank`,
`rebalancing_stations`, `rebalancing_moves`, `gx_degrees`, `gx_pagerank`, `gx_components`, `gx_shortest_paths`, `gx_timings`, `comparison_pagerank`.
Les CSV correspondants sont dans `results/`, et une carte par ville dans `results/part6_network_<ville>.png`. Sur ces
cartes, la taille d'un sommet est proportionnelle au PageRank, l'épaisseur d'une arête au nombre de trajets, et un
contour rouge ou bleu marque une station à réapprovisionner ou à délester. Le tableau de bord Streamlit
(http://localhost:8501) lit ces tables et les tables Delta Gold de la Partie 5.

**Ce que mesure la centralité.** Le PageRank donne un score élevé à une station qui reçoit des trajets de stations
elles-mêmes bien reliées : c'est une mesure d'**attractivité** et de rôle de **correspondance** (gares, centres
d'affaires). Le degré pondéré mesure le volume brut. Limites : (1) le PageRank classique ignore le poids des arêtes,
d'où notre variante pondérée sur le multigraphe ; (2) il ne tient compte ni des durées, ni des distances, ni de l'heure
(une station très centrale le matin peut être vide le soir) ; (3) il est biaisé par les scénarios artificiels (la boucle
touristique fait monter ses trois stations) ; (4) une station centrale n'est pas forcément déséquilibrée : le
rééquilibrage dépend du **solde net** rapporté à la capacité. La centralité ne sert qu'à prioriser.

**Versions et lancement.** Spark 3.5.3 / Scala 2.12.18 / Java 17 ; GraphFrames `0.8.3-spark3.5-s_2.12`, ajouté comme jar
dans `/opt/spark/jars` (côté JVM) et au `PYTHONPATH` (le jar contient le module Python `graphframes`) ; l'équivalent
sans image dédiée est `--packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 --repositories https://repos.spark-packages.org`.
GraphX est intégré à Spark : `graphx/run_graphx.sh` exécute `PedaliGraphX.scala` avec `spark-shell -i` sur le cluster.
Une alternative compilée est fournie (`build.sbt`, `spark-submit --class PedaliGraphX`).

# Conclusion et limites

La chaîne complète fonctionne de bout en bout sur un poste de 8 Go : génération d'événements, ingestion Kafka,
traitement batch (RDD, DataFrame, SQL) et streaming (watermark, déduplication, fenêtres), lac Bronze / Silver / Gold sur
MinIO avec garanties *exactly-once*, puis analyse du réseau par deux moteurs de graphes qui donnent des résultats
identiques. Les quatre scénarios injectés sont retrouvés sans être codés en dur dans les traitements : la station qui se
vide est la première priorité de rééquilibrage, la boucle touristique est le premier motif à 3 stations, le ratio
pendulaire s'inverse entre le matin (8,7) et le soir (0,25), et le véhicule défectueux concentre 31 signalements
contre 3 au plus pour les autres.

**Limites.**

1. *Données synthétiques.* Les distributions (horaires, zones, retards, doublons) suivent nos hypothèses de
   génération. Les scénarios sont nets par construction : sur des données réelles, les signaux seraient plus bruités
   et les seuils devraient être recalibrés.
2. *Ressources.* Le cluster dispose de 4 cœurs et 2 Go pour les executors. Les requêtes Gold avec `MERGE` Delta sont
   lentes (jusqu'à 185 s pour le premier batch), et nous ne lançons qu'un job Spark à la fois. Kafka et le History
   Server sont arrêtés pendant la Partie 6.
3. *Pas de haute disponibilité.* Il n'y a qu'un broker (facteur de réplication 1) et un seul nœud MinIO. En production,
   il faudrait au moins 3 brokers (RF = 3, `min.insync.replicas = 2`) et un MinIO distribué (*erasure coding*).
4. *Petits fichiers.* Chaque micro-batch écrit de nouveaux fichiers Parquet dans Silver. Il faudrait les compacter
   régulièrement (Silver en Delta + `OPTIMIZE`) ou espacer les déclenchements (`trigger(processingTime=…)`).
5. *Sessions.* La table `gold_user_sessions` ne reçoit une session qu'après 5 min d'inactivité, une fois dépassé le
   watermark. Si le flux s'arrête, les dernières sessions restent ouvertes dans l'état et ne sont jamais écrites.
6. *Rééquilibrage statique.* Les recommandations reposent sur des soldes moyens par période calculés sur l'historique.
   Elles ignorent le stock réel des stations (aucun flux d'occupation des bornes), la capacité des camions et l'ordre
   des tournées (problème de tournées de véhicules). L'appariement glouton n'est pas optimal.
7. *Motifs coûteux.* `find()` traduit chaque motif en auto-jointures sur les arêtes. Nous filtrons donc les arêtes à
   au moins 3 trajets pour les boucles de 3 stations. Sur un réseau national, il faudrait partitionner par ville.
8. *Sécurité.* Les identifiants MinIO sont en clair dans `docker-compose.yml`, et Kafka et MinIO fonctionnent sans TLS
   ni ACL. C'est acceptable en local, pas en production.

**Perspectives.** Publier l'occupation des stations dans un second topic, pour déclencher des alertes de
rééquilibrage en streaming à partir du stock réel. Passer Silver en Delta. Orchestrer les jobs batch (historique,
graphe quotidien) avec un ordonnanceur. Exposer les tables Gold au tableau de bord via un moteur SQL (Spark Thrift
Server ou Trino) plutôt que par lecture directe des fichiers.

# Annexe — captures et preuves

Toutes les captures obligatoires sont rassemblées dans le document séparé **`Annexe_Preuves_Pedali.pdf`** ; les images
sont dans `results/captures/` et les sorties texte dans `results/`.

| # | Preuve demandée | Contenu de l'annexe |
|---|---|---|
| A1 | Spark Master UI, 2 Workers actifs | capture de http://localhost:8080 (`results/captures/01_spark_master_ui.png`) |
| A2 | Bucket `lake` dans MinIO | `mc du` du bucket, couche par couche (`results/proofs/mc_du_lake.txt`) |
| A3 | DAG et stages (Parties 2 et 3) | Spark History Server : job 4 de la Partie 2, job 62 de la Partie 3 (`02_*`, `03_*`) |
| A4 | `explain(True)` | plans logique, optimisé et physique (`results/part3_explain.txt`) et graphes SQL (`04_*`) |
| A5 | Sink console, plusieurs micro-batches | `results/part4_console.log` et onglet Structured Streaming (`05_*`) |
| A6 | `mc ls --recursive local/lake/` | couches Bronze, Silver et Gold (`results/proofs/mc_ls_lake.txt`) |
| A7 | `DESCRIBE HISTORY` table Gold (v0 WRITE + 6 MERGE) | `results/part5_check3.log` |
| A8 | `kafka-consumer-groups.sh --describe` | `results/proofs/kafka_consumer_groups.txt`, `checkpoint_offsets.txt`, onglet Streaming (`06_*`) |
| A9 | Partie 6 : modèle, motifs, PageRank GraphX, rééquilibrage, comparaison, exports | `results/part6_*.txt`, `part6_network_*.png`, `mc ls local/lake/gold/graph_analysis/`, tableau de bord (`09_*`) |
