---
title: "Pedali.ma : plateforme Big Data de mobilité partagée"
subtitle: "Suivi des trajets en temps réel et analyse du réseau de stations avec Apache Spark, Kafka, GraphX et GraphFrames"
school: "École Marocaine des Sciences de l'Ingénieur"
module: "Écosystème Big Data 2 — 5e année"
author: "MOHAFID Yassine — BARKAT Aymane"
supervisor: "Pr. Mohammed SALIHOUN"
year: "Année universitaire 2026-2027"
date: "20 décembre 2026"
---

# 1. Introduction générale

## 1.1 Contexte et problématique

Pedali.ma est une entreprise fictive de vélos, vélos électriques et trottinettes en libre-service, présente à
Casablanca, Rabat, Marrakech et Tanger. Son application mobile et ses bornes reposent sur une API Spring Boot et une
base PostgreSQL, qui enregistrent chaque étape d'un trajet : réservation, déverrouillage, fin de trajet, annulation ou
signalement de panne.

L'entreprise souhaite disposer d'une vue analytique par ville, par station et par type de véhicule, actualisée presque en
temps réel, sans pour autant surcharger sa base transactionnelle. Elle veut aussi comprendre le fonctionnement de son
réseau : quelles stations sont les plus centrales, quels déplacements se répètent, et quelles stations se vident ou
saturent au point d'exiger un rééquilibrage de la flotte.

La problématique du projet est donc de construire, **à côté du système opérationnel et sans le remplacer**, une chaîne
analytique distribuée, fiable et reproductible, capable de traiter le flux des trajets et d'en tirer des indicateurs
exploitables.

## 1.2 Objectifs

Le projet doit produire une preuve de concept reproductible qui couvre l'ensemble du cycle de la donnée :

- **collecter** les événements de trajet dans Apache Kafka ;
- **traiter** ces événements de manière distribuée avec Apache Spark, d'abord en batch (RDD, DataFrame, SQL), puis en
  continu avec Structured Streaming ;
- **stocker** les résultats dans un lac de données organisé en couches Bronze, Silver et Gold ;
- **analyser** le réseau stations–trajets avec GraphFrames et GraphX ;
- **restituer** les indicateurs dans un tableau de bord d'exploitation ;
- **mesurer** le débit, la latence, les temps de requête et le comportement après une panne.

## 1.3 Données et scénarios simulés

Deux sources alimentent la plateforme. La première est le **flux des trajets** : un événement JSON par changement d'état
d'un trajet (`RESERVED`, `UNLOCKED`, `ENDED`, `CANCELLED`, `FAULT_REPORTED`), avec l'usager, le véhicule, les stations de
départ et d'arrivée, la durée, la distance, le prix et l'horodatage. La seconde est le **référentiel des 400 stations**
(`stations.json`) : identifiant, nom, ville, quartier, type de zone, capacité et coordonnées.

Le générateur `producer.py` reproduit volontairement des situations réelles. Environ 5 % des événements arrivent en
retard (de 1 à 15 minutes) et environ 2 % sont des doublons. Il injecte aussi quatre **scénarios métier**, que nos
traitements doivent retrouver sans qu'ils y soient codés en dur :

- des **flux pendulaires** : des zones résidentielles vers les zones d'emploi le matin, en sens inverse le soir ;
- une **station qui se vide** sans être réapprovisionnée (`S-CAS-073`, Hay Hassani) ;
- une **boucle touristique** à Marrakech (`S-MAR-004 → S-MAR-010 → S-MAR-014 → S-MAR-004`) ;
- un **véhicule défectueux** qui accumule les signalements de panne (`V-SC-0666`).

## 1.4 Organisation du rapport

Le chapitre 2 présente l'architecture et l'environnement technique. Les chapitres 3 à 8 suivent les six parties de
l'énoncé : mise en place du cluster, traitement batch avec les RDD, Spark SQL, Structured Streaming, pipeline de
production, puis analyse de graphes. Le chapitre 9 dresse le bilan, les limites et les perspectives. Les captures
d'écran et les sorties brutes exigées sont rassemblées dans un document séparé, l'**annexe de preuves**.

# 2. Architecture et environnement technique

## 2.1 Vue d'ensemble

La chaîne suit le schéma de la figure 1. Le générateur publie les événements dans le topic Kafka `trips`, découpé en
trois partitions. La clé de chaque message est l'identifiant du trajet : tous les événements d'un même trajet arrivent
donc dans la même partition, dans l'ordre. Un cluster Spark lit ce flux, le nettoie, l'enrichit et l'agrège, puis écrit
les résultats dans MinIO, un stockage objet compatible S3. L'analyse de graphes s'appuie sur les données nettoyées, et
le tableau de bord lit les tables Gold.

![Figure 1 — Architecture de la plateforme Pedali.ma](../results/captures/00_architecture.png)

## 2.2 Organisation du lac de données

Le bucket `lake` suit une architecture en médaillon à trois couches :

- **Bronze** conserve les données brutes, telles que reçues : l'historique en JSON (`bronze/history/`) et le flux Kafka
  en JSON (`bronze/trips_raw/`, partitionné par date d'ingestion) ;
- **Silver** contient les données dédoublonnées, typées et enrichies, au format Parquet, partitionnées par ville
  (`silver/trips_history/`) ou par ville et par date (`silver/trips_clean/`) ;
- **Gold** regroupe les indicateurs agrégés en Delta Lake (`gold/kpi_city_10min/`, `gold/kpi_city_sliding/`,
  `gold/user_sessions/`) ainsi que les tables et résultats de graphes (`gold/graph_input/`, `gold/graph_analysis/`).

Les checkpoints de Structured Streaming sont rangés dans `checkpoints/`, un dossier par requête.

## 2.3 Environnement et versions

L'environnement complet est décrit dans un seul fichier `docker-compose.yml` et se lance avec la commande
`docker compose up -d --build`. Toutes les dépendances JVM sont intégrées à une image Spark commune, ce qui évite tout
téléchargement au lancement.

<p class="tcap">Tableau 1 — Composants et versions</p>

| Composant | Version et rôle |
|---|---|
| Apache Spark | 3.5.3 (Scala 2.12.18, Java 17, Python 3.10), mode standalone : 1 Master et 2 Workers de 2 cœurs et 1 Go |
| Apache Kafka | 3.9.0 en mode KRaft (sans ZooKeeper), connecteur `spark-sql-kafka` 3.5.3 |
| MinIO | stockage objet S3, accès depuis Spark par S3A (`hadoop-aws` 3.3.4) |
| Delta Lake | `delta-spark` 3.2.1, compatible avec Spark 3.5 |
| GraphFrames / GraphX | GraphFrames 0.8.3-spark3.5-s_2.12 ; GraphX intégré à Spark |
| Restitution | Jupyter Lab 4.2.5 (driver Spark), tableau de bord Streamlit 1.39 |

Le poste de développement ne dispose que de 8 Go de RAM, dont environ 4 Go alloués à Docker. Les réglages mémoire ont
été choisis en conséquence (driver de 768 Mo, executors de 640 Mo) et un seul job Spark est exécuté à la fois.

# 3. Partie 1 — Mise en place du cluster et positionnement de Spark

## 3.1 Déploiement et vérification

Au démarrage, le conteneur `kafka-init` crée le topic `trips` avec trois partitions, et le client `mc` crée le bucket
`lake` puis y dépose le référentiel des stations. Une SparkSession créée depuis Jupyter et connectée au Master affiche
les informations suivantes : Spark **3.5.3**, master `spark://spark-master:7077`, `appName = pedali-part1-cluster` et
`sc.defaultParallelism = 4`, soit deux executors de deux cœurs. L'interface du Master liste bien deux Workers actifs
(figure 2).

![Figure 2 — Interface du Spark Master : deux Workers actifs, 4 cœurs et 2 Go au total](../results/captures/01_spark_master_ui.png)

## 3.2 Rôle des composants dans notre déploiement

- **Driver** : c'est le processus lancé dans le conteneur `jupyter`, en mode client. Il exécute notre programme,
  construit le graphe des opérations (DAG), le découpe en stages puis en tâches, planifie ces tâches et récupère les
  résultats des actions. Il héberge aussi l'interface Spark UI sur le port 4040.
- **Cluster Manager** : le Master standalone (`spark-master:7077`) connaît les ressources déclarées par les Workers et
  attribue des executors à chaque application. Il ne réalise lui-même aucun calcul.
- **Workers et Executors** : pour notre application, chaque Worker lance un executor de 2 cœurs et 640 Mo. Les
  executors exécutent les tâches sur leurs partitions, conservent les données mises en cache et échangent les données
  lors des shuffles. Le job de test répartit bien ses tâches sur les deux Workers.
- **SparkContext / SparkSession** : c'est le point d'entrée créé dans le driver. Il se connecte au Master, demande les
  executors, porte la configuration (accès S3A à MinIO, Delta Lake, journal d'événements) et crée les RDD et DataFrames.

## 3.3 Apports de Spark par rapport à MapReduce

Deux limites de MapReduce/Hadoop pèseraient directement sur ce projet.

1. **L'écriture sur disque entre chaque étape.** Un enchaînement MapReduce écrit ses résultats intermédiaires sur HDFS
   à la fin de chaque job. Or nos traitements enchaînent de nombreuses étapes : dédoublonnage, filtre, agrégations,
   jointure, et surtout le PageRank, qui itère vingt fois. Spark conserve les résultats intermédiaires en mémoire
   (`cache`) et regroupe les transformations étroites dans un même stage ; avec MapReduce, chaque itération du PageRank
   serait un job complet.
2. **Le traitement uniquement par lots.** MapReduce ne sait traiter que des lots, alors que Pedali a besoin
   d'indicateurs quasi temps réel. Structured Streaming réutilise le même moteur et la même API DataFrame en
   micro-batches, avec watermark, fenêtres et garantie exactly-once. Spark réunit en outre le SQL, le streaming et les
   graphes dans un seul moteur, là où l'écosystème Hadoop demande des outils distincts (Hive, Storm, Giraph).

# 4. Partie 2 — Traitement batch avec SparkCore (RDD)

## 4.1 Chargement et nettoyage

Le générateur, lancé en mode fichier, produit 50 000 événements répartis sur sept jours ; le fichier est copié dans
`lake/bronze/history/`. Nous le chargeons avec `sc.textFile`, puis chaque ligne est convertie par `json.loads`. Les
doublons sont éliminés avec un `reduceByKey` sur la clé `(trip_id, status)`, puis `filter` ne garde que les trajets
terminés (`ENDED`). Ce RDD, réutilisé par plusieurs calculs, est mis en cache. Sur les 50 000 lignes, il reste 49 045
événements uniques (955 doublons supprimés), dont **15 153 trajets terminés**.

## 4.2 Résultats

Le chiffre d'affaires par ville est obtenu avec `map` puis `reduceByKey`. La durée moyenne par ville et par type de
véhicule est calculée en un seul passage : `reduceByKey` additionne des paires (somme, nombre), puis `mapValues` effectue
la division ; une variante avec `aggregateByKey` donne le même résultat.

<p class="tcap">Tableau 2 — Chiffre d'affaires par ville et durée moyenne d'un trajet par type de véhicule</p>

| Ville | CA total (MAD) | Vélo | Vélo électrique | Trottinette |
|---|---:|---:|---:|---:|
| Casablanca | 117 039,95 | 28,2 min | 20,2 min | 21,0 min |
| Marrakech | 46 046,30 | 20,7 min | 14,6 min | 16,4 min |
| Rabat | 44 141,50 | 21,1 min | 15,6 min | 15,9 min |
| Tanger | 32 032,10 | 22,0 min | 14,6 min | 17,2 min |

Le top 5 des stations de départ, obtenu avec `takeOrdered`, est le suivant : S-MAR-010 (163 trajets), S-MAR-014 (162),
S-CAS-073 (161), S-MAR-004 (153) et S-CAS-006 (99). Deux scénarios injectés ressortent dès cette étape : les trois
stations de la boucle touristique et la station qui se vide occupent quatre des cinq premières places.

## 4.3 Lineage, DAG et shuffle

La méthode `toDebugString()` affiche deux `ShuffledRDD` : le premier provient du `reduceByKey` de dédoublonnage, le
second du `reduceByKey` d'agrégation. Chaque décalage `+-` marque une dépendance large, donc une frontière de stage. Le
job de la durée moyenne comporte ainsi **trois stages** (figure 3) : lecture, parsing et pré-agrégation du
dédoublonnage ; fin du dédoublonnage, filtre et pré-agrégation par (ville, véhicule) ; agrégation finale et
`mapValues`. Comme le RDD des trajets terminés est en cache, le premier stage est sauté (*skipped*).

![Figure 3 — DAG du job de la durée moyenne dans la Spark UI : trois stages, dont le premier est sauté grâce au cache](../results/captures/02_dag_partie2_job4.png)

Les **transformations** (`textFile`, `map`, `filter`, `reduceByKey`, `aggregateByKey`, `mapValues`, `values`, `cache`)
sont paresseuses : elles ne font qu'ajouter un nœud au DAG. Les **actions** (`count`, `collect`, `takeOrdered`)
déclenchent chacune un job sur le cluster.

Le **shuffle** provoqué par `reduceByKey` s'explique par la répartition des données : les paires d'une même clé sont
dispersées dans toutes les partitions. Chaque tâche combine d'abord localement ses valeurs (somme et compteur), puis
écrit des fichiers de shuffle partitionnés par hachage de la clé ; les tâches du stage suivant lisent ces blocs à
travers le réseau. Cette pré-agrégation locale réduit fortement le volume échangé, ce que `groupByKey` ne ferait pas.

## 4.4 Tolérance aux pannes

Un RDD ne stocke pas ses données mais sa « recette », le lineage : ses parents et la fonction appliquée. Si un executor
disparaît, le driver recalcule uniquement les partitions perdues en rejouant ce lineage depuis la source (le fichier
dans MinIO) ou depuis les fichiers de shuffle encore disponibles. Aucune réplication des données intermédiaires n'est
donc nécessaire.

# 5. Partie 3 — Spark SQL et DataFrames

## 5.1 Lecture avec schéma explicite et requêtes équivalentes

Les trajets et les stations sont lus avec un schéma explicite (`StructType`, avec `event_time` en `TimestampType`),
sans inférence. Cela évite une lecture complète supplémentaire du fichier et garantit des types maîtrisés. Le chiffre
d'affaires par ville, recalculé avec l'API DataFrame puis en SQL sur une vue temporaire, est **identique** à celui de la
Partie 2 : les deux syntaxes produisent le même plan Catalyst.

## 5.2 Jointure avec le référentiel des stations

La jointure des trajets terminés avec le référentiel, sur la station de départ, permet de calculer le nombre de trajets
et le chiffre d'affaires par type de zone et par ville (tableau 3). Le jeu nettoyé, enrichi du quartier, du type de
zone, de la tranche de durée et de la date, est ensuite écrit en Parquet dans `lake/silver/trips_history/`, partitionné
par ville.

<p class="tcap">Tableau 3 — Trois premières zones par ville (nombre de trajets / chiffre d'affaires en MAD)</p>

| Ville | 1re zone | 2e zone | 3e zone |
|---|---|---|---|
| Casablanca | résidentiel : 2 285 / 43 044 | centre d'affaires : 2 036 / 34 344 | gare : 684 / 11 883 |
| Marrakech | résidentiel : 744 / 13 133 | tourisme : 956 / 12 664 | centre d'affaires : 722 / 9 692 |
| Rabat | résidentiel : 835 / 13 548 | centre d'affaires : 821 / 11 882 | université : 373 / 5 343 |
| Tanger | résidentiel : 683 / 11 064 | centre d'affaires : 660 / 8 683 | université : 236 / 3 567 |

## 5.3 UDF Python et expression native

La tranche de durée `trip_band` (court : moins de 10 min ; moyen : 10 à 30 min ; long : plus de 30 min) a été calculée
de deux manières. Une **UDF Python** oblige à sérialiser chaque ligne de la JVM vers un processus Python, puis à
désérialiser le résultat ; elle reste opaque pour Catalyst, qui ne peut ni l'optimiser ni générer de code. L'expression
**`when/otherwise`** est au contraire native : Tungsten la compile dans le code généré du stage et elle s'exécute
entièrement dans la JVM. Sur environ 300 000 lignes, l'UDF prend **39,8 s** contre **6,7 s** pour l'expression native,
soit un facteur 6, pour un résultat identique.

## 5.4 Analyse du plan d'exécution

L'appel à `explain(True)` sur la jointure met en évidence les trois niveaux de plan :

- le **plan logique analysé** décrit une jointure interne `start_station = station_id` entre les trajets filtrés
  (`Filter(status = ENDED)` sur un `Deduplicate`) et la projection des stations, suivie d'une agrégation et d'un tri ;
- le **plan optimisé par Catalyst** applique le *predicate pushdown* (le filtre `status = ENDED` descend jusqu'à la
  lecture), le *column pruning* (seules 7 colonnes des trajets sur 13 et 2 des stations sur 8 sont lues), réécrit le
  `Deduplicate` en agrégation et ajoute un filtre `isnotnull(start_station)` avant la jointure ;
- le **plan physique** retient un **`BroadcastHashJoin`**. Le référentiel des stations (environ 70 Ko) est sous le seuil
  `spark.sql.autoBroadcastJoinThreshold` de 10 Mo : il est diffusé à chaque executor, et la jointure évite tout shuffle
  du côté des trajets. Lorsque la diffusion est désactivée, Spark choisit un `SortMergeJoin`, qui impose un échange et
  un tri de chaque côté. Le plan est encadré par l'exécution adaptative (AQE), qui fusionne les petites partitions.

## 5.5 Comparaison RDD, DataFrame et Dataset

<p class="tcap">Tableau 4 — Comparaison des trois API de Spark</p>

| | RDD | DataFrame | Dataset (Scala/Java) |
|---|---|---|---|
| Typage | objets du langage, sans schéma | lignes avec schéma, vérifié à l'exécution | objets typés, vérifiés à la compilation |
| Optimisation | aucune : le code utilisateur est opaque | Catalyst (réécritures, pushdown, choix de jointure) et Tungsten (génération de code, mémoire binaire) | Catalyst et Tungsten, via des encoders |
| En PySpark | fonctions exécutées dans des processus Python | exécution dans la JVM ; Python décrit seulement le plan | non disponible |

<p class="tcap">Tableau 5 — Temps mesurés sur le cluster de 4 cœurs</p>

| Mesure | RDD (Partie 2) | DataFrame / SQL (Partie 3) |
|---|---:|---:|
| Pipeline complet sans cache : lecture, dédoublonnage, CA par ville | 3,18 s | 3,16 s |
| Tranche de durée sur environ 300 000 lignes | — | UDF 39,8 s / `when` 6,7 s |
| Jointure avec les stations | — | broadcast 0,8 s / SortMerge 29,1 s |

À volume égal et sans cache, les deux API sont au même niveau sur ce petit fichier de 15 Mo, car le coût est dominé par
la lecture et le parsing du JSON. Les écarts importants viennent des optimisations : l'expression native est six fois
plus rapide que l'UDF, et le choix de la jointure diffusée divise le temps par 38. Sur un volume plus important,
l'avantage du DataFrame s'accentue grâce à la lecture colonnaire du Parquet, au pushdown et à l'absence de
sérialisation vers Python.

# 6. Partie 4 — Structured Streaming depuis Kafka

## 6.1 Requêtes mises en place

Le flux est lu avec `spark.readStream.format("kafka")` ; la fonction `from_json`, associée au schéma de la Partie 3,
transforme la valeur de chaque message en colonnes typées. Quatre requêtes s'exécutent en parallèle dans la même
session :

- l'affichage du flux brut dans la console, en mode `append` ;
- l'écriture du flux brut en JSON dans `lake/bronze/trips_raw/`, avec son propre checkpoint ;
- le comptage des trajets par ville et par statut, en mode `complete` ;
- un comptage par fenêtre de 5 minutes avec un watermark de 10 minutes, en mode `update`.

Avec un producteur réglé à 20 événements par seconde, chaque micro-batch de 10 secondes contient 180 à 210 événements et
s'exécute en 0,7 à 3,7 s en régime établi. Le premier batch de chaque requête est plus long (50 à 80 s), car il inclut
le démarrage des executors et la lecture de l'arriéré.

## 6.2 Watermark et événements en retard

Le watermark d'un micro-batch vaut le plus grand `event_time` observé jusqu'au batch précédent, moins 10 minutes. Nos
journaux montrent concrètement le sort d'un événement arrivé avec 15 minutes de retard :

```
[batch 1] T-61401301 RESERVED Rabat  event_time=13:27:06 arrivé=13:42:06 retard=15m00s
          watermark=13:31:54 -> IGNORÉ (event_time < watermark)
[batch 1] T-61401293 UNLOCKED Tanger event_time=13:32:37 arrivé=13:42:10 retard=9m33s
          watermark=13:31:54 -> accepté (encore au-dessus du watermark)
```

L'événement de 13:27:06 se situe sous le watermark de 13:31:54 : Spark l'exclut de l'agrégation fenêtrée et la fenêtre
13:25–13:30, déjà finalisée et dont l'état a été purgé, ne sera plus modifiée. L'événement en retard de 9 min 33 s
reste au-dessus du watermark : il est intégré et sa fenêtre est réémise en mode `update`. Sur la durée du test, 50
événements tardifs ont été ignorés et 76 acceptés. Ce compromis est volontaire : le watermark borne la mémoire de l'état
et garantit qu'une fenêtre finit par être close, au prix des événements trop tardifs.

## 6.3 Modèle d'exécution, déclencheurs et modes de sortie

Structured Streaming considère le flux comme une **table infinie** à laquelle chaque événement ajoute une ligne. Nous
écrivons sur cette table une requête DataFrame ordinaire (la **transformation**) ; à chaque déclenchement, le moteur
l'exécute de manière incrémentale sur les seules nouvelles lignes lues à la **source**, en conservant l'état nécessaire
(compteurs, fenêtres ouvertes), puis écrit la mise à jour dans le **sink**.

Avec `trigger(processingTime="10 seconds")`, un micro-batch démarre toutes les dix secondes et traite tous les offsets
disponibles : la latence est de l'ordre de la seconde et toutes les opérations sont permises, avec la garantie
exactly-once. Le mode `trigger(continuous="1 second")`, encore expérimental, traite chaque enregistrement dès son
arrivée (latence de l'ordre de la milliseconde), mais n'accepte que des projections et des filtres et ne garantit que
l'*at-least-once*. Pour des indicateurs fenêtrés, le micro-batch est donc le seul choix possible.

Les trois **modes de sortie** répondent à des besoins différents : `append` n'émet que les lignes définitives (flux brut
ou fenêtres closes par le watermark) ; `update` n'émet que les lignes modifiées depuis le batch précédent ; `complete`
réémet toute la table de résultat à chaque batch, ce qui ne convient qu'aux petites agrégations, puisque l'état n'est
jamais purgé.

# 7. Partie 5 — Pipeline de production Spark–Kafka

## 7.1 Chaîne de traitement

Le pipeline de production enchaîne quatre étapes. Un watermark de 10 minutes est d'abord posé sur `event_time`, puis
`dropDuplicatesWithinWatermark(["trip_id", "status"])` supprime les doublons ; cette variante de `dropDuplicates`,
apparue avec Spark 3.5, purge son état selon le watermark sans ajouter `event_time` à la clé. Une **jointure
stream-static** avec le référentiel diffusé ajoute ensuite le quartier, le type de zone et la tranche de durée. Le flux
enrichi est enfin écrit dans la couche **Silver**, en Parquet partitionné par ville et par date. Trois requêtes Gold
calculent les indicateurs fenêtrés (tableau 6).

<p class="tcap">Tableau 6 — Requêtes Gold du pipeline</p>

| Table Delta | Fenêtre et indicateurs, par ville | Écriture |
|---|---|---|
| `kpi_city_10min` | fenêtre fixe (*tumbling*) de 10 min : trajets terminés, CA, durée et distance moyennes | `update` + `MERGE` sur (ville, début de fenêtre) |
| `kpi_city_sliding` | fenêtre glissante de 10 min avançant de 5 min : taux de pannes et taux d'annulation | `update` + `MERGE` |
| `user_sessions` | `session_window` de 5 min d'inactivité par usager : durée et trajets enchaînés | `append`, seul mode accepté |

La table `kpi_city_10min` se relit en batch avec `spark.read.format("delta")`, et `DESCRIBE HISTORY` en liste les
versions : un `WRITE` à la création, puis un `MERGE` par micro-batch (versions 0 à 6).

## 7.2 Débit et latence

Le premier lancement démarre sur un arriéré de 10 000 messages : le batch 0 (5 000 lignes, démarrage compris) dure 77 s
et le batch 1 traite 113 lignes par seconde. En régime établi, après la reprise, la requête Silver traite **112 à 388
lignes par seconde**, soit 5 à 20 fois le débit du producteur. Les requêtes Gold, qui exécutent un `MERGE` Delta, sont
nettement plus lentes (150 à 185 s pour leur premier batch), car les quatre requêtes se partagent les quatre cœurs du
cluster.

## 7.3 Reprise après arrêt

Pour la reprise, nous avons arrêté le pipeline pendant l'écriture du batch 2 : la copie d'un fichier de métadonnées vers
MinIO a été interrompue, ce qui constitue une véritable panne. Le producteur a continué à publier pendant l'arrêt. Au
redémarrage, chaque requête reprend avec le même identifiant, lu dans son checkpoint, et un nouvel identifiant
d'exécution. Spark constate que `offsets/2` existe sans `commits/2` : il **rejoue le batch 2 avec exactement les mêmes
offsets** (1 135 lignes), puis rattrape l'arriéré. Le fichier `offsets/7` contient alors
`{"trips":{"2":12071,"1":12094,"0":11962}}`, ainsi que le watermark et la configuration figée.

Spark ne valide pas d'offsets dans Kafka. Un `StreamingQueryListener` recopie donc les offsets de fin de chaque
micro-batch dans des consumer groups dédiés : `kafka-consumer-groups.sh --describe` affiche ainsi des CURRENT-OFFSET
identiques, partition par partition, à ceux du checkpoint. Pour prouver l'absence de perte et de doublon, nous relisons
Kafka en batch sur la plage traitée et la comparons au contenu de Silver (tableau 7).

<p class="tcap">Tableau 7 — Comptages de contrôle avant l'arrêt et après la reprise</p>

| Contrôle | Avant l'arrêt (batch 1) | Après la reprise (batch 7) |
|---|---:|---:|
| Messages Kafka dans la plage traitée | 9 998 | 36 127 |
| Clés distinctes `(trip_id, status)` | 9 797 | 35 402 |
| Lignes dans Silver | 9 797 | 35 339 |
| **Doublons dans Silver** | **0** | **0** |
| Clés absentes de Silver | 0 | 63, toutes arrivées avec plus de 10 min de retard |
| **Pertes inexpliquées** | **0** | **0** |

Les 725 doublons injectés par le producteur sont tous supprimés. Les 63 clés absentes présentent toutes un retard
compris entre 10 et 15 minutes : elles ont été écartées volontairement par le watermark et ne constituent pas une perte.
Un contrôle final, mené sur 53 695 messages, confirme ces résultats : aucun doublon et aucune perte inexpliquée.

## 7.4 Garantie exactly-once

La garantie exactly-once de bout en bout repose sur trois éléments complémentaires :

1. **une source rejouable** : Kafka conserve les messages pendant sept jours et permet de les relire à partir de
   n'importe quel offset ;
2. **un checkpoint** : avant chaque micro-batch, le driver inscrit dans `offsets/<batchId>` la plage exacte qu'il va
   lire, puis écrit `commits/<batchId>` une fois le sink validé ; l'état des agrégations est versionné. Après une panne,
   le batch non validé est rejoué avec les mêmes offsets et le même état ;
3. **un sink idempotent ou transactionnel** : le sink fichier de Silver n'expose que les fichiers inscrits dans
   `_spark_metadata`, si bien qu'un batch rejoué n'ajoute pas de doublons ; le sink Delta enregistre l'identifiant de la
   requête et du batch dans son journal de transactions, et le `MERGE` sur (ville, début de fenêtre) réécrit les mêmes
   valeurs en cas de rejeu.

Un **sink console** ne peut pas offrir cette garantie : il n'a ni transaction ni mémoire des batches déjà affichés. Un
batch rejoué après une panne est donc réaffiché (*at-least-once*), et ce qui a été imprimé ne peut pas être annulé.

# 8. Partie 6 — Analyse de graphes avec GraphFrames et GraphX

## 8.1 Modélisation du graphe

Les **sommets** sont les stations (identifiant, nom, ville, quartier, type de zone, capacité, coordonnées). Les
**arêtes** sont orientées de la station de départ vers la station d'arrivée et agrégées par couple de stations : nombre
de trajets, durée et distance moyennes, et nombre de trajets par période (matin de 6 h à 10 h, soir de 16 h à 20 h,
journée le reste du temps). Les arêtes orphelines, qui mènent à des stations décommissionnées, sont exclues, et les
boucles (départ égal à l'arrivée) sont conservées à part. Pour GraphX, chaque station reçoit un identifiant numérique
(`VertexId`) unique.

À partir de la couche Silver, le graphe compte **400 sommets et 10 895 arêtes**, qui portent 14 921 trajets ; 23 trajets
orphelins ont été exclus et 209 boucles traitées à part. Les contrôles confirment qu'il ne reste aucune arête orpheline
et qu'aucune arête ne relie deux villes. GraphX trouve d'ailleurs quatre composantes connexes, une par ville. À
Casablanca, la station `S-CAS-073` forme à elle seule une composante fortement connexe : elle n'a **aucune arrivée**.

## 8.2 Motifs de déplacement

La méthode `find()` de GraphFrames permet de rechercher des motifs structurels (tableau 8).

<p class="tcap">Tableau 8 — Motifs recherchés avec GraphFrames</p>

| Motif | Résultat | Interprétation |
|---|---|---|
| Aller-retour `(a)-[e1]->(b); (b)-[e2]->(a)` | 2 128 paires | En tête, Jemaa el-Fna ↔ Palais Bahia (129 trajets) ; ensuite des paires de stations d'une même gare ou d'un même quartier d'affaires. |
| Boucle de trois stations, au moins 3 trajets par arête | 61 boucles | La première, **Jemaa el-Fna → Jardin Majorelle → Palais Bahia**, compte au moins 127 trajets par arête ; la deuxième n'en a que 5. |
| Corridors très fréquentés (au-delà du 99e percentile) | 205 arêtes | Les trois arêtes de la boucle touristique, puis `S-CAS-073 → Hay Hassani 15`, puis des liaisons entre gares et centres d'affaires. |

La boucle touristique se détache donc nettement de tous les autres motifs, comme le montre la carte du réseau de
Marrakech (figure 4).

![Figure 4 — Réseau de Marrakech : la taille d'une station est proportionnelle à son PageRank et l'épaisseur d'une arête au nombre de trajets](../results/part6_network_Marrakech.png)

## 8.3 Centralité et flux pendulaires

Les stations de plus fort degré sont les gares de Casablanca (Casa-Port 03 compte 131 voisins). Le **PageRank**, calculé
sur 20 itérations avec une probabilité de réinitialisation de 0,15, place en tête **Rabat-Agdal (2,20)**, puis Casa-Port 03
(2,09), Casa-Port 02, Rabat-Ville 02 et la gare de Marrakech : neuf des dix premières stations sont des gares ou des
centres d'affaires. Le PageRank pondéré par le nombre de trajets, calculé avec GraphX sur le multigraphe, fait entrer
dans le top 10 les trois stations de la boucle touristique ; sa corrélation de Spearman avec le PageRank classique vaut
0,938.

Les **flux pendulaires** apparaissent clairement lorsque l'on compare les trajets des zones résidentielles vers les zones
d'emploi et le sens inverse : 1 436 contre 165 le matin (ratio 8,7), 383 contre 1 517 le soir (ratio 0,25) et 911 contre
679 en journée. Sur les huit jours, les stations d'emploi gagnent 1 212 véhicules le matin et en perdent 1 159 le soir.

Le PageRank mesure l'**attractivité** d'une station et son rôle de **correspondance** : une station obtient un score
élevé si elle reçoit des trajets de stations elles-mêmes bien reliées. Cette mesure a toutefois des limites : la
version classique ignore le poids des arêtes, elle ne tient compte ni des durées ni des heures, elle est sensible aux
scénarios artificiels, et une station centrale n'est pas forcément déséquilibrée. Dans notre démarche, la centralité
sert donc seulement à prioriser.

## 8.4 Recommandations de rééquilibrage

Une station est signalée lorsque son **solde net journalier par période** (arrivées moins départs), rapporté à sa
capacité, dépasse **0,10** en valeur absolue. Un premier seuil de 0,25 ne faisait ressortir que `S-CAS-073`. La
priorité combine ce ratio et la racine du PageRank relatif dans la ville ; pour une station à réapprovisionner, nous
utilisons le PageRank du graphe inversé, qui mesure son importance comme point de départ. Avec le PageRank classique,
`S-CAS-073`, qui ne reçoit aucun trajet, n'arrivait qu'en cinquième position.

Le résultat comprend **73 couples station × période à traiter : 45 à réapprovisionner et 28 à délester**. Le profil
horaire confirme le scénario pendulaire : 38 stations, presque toutes résidentielles, sont à réapprovisionner le matin, et
23 sont à délester le soir.

<p class="tcap">Tableau 9 — Stations prioritaires (extrait)</p>

| Priorité | Ville | Période | Station | Solde par jour | Capacité | Ratio | Action |
|---:|---|---|---|---:|---:|---:|---|
| 0,623 | Casablanca | journée | S-CAS-073 Hay Hassani | −8,63 | 20 | −0,43 | réapprovisionner |
| 0,415 | Casablanca | soir | S-CAS-073 Hay Hassani | −5,75 | 20 | −0,29 | réapprovisionner |
| 0,407 | Casablanca | matin | S-CAS-073 Hay Hassani | −5,63 | 20 | −0,28 | réapprovisionner |
| 0,233 | Casablanca | journée | S-CAS-045 Maarif 03 | +3,13 | 16 | +0,20 | délester |
| 0,211 | Marrakech | soir | S-MAR-058 Massira 02 | +2,75 | 12 | +0,23 | délester |

Chaque recommandation est motivée par le corridor qui explique le déséquilibre. Les **89 mouvements de camion** proposés
sont appariés de façon gloutonne, par priorité décroissante, dans la même ville et la même période : une station à
réapprovisionner est servie d'abord par les stations à délester les plus proches, puis par les stations en excédent,
enfin par le dépôt. Sur 113 véhicules déplacés par jour, 24 proviennent de stations à délester, 82 de stations
excédentaires et 7 seulement du dépôt ; un transfert parcourt en moyenne 3,8 km.

## 8.5 Comparaison GraphX / GraphFrames

Sur le même graphe, les degrés entrants, sortants et pondérés sont **identiques** pour les 400 stations. Les PageRank
coïncident également : écart maximal de 1,25·10⁻⁹ après normalisation, corrélations égales à 1 et top 10 identique. Ce
résultat est attendu, puisque `GraphFrame.pageRank` convertit le graphe en `Graph` GraphX et appelle la même
implémentation.

<p class="tcap">Tableau 10 — Temps d'exécution comparés (plusieurs exécutions, cluster de 4 cœurs partagé)</p>

| Étape | GraphFrames (PySpark) | GraphX (Scala) |
|---|---:|---:|
| Degrés | 2,8 à 5,0 s | 2,4 s |
| PageRank, 20 itérations | 13,7 à 21,5 s | 6,7 s (pondéré : 8,0 s) |
| Motifs aller-retour / boucle de trois stations | 1,4 à 3,5 s / 2,0 s | pas d'équivalent direct |
| Composantes connexes / fortement connexes | — | 0,6 s / 3,8 s |
| Plus courts chemins vers la gare principale | — | 0,7 s (1,3 à 1,6 saut en moyenne) |

GraphX est deux à trois fois plus rapide sur le PageRank, car il évite la conversion entre DataFrame et RDD ainsi que les
échanges entre Python et la JVM. GraphFrames est en revanche plus expressif : un motif s'écrit en une ligne, alors que
GraphX demanderait d'écrire à la main des `aggregateMessages` ou des jointures de triplets, et le résultat est un
DataFrame directement exploitable. En résumé, GraphFrames convient à l'exploration et à la recherche de motifs, GraphX
aux algorithmes itératifs sur de grands graphes.

## 8.6 Restitution, versions et lancement

Tous les résultats sont écrits en Parquet dans `lake/gold/graph_analysis/`, partitionnés par type de résultat puis par
ville (motifs, degrés, soldes nets, PageRank, composantes, plus courts chemins, recommandations et mouvements). Une
carte par ville est produite dans `results/` et le tableau de bord Streamlit présente ces indicateurs aux côtés des KPI
Gold de la Partie 5.

Le projet utilise Spark 3.5.3, Scala 2.12.18 et Java 17. Le jar GraphFrames `0.8.3-spark3.5-s_2.12` est placé dans
`/opt/spark/jars` et ajouté au `PYTHONPATH`, puisqu'il contient aussi le module Python ; l'équivalent sans image dédiée
est l'option `--packages graphframes:graphframes:0.8.3-spark3.5-s_2.12`. Le code GraphX en Scala est exécuté sur le
cluster avec `spark-shell -i` par le script `graphx/run_graphx.sh` ; une version compilée avec sbt est également fournie.

# 9. Conclusion et perspectives

## 9.1 Bilan

La chaîne analytique fonctionne de bout en bout sur un poste de 8 Go : génération des événements, ingestion dans Kafka,
traitements batch et streaming, lac de données Bronze, Silver et Gold, analyse du réseau avec deux moteurs de graphes et
restitution dans un tableau de bord. La garantie exactly-once n'est pas seulement affirmée : elle est vérifiée en
relisant Kafka et en comptant les lignes de la couche Silver. Enfin, les quatre scénarios injectés sont retrouvés par
l'analyse : la station qui se vide est la première priorité de rééquilibrage, la boucle touristique est le premier motif
à trois stations, le ratio pendulaire s'inverse entre le matin (8,7) et le soir (0,25), et le véhicule défectueux
concentre 31 signalements de panne, contre 3 au plus pour les autres véhicules.

## 9.2 Limites

- **Données synthétiques** : les distributions suivent nos hypothèses de génération et les scénarios sont nets par
  construction ; sur des données réelles, les signaux seraient plus bruités et les seuils devraient être recalibrés.
- **Ressources limitées** : avec quatre cœurs et 2 Go pour les executors, les requêtes Gold utilisant `MERGE` sont lentes
  et un seul job peut s'exécuter à la fois.
- **Absence de haute disponibilité** : un seul broker Kafka (facteur de réplication 1) et un seul nœud MinIO ; en
  production, il faudrait au moins trois brokers et un MinIO distribué.
- **Petits fichiers** : chaque micro-batch ajoute des fichiers Parquet dans Silver, qu'il faudrait compacter
  régulièrement.
- **Sessions** : une session n'est écrite qu'après 5 minutes d'inactivité, une fois le watermark dépassé ; si le flux
  s'arrête, les dernières sessions ne sont jamais émises.
- **Rééquilibrage statique** : les recommandations reposent sur des moyennes historiques et ignorent le stock réel des
  stations, la capacité des camions et l'ordre des tournées.
- **Sécurité** : les identifiants MinIO sont en clair et Kafka comme MinIO fonctionnent sans chiffrement ni contrôle
  d'accès, ce qui n'est acceptable qu'en environnement local.

## 9.3 Perspectives

Plusieurs évolutions prolongeraient naturellement ce travail : publier l'occupation des bornes dans un second topic
afin de déclencher des alertes de rééquilibrage en temps réel à partir du stock réel ; passer la couche Silver en Delta
Lake pour la compacter avec `OPTIMIZE` ; orchestrer les traitements batch avec un ordonnanceur ; enfin, exposer les
tables Gold au tableau de bord par un moteur SQL (Spark Thrift Server ou Trino) plutôt que par lecture directe des
fichiers.

# Annexe — Captures et preuves

Les captures d'écran et sorties exigées par l'énoncé sont rassemblées dans le document séparé
**Annexe_Preuves_Pedali.pdf**. Les images sont disponibles dans `results/captures/` et les sorties texte dans
`results/` ; le code source est publié sur https://github.com/Louajimo50/pedali-bigdata.

<p class="tcap">Tableau 11 — Correspondance entre les preuves demandées et l'annexe</p>

| Réf. | Preuve demandée | Contenu de l'annexe |
|---|---|---|
| A1 | Spark Master UI avec les deux Workers actifs | capture de l'interface du Master et sortie de la Partie 1 |
| A2 | Bucket `lake` dans MinIO | taille de chaque couche du bucket et description du topic Kafka |
| A3 | DAG et stages (Parties 2 et 3) | DAG des jobs dans le Spark History Server |
| A4 | Sortie de `explain(True)` | plans logique, optimisé et physique, graphes SQL des deux jointures |
| A5 | Sink console avec plusieurs micro-batches | micro-batches successifs, journal des retards, onglet Structured Streaming |
| A6 | `mc ls --recursive local/lake/` | extrait des couches Bronze, Silver et Gold |
| A7 | `DESCRIBE HISTORY` de la table Gold | versions 0 (WRITE) à 6 (MERGE) |
| A8 | `kafka-consumer-groups.sh --describe` | consumer groups, offsets du checkpoint, comptages de reprise |
| A9 | Partie 6 | modèle du graphe, motifs, PageRank GraphX, rééquilibrage, comparaison, exports, cartes et tableau de bord |
