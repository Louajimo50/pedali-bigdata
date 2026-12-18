# Pedali.ma — Plateforme Big Data de mobilité partagée

Projet Écosystème Big Data 2 — 5e année EMSI — 2026-2027 · Binôme : **MOHAFID Yassine — BARKAT Aymane**

**Livrables** : [rapport final du projet (PDF)](livraison/Rapport_Pedali_Final.pdf) · [rapport du jalon 2 (PDF)](livraison/Rapport_Jalon2_Pedali.pdf) ·
[annexe des captures et preuves (PDF)](livraison/Annexe_Preuves_Pedali.pdf) ·
présentation de soutenance ([PDF](livraison/Presentation_Soutenance_Pedali.pdf), [PowerPoint avec notes](livraison/Presentation_Soutenance_Pedali.pptx)) ·
[source du rapport](rapport/rapport.md) · captures d'écran dans [results/captures/](results/captures/)

Preuve de concept reproductible : suivi des trajets en temps réel et analyse du réseau de stations
avec **Apache Kafka, Spark (Core, SQL, Structured Streaming), Delta Lake, GraphFrames et GraphX**.

```
producer.py ──► Kafka (topic trips, 3 partitions) ──► Spark Structured Streaming ──► MinIO (lake/)
                                                                                     bronze/ ─► silver/ ─► gold/
                                                         GraphFrames (PySpark) + GraphX (Scala) ─┘
                                                                         tableau de bord (Streamlit) ◄┘
```

## 1. Versions

| Composant | Version | Remarque |
|---|---|---|
| Apache Spark | 3.5.3 (Scala 2.12, Java 17, Python 3.10) | image `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu` |
| Mode cluster | standalone : 1 Master + 2 Workers (2 cœurs, 1 Go chacun) | |
| Apache Kafka | 3.9.0, mode KRaft (sans ZooKeeper) | image `apache/kafka:3.9.0` |
| spark-sql-kafka | 3.5.3 (kafka-clients 3.4.1) | |
| Delta Lake | delta-spark 3.2.1 | compatible Spark 3.5.x |
| GraphFrames | 0.8.3-spark3.5-s_2.12 | jar + module Python (le jar est ajouté au `PYTHONPATH`) |
| GraphX | intégré à Spark 3.5.3 (Scala 2.12.18) | lancé via `spark-shell -i` |
| MinIO | 2025-07-23 | image `bitnamilegacy/minio` (les images `minio/minio` ne sont plus distribuées) |
| hadoop-aws / aws-sdk | 3.3.4 / 1.12.262 | accès S3A à MinIO |
| Jupyter Lab | 4.2.5 (+ jupytext) | les scripts `jobs/*.py` s'ouvrent comme des notebooks |
| Tableau de bord | Streamlit 1.39, deltalake 0.21 | |

Toutes les dépendances JVM sont intégrées à l'image `pedali/spark` (pas de `--packages` au lancement)
et configurées dans [docker/spark/spark-defaults.conf](docker/spark/spark-defaults.conf) (S3A, Delta, event log).

## 2. Prérequis

- Docker Desktop avec **au moins 4 Go de RAM** alloués (6 Go conseillés) ;
- ports libres : 4040-4042, 7077, 8080-8082, 8501, 8888, 9000, 9001, 9094, 18080 ;
- Python 3 sur la machine hôte uniquement pour régénérer `data/stations.json` (facultatif : le fichier est fourni).

> **Windows / Git Bash** : faire `export MSYS_NO_PATHCONV=1` avant les commandes `docker compose exec ... /opt/...`,
> sinon Git Bash réécrit les chemins `/opt/...`. PowerShell n'a pas ce problème.

## 3. Démarrage

```bash
docker compose up -d --build        # 1re fois : ~5 min (construction de l'image Spark)
docker compose ps                   # kafka (healthy), kafka-init (Exited 0), les autres Up
```

| Interface | URL |
|---|---|
| Spark Master (2 Workers actifs) | http://localhost:8080 |
| Spark UI du driver en cours (DAG, stages, SQL, Structured Streaming) | http://localhost:4040 |
| Spark History Server (DAG des jobs terminés) | http://localhost:18080 |
| Console MinIO (minioadmin / minioadmin) | http://localhost:9001 |
| Jupyter Lab (jeton `pedali`) | http://localhost:8888/?token=pedali |
| Tableau de bord d'exploitation | http://localhost:8501 |

Au démarrage, `kafka-init` crée le topic `trips` (3 partitions) et `mc` crée le bucket `lake` et y dépose
`ref/stations/stations.json`.

## 4. Exécution partie par partie

Tous les jobs tournent dans le conteneur `jupyter` (driver en mode client), sur le cluster `spark://spark-master:7077`.
Les sorties texte et CSV sont écrites dans [results/](results/).

```bash
# Partie 1 - cluster : version, master, appName, defaultParallelism, bucket, topic
docker compose exec jupyter spark-submit /opt/pedali/jobs/part1_cluster.py

# Partie 2 - RDD : générer l'historique (50 000 événements) et le copier dans lake/bronze/history/
./scripts/load_history.sh
docker compose exec jupyter spark-submit /opt/pedali/jobs/part2_rdd.py

# Partie 3 - DataFrames / SQL / UDF / explain / Silver Parquet partitionné par ville
docker compose exec jupyter spark-submit /opt/pedali/jobs/part3_sql.py

# Parties 4 et 5 - temps réel : laisser tourner le producteur dans un terminal dédié
docker compose exec jupyter python /opt/pedali/producer/producer.py --mode kafka --rate 20

# Partie 4 - Structured Streaming (console append/complete, Bronze JSON, watermark)
docker compose exec jupyter spark-submit /opt/pedali/jobs/part4_streaming.py --duration 300

# Partie 5 - pipeline de production (Silver Parquet + Gold Delta), Ctrl+C ou --duration pour arrêter
docker compose exec jupyter spark-submit /opt/pedali/jobs/part5_pipeline.py
#   reprise après panne : arrêter, attendre 2 min (producteur actif), relancer la même commande, puis
docker compose exec jupyter spark-submit /opt/pedali/jobs/part5_check_recovery.py   # comptages + DESCRIBE HISTORY
./scripts/proofs.sh                                                                 # kafka-consumer-groups, mc ls, offsets

# Partie 6 - graphes
docker compose exec jupyter spark-submit /opt/pedali/jobs/part6_graphframes.py      # motifs, soldes, PageRank, rééquilibrage
docker compose exec jupyter bash /opt/pedali/graphx/run_graphx.sh                   # GraphX en Scala (spark-shell)
docker compose exec jupyter spark-submit /opt/pedali/jobs/part6_compare.py          # GraphX vs GraphFrames
docker compose exec jupyter spark-submit /opt/pedali/jobs/part6_visualize.py        # PNG du réseau par ville
```

### Le générateur `producer/producer.py`

| Option | Rôle |
|---|---|
| `--mode file --n 50000` | écrit `data/trips_history.jsonl` (7 jours simulés, du 9 au 15/11/2026) |
| `--mode kafka --rate 20` | publie ~20 événements/s dans `trips` (clé = `trip_id`, donc tous les événements d'un trajet vont dans la même partition) |
| `--speed 10` | accélère le temps simulé en mode Kafka : un trajet de 20 min se termine en 2 min |
| `--late-demo-every 120` | toutes les 120 s, un événement arrive avec exactement 15 min de retard (démo du watermark) |
| `--bootstrap localhost:9094` | pour lancer le producteur depuis la machine hôte |

Cas réels simulés : ~5 % d'événements en retard (1 à 15 min), ~2 % de doublons (`trip_id` + `status`), et les scénarios
décrits dans [data/scenarios.json](data/scenarios.json) :

- flux pendulaires (résidentiel → centres d'affaires, gares, universités de 7 h à 9 h, sens inverse de 17 h à 19 h) ;
- station `S-CAS-073` (Hay Hassani) qui se vide ;
- boucle touristique `S-MAR-004 → S-MAR-010 → S-MAR-014 → S-MAR-004` (Jemaa el-Fna → Majorelle → Bahia) ;
- véhicule `V-SC-0666` qui accumule les pannes ;
- quelques trajets vers des stations décommissionnées (`S-XXX-9xx`), soit des arêtes orphelines à exclure.

## 5. Organisation du lac (bucket `lake`)

```
lake/
  ref/stations/stations.json                    référentiel statique (400 stations)
  bronze/history/trips_history.jsonl            historique batch (Partie 2)
  bronze/trips_raw/ingest_date=.../             JSON bruts tels que lus dans Kafka (Partie 4)
  silver/trips_history/city=.../                Parquet nettoyé et enrichi (Partie 3)
  silver/trips_clean/city=.../date=.../         Parquet temps réel dédoublonné et enrichi (Partie 5)
  gold/kpi_city_10min/                          Delta : fenêtre tumbling 10 min par ville
  gold/kpi_city_sliding/                        Delta : fenêtre glissante 10/5 min, taux de pannes et d'annulation
  gold/user_sessions/                           Delta : session_window 5 min par usager
  gold/graph_input/{vertices,edges,...}         tables du graphe (entrée de GraphX)
  gold/graph_analysis/result_type=.../city=.../ résultats GraphFrames (gf_*) et GraphX (gx_*), rééquilibrage
  checkpoints/{bronze_trips_raw,silver_trips_clean,gold_*}/   checkpoints Structured Streaming
```

`docker compose exec mc mc ls --recursive local/lake/` affiche l'ensemble.

## 6. Arborescence du dépôt

```
docker-compose.yml          Kafka KRaft, Spark Master + 2 Workers, History Server, MinIO, mc, Jupyter, dashboard
docker/spark/               image Spark commune (Dockerfile, spark-defaults.conf, log4j2, requirements)
data/                       generate_stations.py, stations.json (400 lignes), scenarios.json
producer/producer.py        générateur d'événements (modes file et kafka)
jobs/common.py              chemins, schémas StructType, SparkSession, mesures de temps
jobs/part1_cluster.py … part6_visualize.py   un script par partie (ouvrables comme notebooks via jupytext)
graphx/                     PedaliGraphX.scala (GraphX), run_graphx.sh (spark-shell), build.sbt (spark-submit)
dashboard/app.py            tableau de bord Streamlit (lit Gold Delta et Parquet dans MinIO)
scripts/                    load_history.sh, proofs.sh (captures en ligne de commande)
rapport/rapport.md          rapport (réponses théoriques et résultats), source du PDF
livraison/                  rapport final et annexe de preuves en PDF, scripts qui les génèrent (build_rapport.py, build_annexe.py)
results/captures/           captures d'écran : Spark Master, DAG, plans SQL, Structured Streaming, tableau de bord
results/                    sorties des jobs (tableaux, explain, journaux, PNG, preuves)
```

## 7. Notes techniques

- **GraphFrames en PySpark** : le jar `graphframes-0.8.3-spark3.5-s_2.12.jar` est copié dans `/opt/spark/jars`
  (côté JVM) et ajouté au `PYTHONPATH` (le jar contient le module Python `graphframes`). Équivalent sans image dédiée :
  `pyspark --packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 --repositories https://repos.spark-packages.org`.
- **GraphX en Scala** : `run_graphx.sh` concatène `PedaliGraphX.scala` et un appel `PedaliGraphX.run(spark)`, puis exécute
  le tout avec `spark-shell -i` sur le cluster (aucune compilation nécessaire). Avec sbt : `cd graphx && sbt package`,
  puis `spark-submit --class PedaliGraphX target/scala-2.12/pedali-graphx_2.12-1.0.jar`.
- **Exactly-once** : sources Kafka rejouables, offsets et état dans `checkpoints/`, sink fichier Silver transactionnel
  (`_spark_metadata`), sinks Gold en Delta (append transactionnel, ou `MERGE` idempotent en mode update).
- **Consumer groups** : Spark ne commite pas d'offsets dans Kafka. Un `StreamingQueryListener` recopie les offsets de fin
  de chaque micro-batch dans les groupes `pedali-<requête>`, ce qui permet de les comparer avec
  `kafka-consumer-groups.sh --describe`.
- **Mémoire** : réglages prévus pour environ 4 Go alloués à Docker (driver 768 Mo, executors 640 Mo). Avec plus de RAM,
  augmenter `--memory` des workers et `spark.executor.memory`.

## 8. Arrêt / remise à zéro

```bash
docker compose down            # arrêt (les données MinIO et Kafka sont conservées dans des volumes)
docker compose down -v         # arrêt et suppression des volumes (lac, topic, event logs)
```
