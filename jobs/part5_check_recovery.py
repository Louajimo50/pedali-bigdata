# %% [markdown]
# # Partie 5 - Preuve de reprise sans perte ni doublon + lecture de la table Delta Gold
#
#     docker compose exec jupyter spark-submit /opt/pedali/jobs/part5_check_recovery.py
#
# 1. Affiche le contenu du checkpoint (offsets/<batchId>, commits/<batchId>) de la requete Silver.
# 2. Relit en batch, dans Kafka, exactement la plage d'offsets deja traitee (0 -> offsets du dernier
#    batch commite), la dedoublonne et la compare a la couche Silver :
#       - doublons (trip_id, status) dans Silver : doit etre 0
#       - cles presentes dans Kafka mais absentes de Silver : doivent toutes etre des evenements
#         arrives avec plus de 10 min de retard (ecartes par le watermark), aucune autre perte.
# 3. Relit la table Delta Gold et affiche DESCRIBE HISTORY.
# Le resultat est ajoute a results/part5_recovery.log (lancer avant l'arret et apres la reprise).

# %%
import json
import re
import time

from pyspark.sql import functions as F

from common import (CHECKPOINTS, GOLD, KAFKA_BOOTSTRAP, RESULTS, SILVER, TOPIC, TRIP_SCHEMA, banner,
                    get_spark, hadoop_cat, hadoop_ls)

spark = get_spark("pedali-part5-check")
log_lines = [f"===== verification {time.strftime('%Y-%m-%d %H:%M:%S')} ====="]


def log(msg=""):
    print(msg, flush=True)
    log_lines.append(str(msg))


# %% [markdown]
# ## 1. Checkpoint de la requete Silver

# %%
ck = f"{CHECKPOINTS}/silver_trips_clean"
banner(f"Checkpoint {ck}")
offsets = [p for p, _ in hadoop_ls(spark, f"{ck}/offsets") if re.search(r"/\d+$", p)]
commits = [p for p, _ in hadoop_ls(spark, f"{ck}/commits") if re.search(r"/\d+$", p)]
if not commits:
    raise SystemExit("Aucun batch commite : lancer d'abord part5_pipeline.py")
last_commit = max(int(p.rsplit("/", 1)[1]) for p in commits)
log(f"batches dans offsets/ : {len(offsets)} | dans commits/ : {len(commits)} | dernier batch commite : {last_commit}")
for bid in sorted({last_commit - 1, last_commit} - {-1}):
    content = hadoop_cat(spark, f"{ck}/offsets/{bid}")
    log(f"--- offsets/{bid} ---\n{content}")
end_offsets = json.loads(hadoop_cat(spark, f"{ck}/offsets/{last_commit}").splitlines()[-1])
log(f"offsets de fin traites (par partition) : {end_offsets}")

# %% [markdown]
# ## 2. Kafka (plage traitee) vs Silver

# %%
banner("Comptages Kafka vs Silver")
kafka = (spark.read.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
         .option("subscribe", TOPIC)
         .option("startingOffsets", "earliest")
         .option("endingOffsets", json.dumps(end_offsets))
         .load()
         .select(F.from_json(F.col("value").cast("string"), TRIP_SCHEMA).alias("t"),
                 F.col("timestamp").alias("kafka_ts"))
         .select("t.*", "kafka_ts")
         .withColumn("delay_s", F.col("kafka_ts").cast("long") - F.col("event_time").cast("long")))
kafka.cache()
n_kafka = kafka.count()
kafka_keys = kafka.groupBy("trip_id", "status").agg(F.max("delay_s").alias("delay_s"),
                                                     F.min("event_time").alias("event_time"))
n_kafka_distinct = kafka_keys.count()

silver = spark.read.parquet(f"{SILVER}/trips_clean")     # ne lit que les fichiers commites (_spark_metadata)
n_silver = silver.count()
n_silver_distinct = silver.select("trip_id", "status").distinct().count()

missing = kafka_keys.join(silver.select("trip_id", "status"), ["trip_id", "status"], "left_anti")
n_missing = missing.count()
n_missing_late = missing.filter("delay_s > 600").count()
extra = silver.select("trip_id", "status").distinct().join(kafka_keys, ["trip_id", "status"], "left_anti").count()

log(f"messages Kafka dans la plage traitee        : {n_kafka}")
log(f"  dont cles distinctes (trip_id, status)    : {n_kafka_distinct}  (doublons producteur : {n_kafka - n_kafka_distinct})")
log(f"lignes dans Silver                          : {n_silver}")
log(f"  cles distinctes dans Silver               : {n_silver_distinct}")
log(f"  DOUBLONS dans Silver                      : {n_silver - n_silver_distinct}")
log(f"cles Kafka absentes de Silver               : {n_missing}")
log(f"  dont arrivees avec > 10 min de retard     : {n_missing_late}  (ecartees par le watermark)")
log(f"  PERTES inexpliquees                       : {n_missing - n_missing_late}")
log(f"cles dans Silver absentes de Kafka          : {extra}")
ok = (n_silver == n_silver_distinct) and (n_missing == n_missing_late) and extra == 0
log("RESULTAT : " + ("OK - aucune perte, aucun doublon" if ok else "ECART A ANALYSER"))
if n_missing:
    log("exemples d'evenements ecartes par le watermark :")
    for r in missing.orderBy(F.desc("delay_s")).limit(5).collect():
        log(f"   {r.trip_id} {r.status:<15} event_time={r.event_time} retard={r.delay_s // 60} min {r.delay_s % 60} s")

banner("Silver : repartition par ville / date / statut")
silver.groupBy("city", "date").count().orderBy("city", "date").show(50, truncate=False)

# %% [markdown]
# ## 3. Gold : table Delta des KPI tumbling 10 min + DESCRIBE HISTORY

# %%
banner("Gold : lake/gold/kpi_city_10min (Delta)")
gold_path = f"{GOLD}/kpi_city_10min"
gold = spark.read.format("delta").load(gold_path)
gold.orderBy(F.desc("window_start"), "city").show(16, truncate=False)
log(f"lignes Gold kpi_city_10min : {gold.count()}")

banner("DESCRIBE HISTORY")
hist = spark.sql(f"DESCRIBE HISTORY delta.`{gold_path}`")
hist.select("version", "timestamp", "operation", "operationParameters", "operationMetrics").show(15, truncate=60)
for r in hist.select("version", "timestamp", "operation").limit(10).collect():
    log(f"  v{r.version:<4} {r.timestamp} {r.operation}")

for name in ["kpi_city_sliding", "user_sessions"]:
    try:
        df = spark.read.format("delta").load(f"{GOLD}/{name}")
        banner(f"Gold : {name} ({df.count()} lignes)")
        order = "window_start" if "window_start" in df.columns else "session_start"
        df.orderBy(F.desc(order)).show(8, truncate=False)
    except Exception as exc:
        print(f"{name} pas encore disponible : {exc.__class__.__name__}")

with open(RESULTS / "part5_recovery.log", "a", encoding="utf-8") as f:
    f.write("\n".join(log_lines) + "\n\n")
print(f"-> {RESULTS / 'part5_recovery.log'}")
spark.stop()
