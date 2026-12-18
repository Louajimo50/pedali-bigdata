# %% [markdown]
# # Partie 4 - Structured Streaming depuis Kafka
# Dans un autre terminal, lancer le producteur temps reel :
#     docker compose exec jupyter python /opt/pedali/producer/producer.py --mode kafka --rate 20
# puis :
#     docker compose exec jupyter spark-submit /opt/pedali/jobs/part4_streaming.py --duration 300
#
# Requetes lancees en parallele (une SparkSession, plusieurs StreamingQuery) :
#   raw_console     flux brut type, sink console, outputMode append
#   bronze          flux brut JSON -> lake/bronze/trips_raw/ (checkpoint dedie)
#   city_status     nombre d'evenements par ville et statut, console, outputMode complete
#   watermark       comptage par fenetre de 5 min avec watermark de 10 min (outputMode update)
#                   + journal des evenements en retard (ignores s'ils sont sous le watermark)

# %%
import argparse
import json
from datetime import timedelta

from pyspark.sql import functions as F

from common import (BRONZE, CHECKPOINTS, KAFKA_BOOTSTRAP, RESULTS, TOPIC, TRIP_SCHEMA, banner,
                    get_spark)

ap = argparse.ArgumentParser()
ap.add_argument("--duration", type=int, default=300, help="duree en secondes (0 = jusqu'a Ctrl+C)")
ap.add_argument("--queries", default="raw_console,bronze,city_status,watermark")
ap.add_argument("--trigger", default="10 seconds", help="intervalle des micro-batches")
args, _ = ap.parse_known_args()
QUERIES = set(args.queries.split(","))

spark = get_spark("pedali-part4-streaming", spark__sql__shuffle__partitions="4")

# %% [markdown]
# ## 1-2. Source Kafka et conversion de `value` en colonnes typees (from_json, schema Partie 3)

# %%
def kafka_source(starting="latest"):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", TOPIC)
            .option("startingOffsets", starting)
            .option("maxOffsetsPerTrigger", 5000)
            .load())


def parse(df):
    return (df.select(F.from_json(F.col("value").cast("string"), TRIP_SCHEMA).alias("t"),
                      F.col("partition"), F.col("offset"), F.col("timestamp").alias("kafka_ts"))
              .select("t.*", "partition", "offset", "kafka_ts"))


# La source Kafka expose : key, value (binaire), topic, partition, offset, timestamp
kafka_source().printSchema()
parse(kafka_source()).printSchema()

started = []

# %% [markdown]
# ## 3. Flux brut type -> console (append)

# %%
if "raw_console" in QUERIES:
    q = (parse(kafka_source())
         .select("trip_id", "city", "status", "vehicle_type", "start_station", "end_station",
                 "price_mad", "event_time", "partition", "offset")
         .writeStream.queryName("raw_console").format("console")
         .outputMode("append").option("truncate", False).option("numRows", 8)
         .trigger(processingTime=args.trigger).start())
    started.append(q)

# %% [markdown]
# ## 4. Flux brut (JSON tel que lu dans Kafka) -> Bronze, checkpoint dedie

# %%
if "bronze" in QUERIES:
    bronze = (kafka_source("earliest")
              .select(F.col("value").cast("string").alias("raw"),
                      F.col("key").cast("string").alias("kafka_key"),
                      F.col("partition").alias("kafka_partition"),
                      F.col("offset").alias("kafka_offset"),
                      F.col("timestamp").alias("kafka_timestamp"),
                      F.to_date("timestamp").alias("ingest_date")))
    q = (bronze.writeStream.queryName("bronze").format("json")
         .option("path", f"{BRONZE}/trips_raw")
         .option("checkpointLocation", f"{CHECKPOINTS}/bronze_trips_raw")
         .partitionBy("ingest_date")
         .outputMode("append").trigger(processingTime="20 seconds").start())
    started.append(q)

# %% [markdown]
# ## 5. Nombre d'evenements par ville et statut -> console (complete)
# En mode complete, toute la table de resultat est reemise a chaque micro-batch.

# %%
if "city_status" in QUERIES:
    q = (parse(kafka_source("earliest"))
         .groupBy("city", "status").count()
         .orderBy("city", "status")
         .writeStream.queryName("city_status").format("console")
         .outputMode("complete").option("numRows", 30).option("truncate", False)
         .trigger(processingTime=args.trigger).start())
    started.append(q)

# %% [markdown]
# ## 6. Watermark de 10 minutes sur event_time
# watermark(batch N) = max(event_time vu jusqu'au batch N-1) - 10 min.
# Une ligne dont event_time < watermark est ignoree par les operateurs avec etat (agregation
# fenetree, dedoublonnage) : elle est comptee dans numRowsDroppedByWatermark.
# Le journal ci-dessous reproduit ce calcul pour montrer le sort de chaque evenement en retard.

# %%
late_log = open(RESULTS / "part4_late_events.log", "a", encoding="utf-8")
state = {"max_event_time": None}


def log_late_events(batch_df, batch_id):
    rows = (batch_df.select("trip_id", "status", "city", "event_time", "kafka_ts")
                    .withColumn("delay_s", F.col("kafka_ts").cast("long") - F.col("event_time").cast("long"))
                    .filter("delay_s > 60").collect())
    wm = state["max_event_time"] - timedelta(minutes=10) if state["max_event_time"] else None
    for r in sorted(rows, key=lambda r: -r.delay_s):
        dropped = wm is not None and r.event_time < wm
        verdict = ("IGNORE (event_time < watermark)" if dropped else
                   "accepte (encore au-dessus du watermark)")
        msg = (f"[batch {batch_id}] {r.trip_id} {r.status:<15} {r.city:<10} event_time={r.event_time:%H:%M:%S} "
               f"arrive={r.kafka_ts:%H:%M:%S} retard={r.delay_s // 60}m{r.delay_s % 60:02d}s "
               f"watermark={wm:%H:%M:%S} -> {verdict}" if wm else
               f"[batch {batch_id}] {r.trip_id} retard={r.delay_s}s (pas encore de watermark)")
        print(msg, flush=True)
        late_log.write(msg + "\n")
    late_log.flush()
    mx = batch_df.agg(F.max("event_time")).first()[0]
    if mx and (state["max_event_time"] is None or mx > state["max_event_time"]):
        state["max_event_time"] = mx


if "watermark" in QUERIES:
    events = parse(kafka_source()).withWatermark("event_time", "10 minutes")
    q = (events.groupBy(F.window("event_time", "5 minutes"), "city").count()
         .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                 "city", "count")
         .writeStream.queryName("windowed_watermark").format("console")
         .outputMode("update").option("truncate", False).option("numRows", 20)
         .trigger(processingTime=args.trigger).start())
    started.append(q)
    q2 = (parse(kafka_source()).writeStream.queryName("late_events_log")
          .foreachBatch(log_late_events).trigger(processingTime=args.trigger).start())
    started.append(q2)

# %% [markdown]
# ## Suivi : debit, latence, watermark et lignes ignorees (StreamingQueryProgress)

# %%
import time

progress_file = open(RESULTS / "part4_progress.jsonl", "a", encoding="utf-8")
seen = set()
t0 = time.time()
try:
    while any(q.isActive for q in started):
        time.sleep(5)
        for q in started:
            for p in q.recentProgress:
                key = (p["name"], p["batchId"])
                if key in seen:
                    continue
                seen.add(key)
                progress_file.write(json.dumps(p) + "\n")
                dropped = sum(s.get("numRowsDroppedByWatermark", 0) for s in p.get("stateOperators", []))
                print(f"[progress] {p['name']:<20} batch={p['batchId']:<4} lignes={p['numInputRows']:<6} "
                      f"entree={p.get('inputRowsPerSecond', 0):7.1f}/s traite={p.get('processedRowsPerSecond', 0):7.1f}/s "
                      f"duree={p['durationMs'].get('triggerExecution', 0)} ms "
                      f"watermark={p.get('eventTime', {}).get('watermark', '-')} "
                      f"ignorees_watermark={dropped}", flush=True)
        progress_file.flush()
        if args.duration and time.time() - t0 > args.duration:
            break
except KeyboardInterrupt:
    pass
finally:
    for q in started:
        q.stop()
    banner("Arret des requetes")
    spark.stop()
