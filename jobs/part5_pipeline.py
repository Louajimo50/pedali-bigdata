# %% [markdown]
# # Partie 5 - Pipeline de production Spark-Kafka (Bronze -> Silver -> Gold)
#
#     docker compose exec jupyter python /opt/pedali/producer/producer.py --mode kafka --rate 20   # terminal 1
#     docker compose exec jupyter spark-submit /opt/pedali/jobs/part5_pipeline.py                  # terminal 2
#
# Requetes (une par sink, chacune avec son checkpoint dans lake/checkpoints/) :
#   silver_trips_clean   Kafka -> watermark 10 min -> dedoublonnage (trip_id, status)
#                        -> jointure stream-static stations -> trip_band
#                        -> Parquet lake/silver/trips_clean/ partitionne par city, date
#   gold_kpi_city_10min  fenetre tumbling 10 min par ville (termines, CA, duree moyenne)
#                        -> Delta lake/gold/kpi_city_10min/ (MERGE idempotent, outputMode update)
#   gold_kpi_city_sliding fenetre glissante 10 min / 5 min : taux de pannes et d'annulation
#                        -> Delta lake/gold/kpi_city_sliding/ (MERGE idempotent)
#   gold_user_sessions   session_window(5 min) par user_id : duree, trajets enchaines
#                        -> Delta lake/gold/user_sessions/ (append)
#
# Pour la demonstration de reprise (question 6) : arreter avec Ctrl+C (ou --duration),
# laisser tourner le producteur 2 minutes, relancer ce script, puis
#     docker compose exec jupyter spark-submit /opt/pedali/jobs/part5_check_recovery.py

# %%
import argparse
import json
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from common import (CHECKPOINTS, GOLD, KAFKA_BOOTSTRAP, RESULTS, SILVER, TOPIC, TRIP_SCHEMA, banner,
                    get_spark, read_stations, trip_band_col)

ap = argparse.ArgumentParser()
ap.add_argument("--duration", type=int, default=0, help="arret automatique apres N secondes (0 = Ctrl+C)")
ap.add_argument("--max-offsets", type=int, default=5000, help="maxOffsetsPerTrigger")
ap.add_argument("--queries", default="silver,tumbling,sliding,sessions",
                help="requetes a lancer (sur une petite machine : --queries silver,tumbling)")
args, _ = ap.parse_known_args()
Q = set(args.queries.split(","))

spark = get_spark("pedali-part5-pipeline",
                  spark__sql__shuffle__partitions="2",   # 2 state stores par operateur : suffisant a 20 evt/s
                  spark__sql__streaming__metricsEnabled="true")

# %% [markdown]
# ## Offsets et consumer groups
# Structured Streaming ne commite pas ses offsets dans Kafka : la source de verite est le
# checkpoint (offsets/<batchId>). Pour pouvoir comparer avec `kafka-consumer-groups.sh --describe`,
# ce listener recopie, a chaque micro-batch termine, les offsets de fin dans un consumer group
# Kafka "pedali-<nom de la requete>" (simple miroir de supervision, jamais relu par Spark).

# %%
class OffsetsToConsumerGroup(StreamingQueryListener):
    def __init__(self):
        super().__init__()
        self.consumers = {}

    def _commit(self, group, end_offsets):
        from kafka import KafkaConsumer, TopicPartition
        from kafka.structs import OffsetAndMetadata
        c = self.consumers.get(group)
        if c is None:
            c = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=group, enable_auto_commit=False)
            self.consumers[group] = c
        offsets = {}
        for topic, parts in end_offsets.items():
            for p, off in parts.items():
                try:
                    meta = OffsetAndMetadata(int(off), "spark-checkpoint")
                except TypeError:     # kafka-python >= 2.1 : (offset, metadata, leader_epoch)
                    meta = OffsetAndMetadata(int(off), "spark-checkpoint", -1)
                offsets[TopicPartition(topic, int(p))] = meta
        c.commit(offsets)

    def onQueryStarted(self, event):
        print(f"[listener] demarrage {event.name} id={event.id} runId={event.runId}", flush=True)

    def onQueryProgress(self, event):
        p = event.progress
        try:
            for src in p.sources:
                if src.endOffset and src.endOffset.startswith("{"):
                    self._commit(f"pedali-{p.name}", json.loads(src.endOffset))
        except Exception as exc:  # la supervision ne doit jamais faire tomber le pipeline
            print(f"[listener] commit Kafka impossible : {exc}", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[listener] fin {event.id} exception={event.exception}", flush=True)


spark.streams.addListener(OffsetsToConsumerGroup())

# %% [markdown]
# ## Source, nettoyage, dedoublonnage et enrichissement (commun a toutes les requetes)

# %%
stations = read_stations(spark).select(
    F.col("station_id").alias("start_station"), "district", "zone_type",
    F.col("capacity").alias("start_capacity"))


def clean_stream():
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", args.max_offsets)
           .option("failOnDataLoss", "false")
           .load())
    parsed = (raw.select(F.from_json(F.col("value").cast("string"), TRIP_SCHEMA).alias("t"),
                         F.col("timestamp").alias("kafka_ts"))
                 .select("t.*", "kafka_ts")
                 .filter(F.col("trip_id").isNotNull() & F.col("event_time").isNotNull()
                         & F.col("status").isin("RESERVED", "UNLOCKED", "ENDED", "CANCELLED", "FAULT_REPORTED")))
    # 1. dedoublonnage borne par le watermark : l'etat d'une cle (trip_id, status) est purge
    #    une fois que le watermark a depasse son event_time -> memoire bornee.
    dedup = (parsed.withWatermark("event_time", "10 minutes")
                   .dropDuplicatesWithinWatermark(["trip_id", "status"]))
    # 2. jointure stream-static avec le referentiel stations (diffuse a chaque executor)
    return (dedup.join(F.broadcast(stations), "start_station", "left")
                 .withColumn("trip_band", trip_band_col())
                 .withColumn("date", F.to_date("event_time")))


queries = []

# %% [markdown]
# ## Sink Silver : Parquet partitionne par city et date (file sink = exactly-once via _spark_metadata)

# %%
if "silver" in Q:
  silver_q = (clean_stream().writeStream.queryName("silver_trips_clean")
            .format("parquet")
            .option("path", f"{SILVER}/trips_clean")
            .option("checkpointLocation", f"{CHECKPOINTS}/silver_trips_clean")
            .partitionBy("city", "date")
            .outputMode("append")
            .trigger(processingTime="20 seconds")
            .start())
  queries.append(silver_q)

# %% [markdown]
# ## Sinks Gold (Delta Lake)
# Les fenetres tumbling/sliding sont ecrites en mode update via foreachBatch + MERGE :
# rejouer un micro-batch apres une panne re-ecrit les memes valeurs pour les memes cles
# (city, window_start) -> ecriture idempotente, donc exactly-once de bout en bout.


# %%
def merge_into_delta(path, keys):
    def _merge(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        batch_df = batch_df.dropDuplicates(keys)
        if not DeltaTable.isDeltaTable(spark, path):
            batch_df.write.format("delta").mode("append").save(path)
            return
        cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        (DeltaTable.forPath(spark, path).alias("t")
            .merge(batch_df.alias("s"), cond)
            .whenMatchedUpdateAll().whenNotMatchedInsertAll()
            .execute())
    return _merge


# fenetre tumbling de 10 minutes : trajets termines, CA, duree moyenne
tumbling = (clean_stream().filter(F.col("status") == "ENDED")
            .groupBy(F.window("event_time", "10 minutes"), "city")
            .agg(F.count("*").alias("ended_trips"),
                 F.round(F.sum("price_mad"), 2).alias("revenue_mad"),
                 F.round(F.avg("duration_s"), 1).alias("avg_duration_s"),
                 F.round(F.avg("distance_km"), 2).alias("avg_distance_km"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "city", "ended_trips", "revenue_mad", "avg_duration_s", "avg_distance_km",
                    F.current_timestamp().alias("updated_at")))
if "tumbling" in Q:
  queries.append(tumbling.writeStream.queryName("gold_kpi_city_10min")
               .foreachBatch(merge_into_delta(f"{GOLD}/kpi_city_10min", ["city", "window_start"]))
               .option("checkpointLocation", f"{CHECKPOINTS}/gold_kpi_city_10min")
               .outputMode("update").trigger(processingTime="30 seconds").start())

# fenetre glissante de 10 minutes toutes les 5 minutes : taux de pannes / d'annulation
# denominateur = nombre de trajets distincts ayant au moins un evenement dans la fenetre
sliding = (clean_stream()
           .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
           .agg(F.approx_count_distinct("trip_id").alias("trips"),
                F.sum(F.when(F.col("status") == "FAULT_REPORTED", 1).otherwise(0)).alias("faults"),
                F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancellations"),
                F.count("*").alias("events"))
           .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                   "city", "trips", "faults", "cancellations", "events",
                   F.round(F.col("faults") / F.col("trips"), 4).alias("fault_rate"),
                   F.round(F.col("cancellations") / F.col("trips"), 4).alias("cancel_rate"),
                   F.current_timestamp().alias("updated_at")))
if "sliding" in Q:
  queries.append(sliding.writeStream.queryName("gold_kpi_city_sliding")
               .foreachBatch(merge_into_delta(f"{GOLD}/kpi_city_sliding", ["city", "window_start"]))
               .option("checkpointLocation", f"{CHECKPOINTS}/gold_kpi_city_sliding")
               .outputMode("update").trigger(processingTime="30 seconds").start())

# fenetre de session (5 min d'inactivite) par usager : duree et nombre de trajets enchaines.
# session_window n'accepte que le mode append : la session est emise une fois fermee
# (dernier evenement + 5 min < watermark).
sessions = (clean_stream()
            .groupBy(F.session_window("event_time", "5 minutes"), "user_id", "city")
            .agg(F.min("event_time").alias("first_event"),
                 F.max("event_time").alias("last_event"),
                 F.approx_count_distinct("trip_id").alias("trips_in_session"),
                 F.sum(F.when(F.col("status") == "ENDED", 1).otherwise(0)).alias("ended_trips"),
                 F.round(F.sum("price_mad"), 2).alias("revenue_mad"))
            .select(F.col("session_window.start").alias("session_start"),
                    F.col("session_window.end").alias("session_end"),
                    "user_id", "city", "trips_in_session", "ended_trips", "revenue_mad",
                    (F.col("last_event").cast("long") - F.col("first_event").cast("long")).alias("session_duration_s")))
if "sessions" in Q:
  queries.append(sessions.writeStream.queryName("gold_user_sessions")
               .format("delta")
               .option("checkpointLocation", f"{CHECKPOINTS}/gold_user_sessions")
               .outputMode("append").trigger(processingTime="30 seconds")
               .start(f"{GOLD}/user_sessions"))

# %% [markdown]
# ## Supervision : debit, latence et lignes ignorees par le watermark

# %%
banner("Pipeline demarre : " + ", ".join(q.name for q in queries))
print("Spark UI : http://localhost:4040/StreamingQuery/  |  Ctrl+C pour arreter proprement")
progress_file = open(RESULTS / "part5_progress.jsonl", "a", encoding="utf-8")
seen = set()
t0 = time.time()
try:
    while all(q.isActive for q in queries):
        time.sleep(10)
        for q in queries:
            for p in q.recentProgress:
                key = (p["runId"], p["batchId"])
                if key in seen:
                    continue
                seen.add(key)
                progress_file.write(json.dumps(p) + "\n")
                if p["numInputRows"] == 0:
                    continue
                dropped = sum(s.get("numRowsDroppedByWatermark", 0) for s in p.get("stateOperators", []))
                state_rows = sum(s.get("numRowsTotal", 0) for s in p.get("stateOperators", []))
                print(f"[{time.strftime('%H:%M:%S')}] {p['name']:<22} batch={p['batchId']:<4} "
                      f"lignes={p['numInputRows']:<6} debit={p.get('processedRowsPerSecond', 0):7.1f} l/s "
                      f"latence={p['durationMs'].get('triggerExecution', 0):>6} ms "
                      f"etat={state_rows:<6} ignorees_wm={dropped:<3} "
                      f"wm={p.get('eventTime', {}).get('watermark', '-')}", flush=True)
        progress_file.flush()
        if args.duration and time.time() - t0 > args.duration:
            break
    for q in queries:
        if q.exception():
            print(f"!! {q.name} : {q.exception()}")
except KeyboardInterrupt:
    print("\nArret demande (Ctrl+C)")
finally:
    for q in queries:
        try:
            q.stop()
        except Exception:
            pass
    banner("Requetes arretees - le prochain lancement reprendra aux offsets du checkpoint")
    spark.stop()
