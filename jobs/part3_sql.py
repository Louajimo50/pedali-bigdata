# %% [markdown]
# # Partie 3 - Spark SQL et DataFrames
#     docker compose exec jupyter spark-submit /opt/pedali/jobs/part3_sql.py

# %%
import json

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from common import (HISTORY_PATH, RESULTS, SILVER, STATION_SCHEMA, STATIONS_PATH, TRIP_SCHEMA,
                    banner, explain_string, get_spark, save_text, timed, trip_band_col,
                    wait_for_executors)

spark = get_spark("pedali-part3-sql")
wait_for_executors(spark, n=2)

# %% [markdown]
# ## 1. Lecture avec schema explicite (StructType, pas d'inference)

# %%
banner("Partie 3 - Lecture avec schema explicite")
trips_raw = spark.read.schema(TRIP_SCHEMA).json(HISTORY_PATH)
stations = spark.read.schema(STATION_SCHEMA).json(STATIONS_PATH)
trips_raw.printSchema()
stations.printSchema()

# nettoyage : doublons (trip_id, status), lignes invalides
trips = (trips_raw
         .filter(F.col("trip_id").isNotNull() & F.col("event_time").isNotNull())
         .dropDuplicates(["trip_id", "status"]))
ended = trips.filter(F.col("status") == "ENDED")
print(f"evenements : {trips_raw.count()}  | apres nettoyage : {trips.count()}  | termines : {ended.count()}"
      f"  | stations : {stations.count()}")

# %% [markdown]
# ## 2. Chiffre d'affaires par ville : API DataFrame puis SQL

# %%
banner("CA par ville - API DataFrame")
rev_df = (ended.groupBy("city")
               .agg(F.round(F.sum("price_mad"), 2).alias("revenue_mad"),
                    F.count("*").alias("ended_trips"))
               .orderBy(F.desc("revenue_mad")))
with timed("p3_df_revenue_by_city", "DataFrame - CA par ville"):
    rev_df.show()

banner("CA par ville - Spark SQL")
trips.createOrReplaceTempView("trips")
stations.createOrReplaceTempView("stations")
rev_sql = spark.sql("""
    SELECT city, ROUND(SUM(price_mad), 2) AS revenue_mad, COUNT(*) AS ended_trips
    FROM trips
    WHERE status = 'ENDED'
    GROUP BY city
    ORDER BY revenue_mad DESC
""")
with timed("p3_sql_revenue_by_city", "SQL - CA par ville"):
    rev_sql.show()
assert sorted(rev_df.collect()) == sorted(rev_sql.collect()), "DataFrame et SQL doivent concorder"
print("API DataFrame et SQL produisent le meme resultat (meme plan Catalyst).")

# pipeline complet sans cache, comparable a p2_rdd_full_pipeline
with timed("p3_df_full_pipeline", "DataFrame - pipeline complet (lecture -> CA par ville)"):
    (spark.read.schema(TRIP_SCHEMA).json(HISTORY_PATH)
          .dropDuplicates(["trip_id", "status"]).filter("status = 'ENDED'")
          .groupBy("city").agg(F.sum("price_mad")).collect())

# %% [markdown]
# ## 3. Jointure trajets termines x referentiel stations (station de depart)

# %%
banner("Trajets et CA par type de zone et par ville (jointure sur la station de depart)")
joined = ended.join(stations.select("station_id", "district", "zone_type", "capacity"),
                    ended.start_station == stations.station_id, "inner")
by_zone = (joined.groupBy("zone_type", "city")
                 .agg(F.count("*").alias("ended_trips"),
                      F.round(F.sum("price_mad"), 2).alias("revenue_mad"),
                      F.round(F.avg("duration_s") / 60, 1).alias("avg_duration_min"))
                 .orderBy("city", F.desc("revenue_mad")))
with timed("p3_join_zone_city", "jointure + agregation par zone/ville"):
    by_zone.show(40, truncate=False)
by_zone.toPandas().to_csv(RESULTS / "part3_by_zone_city.csv", index=False)

# %% [markdown]
# ## 4. UDF trip_band vs when/otherwise

# %%
banner("UDF Python trip_band vs expression native when/otherwise")


def trip_band(duration_s):
    if duration_s is None:
        return None
    if duration_s < 600:
        return "court"
    if duration_s <= 1800:
        return "moyen"
    return "long"


trip_band_udf = F.udf(trip_band, StringType())
spark.udf.register("trip_band", trip_band, StringType())      # utilisable aussi en SQL

# on grossit le volume (x20) pour que l'ecart soit mesurable
big = ended.select("duration_s").crossJoin(spark.range(20).withColumnRenamed("id", "k")).cache()
big.count()
with timed("p3_udf_python", "UDF Python (serialisation JVM <-> Python)"):
    r_udf = big.groupBy(trip_band_udf("duration_s").alias("band")).count().collect()
with timed("p3_when_otherwise", "when/otherwise (expression Catalyst, codegen)"):
    r_nat = big.groupBy(trip_band_col("duration_s").alias("band")).count().collect()
assert sorted(r_udf) == sorted(r_nat)
big.unpersist()
ended.groupBy(trip_band_col().alias("trip_band")).count().orderBy("trip_band").show()
spark.sql("SELECT trip_band(duration_s) AS band, COUNT(*) AS n FROM trips WHERE status='ENDED' "
          "GROUP BY band ORDER BY band").show()

# %% [markdown]
# ## 5. Ecriture Silver : Parquet partitionne par ville

# %%
banner("Ecriture Silver : lake/silver/trips_history/ (Parquet, partitionBy city)")
silver = (trips
          .join(F.broadcast(stations.select(F.col("station_id").alias("start_station"),
                                            "district", "zone_type")),
                "start_station", "left")
          .withColumn("trip_band", trip_band_col())
          .withColumn("date", F.to_date("event_time")))
with timed("p3_write_silver", "ecriture Parquet Silver"):
    silver.write.mode("overwrite").partitionBy("city").parquet(f"{SILVER}/trips_history")
back = spark.read.parquet(f"{SILVER}/trips_history")
print(f"relu depuis Silver : {back.count()} lignes, partitions : "
      f"{[r.city for r in back.select('city').distinct().collect()]}")

# %% [markdown]
# ## 6. explain(True) sur la jointure : plans logique, optimise (Catalyst) et physique

# %%
banner("explain(True) - jointure trajets x stations")
plan_bhj = explain_string(by_zone)
print(plan_bhj)

# meme requete en interdisant le broadcast -> SortMergeJoin (pour comparaison)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.enabled", "false")
by_zone_smj = (ended.join(stations.select("station_id", "district", "zone_type", "capacity"),
                          ended.start_station == stations.station_id)
                    .groupBy("zone_type", "city").agg(F.count("*").alias("ended_trips"),
                                                      F.round(F.sum("price_mad"), 2).alias("revenue_mad")))
plan_smj = explain_string(by_zone_smj)
with timed("p3_join_sortmerge", "jointure forcee en SortMergeJoin"):
    by_zone_smj.collect()
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
spark.conf.set("spark.sql.adaptive.enabled", "true")
with timed("p3_join_broadcast", "jointure BroadcastHashJoin"):
    by_zone.collect()

strategy = ("BroadcastHashJoin" if "BroadcastHashJoin" in plan_bhj else
            "SortMergeJoin" if "SortMergeJoin" in plan_bhj else "?")
print(f"\nStrategie de jointure physique choisie par defaut : {strategy} "
      f"(le referentiel stations fait ~60 Ko < spark.sql.autoBroadcastJoinThreshold = 10 Mo)")
save_text("part3_explain.txt",
          "=== Jointure par defaut (stations diffuse) ===\n" + plan_bhj +
          "\n\n=== Meme jointure, broadcast desactive ===\n" + plan_smj)

# %% [markdown]
# ## 7. Comparaison des temps RDD (Partie 2) / DataFrame / SQL

# %%
banner("Comparaison des temps mesures (results/timings.json)")
t = json.loads((RESULTS / "timings.json").read_text())
for k in ["p2_rdd_revenue_by_city", "p3_df_revenue_by_city", "p3_sql_revenue_by_city",
          "p2_rdd_full_pipeline", "p3_df_full_pipeline", "p3_udf_python", "p3_when_otherwise",
          "p3_join_broadcast", "p3_join_sortmerge"]:
    if k in t:
        print(f"  {k:<28} {t[k]:>7.2f} s")

print(f"\nSpark UI : {spark.sparkContext.uiWebUrl}  (apres la fin du job : http://localhost:18080)")
spark.stop()
