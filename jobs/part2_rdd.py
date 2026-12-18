# %% [markdown]
# # Partie 2 - Traitement batch avec SparkCore (RDD)
# Prerequis : l'historique a ete genere puis copie dans MinIO (scripts/load_history.sh) :
#     python producer/producer.py --mode file --n 50000
#     mc cp data/trips_history.jsonl local/lake/bronze/history/
#
#     docker compose exec jupyter spark-submit /opt/pedali/jobs/part2_rdd.py
#
# Le DAG et les stages sont visibles pendant l'execution sur http://localhost:4040
# et apres coup sur le Spark History Server http://localhost:18080.

# %%
import json
from operator import add

from common import (HISTORY_PATH, banner, get_spark, print_table, record_timing, save_rows,
                    save_text, timed, wait_for_executors)

spark = get_spark("pedali-part2-rdd")
sc = spark.sparkContext
wait_for_executors(spark, n=2)

# %% [markdown]
# ## 1. Chargement et parsing (transformations : textFile, map -> rien n'est execute)

# %%
raw = sc.textFile(HISTORY_PATH)                       # RDD[str]
trips = raw.map(json.loads)                           # RDD[dict]

# Dedoublonnage (~2 % de doublons trip_id + status injectes par le producteur) :
# on garde une occurrence par cle -> reduceByKey provoque un shuffle
unique = (trips.map(lambda t: ((t["trip_id"], t["status"]), t))
               .reduceByKey(lambda a, b: a)
               .values())

# %% [markdown]
# ## 2. filter : trajets termines uniquement

# %%
ended = unique.filter(lambda t: t["status"] == "ENDED")
ended.cache()                                         # reutilise par plusieurs actions

banner("Partie 2 - volumes")
with timed("p2_rdd_count", "count() lignes / termines"):
    n_raw = raw.count()                               # ACTION
    n_unique = unique.count()
    n_ended = ended.count()
print(f"  lignes lues : {n_raw}  | evenements uniques : {n_unique} (doublons : {n_raw - n_unique})"
      f"  | trajets termines : {n_ended}")

# %% [markdown]
# ## 3. Chiffre d'affaires par ville : map + reduceByKey

# %%
banner("Chiffre d'affaires total par ville (MAD)")
revenue_by_city = (ended.map(lambda t: (t["city"], t["price_mad"]))
                        .reduceByKey(add))
with timed("p2_rdd_revenue_by_city", "RDD - CA par ville"):
    rev = sorted(revenue_by_city.collect(), key=lambda kv: -kv[1])        # ACTION
rows = [(c, f"{v:,.2f}") for c, v in rev]
print_table(["ville", "CA (MAD)"], rows)
save_rows("part2_revenue_by_city.csv", ["city", "revenue_mad"], [(c, round(v, 2)) for c, v in rev])

# %% [markdown]
# ## 4. Duree moyenne par (ville, type de vehicule) en un seul passage
# reduceByKey sur des paires (somme, nombre) : l'agregation partielle se fait cote map
# (combiner) avant le shuffle, puis la moyenne est calculee par mapValues.

# %%
banner("Duree moyenne d'un trajet par ville et type de vehicule")
sum_count = (ended.map(lambda t: ((t["city"], t["vehicle_type"]), (t["duration_s"], 1)))
                  .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])))
avg_duration = sum_count.mapValues(lambda s: s[0] / s[1])
with timed("p2_rdd_avg_duration", "RDD - duree moyenne (reduceByKey)"):
    avg = sorted(avg_duration.collect())                                   # ACTION

# meme calcul avec aggregateByKey (valeur zero + seqOp + combOp)
avg2 = (ended.map(lambda t: ((t["city"], t["vehicle_type"]), t["duration_s"]))
             .aggregateByKey((0, 0),
                             lambda acc, d: (acc[0] + d, acc[1] + 1),
                             lambda a, b: (a[0] + b[0], a[1] + b[1]))
             .mapValues(lambda s: s[0] / s[1]))
with timed("p2_rdd_avg_duration_aggbykey", "RDD - duree moyenne (aggregateByKey)"):
    assert dict(avg2.collect()).keys() == dict(avg).keys()
rows = [(c, v, f"{d:.0f}", f"{d / 60:.1f}") for (c, v), d in avg]
print_table(["ville", "vehicule", "duree moy. (s)", "(min)"], rows)
save_rows("part2_avg_duration.csv", ["city", "vehicle_type", "avg_duration_s"],
          [(c, v, round(d, 1)) for (c, v), d in avg])

# %% [markdown]
# ## 5. Top 5 des stations de depart (trajets termines)

# %%
banner("Top 5 des stations de depart")
top5 = (ended.map(lambda t: (t["start_station"], 1))
             .reduceByKey(add)
             .takeOrdered(5, key=lambda kv: -kv[1]))                        # ACTION
print_table(["station", "trajets termines"], top5)
save_rows("part2_top5_start_stations.csv", ["start_station", "ended_trips"], top5)

# %% [markdown]
# ## 6. Lineage (toDebugString) - transformations (lazy) vs actions

# %%
banner("Lineage du RDD avg_duration")
lineage = avg_duration.toDebugString().decode()
print(lineage)
explanation = """
Transformations (lazy, construisent le DAG sans rien calculer) :
  textFile, map(json.loads), map((trip_id,status)), reduceByKey(dedoublonnage), values,
  filter(status == ENDED), map((city, vehicle), (duree, 1)), reduceByKey, mapValues,
  aggregateByKey, cache (marque le RDD, materialise a la 1re action)
Actions (declenchent un job) :
  count, collect, takeOrdered
Chaque reduceByKey/aggregateByKey introduit une dependance large (ShuffledRDD) et donc une
frontiere de stage : dans toDebugString, chaque niveau d'indentation "+-" correspond a un shuffle.
"""
print(explanation)
save_text("part2_lineage.txt", lineage + "\n" + explanation)

# %% [markdown]
# ## Temps de reference pour la comparaison RDD / DataFrame (Partie 3)

# %%
with timed("p2_rdd_full_pipeline", "RDD - pipeline complet sans cache (lecture -> CA par ville)"):
    (sc.textFile(HISTORY_PATH).map(json.loads)
       .map(lambda t: ((t["trip_id"], t["status"]), t)).reduceByKey(lambda a, b: a).values()
       .filter(lambda t: t["status"] == "ENDED")
       .map(lambda t: (t["city"], t["price_mad"])).reduceByKey(add).collect())

print(f"\nSpark UI : {sc.uiWebUrl}  (apres la fin du job : http://localhost:18080)")
spark.stop()
