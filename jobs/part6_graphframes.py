# %% [markdown]
# # Partie 6 - Analyse de graphes avec GraphFrames (PySpark)
#
#     docker compose exec jupyter spark-submit /opt/pedali/jobs/part6_graphframes.py [--source history|clean|all]
#
# Graphe oriente stations -> trajets :
#   sommets  : stations (id, name, city, district, zone_type, capacity, lat, lon)
#   aretes   : TRIP src -> dst agregees par couple de stations (trips, avg_duration_s, avg_distance_km,
#              trips_matin, trips_journee, trips_soir) ; edges_period : meme agregat par periode
# Etapes : preparation (orphelines, boucles) -> controles -> motifs -> degres ponderes et soldes nets
#          -> PageRank -> recommandations de reequilibrage -> verification des scenarios -> exports.
# Les tables d'entree du traitement GraphX (Scala) sont exportees dans lake/gold/graph_input/.

# %%
import argparse
import math
import time

import pandas as pd
from graphframes import GraphFrame
from pyspark.sql import functions as F

from common import (GOLD, RESULTS, SCENARIOS, SILVER, banner, get_spark, read_stations,
                    record_timing, save_text, wait_for_executors)

ap = argparse.ArgumentParser()
ap.add_argument("--source", choices=["history", "clean", "all"], default="history",
                help="couche Silver utilisee : historique batch, flux temps reel, ou les deux")
ap.add_argument("--net-threshold", type=float, default=0.10,
                help="seuil |solde net par jour et par periode| / capacite pour declencher une action")
ap.add_argument("--triangle-min-trips", type=int, default=3,
                help="nombre minimal de trajets sur chaque arete d'une boucle de 3 stations")
args, _ = ap.parse_known_args()

spark = get_spark("pedali-part6-graphframes")
spark.sparkContext.setCheckpointDir("/tmp/pedali-graph-checkpoints")
wait_for_executors(spark, n=2)
OUT = f"{GOLD}/graph_analysis"
report = []


def note(msg=""):
    print(msg, flush=True)
    report.append(str(msg))


def export(df, result_type, partition_city=True):
    """Ecrit un resultat sous lake/gold/graph_analysis/result_type=<type>/city=<ville>/"""
    w = df.write.mode("overwrite")
    if partition_city and "city" in df.columns:
        w = w.partitionBy("city")
    w.parquet(f"{OUT}/result_type={result_type}")


# %% [markdown]
# ## 1. Preparation des donnees depuis la couche Silver

# %%
banner(f"1. Preparation (source Silver = {args.source})")
cols = ["trip_id", "status", "start_station", "end_station", "duration_s", "distance_km", "event_time",
        "vehicle_id", "city"]
sources = []
if args.source in ("history", "all"):
    sources.append(spark.read.parquet(f"{SILVER}/trips_history").select(cols))
if args.source in ("clean", "all"):
    sources.append(spark.read.parquet(f"{SILVER}/trips_clean").select(cols))
silver = sources[0]
for s in sources[1:]:
    silver = silver.unionByName(s)
silver = silver.dropDuplicates(["trip_id", "status"]).cache()

local_hour = F.hour(F.from_utc_timestamp("event_time", "Africa/Casablanca"))
ended = (silver.filter("status = 'ENDED' AND end_station IS NOT NULL")
               .withColumn("period", F.when((local_hour >= 6) & (local_hour < 10), "matin")
                                      .when((local_hour >= 16) & (local_hour < 20), "soir")
                                      .otherwise("journee")))
n_days = max(1, silver.select(F.countDistinct(F.to_date("event_time"))).first()[0])

vertices = read_stations(spark).withColumnRenamed("station_id", "id").cache()
ids = vertices.select("id")

# aretes orphelines : une extremite absente du referentiel (station decommissionnee)
orphans = (ended.join(ids.withColumnRenamed("id", "start_station"), "start_station", "left_anti")
                .unionByName(ended.join(ids.withColumnRenamed("id", "end_station"), "end_station", "left_anti"))
                .dropDuplicates(["trip_id"]))
valid = (ended.join(ids.withColumnRenamed("id", "start_station"), "start_station", "left_semi")
              .join(ids.withColumnRenamed("id", "end_station"), "end_station", "left_semi"))
loops = valid.filter("start_station = end_station")
trips_edges = valid.filter("start_station != end_station")

n_ended, n_orphans, n_loops = ended.count(), orphans.count(), loops.count()
note(f"trajets termines : {n_ended} sur {n_days} jours | orphelins exclus : {n_orphans} "
     f"| boucles (depart = arrivee) traitees a part : {n_loops}")
orphans.groupBy("end_station").count().orderBy(F.desc("count")).show(5)

edge_aggs = [F.count("*").alias("trips"),
             F.round(F.avg("duration_s"), 1).alias("avg_duration_s"),
             F.round(F.avg("distance_km"), 2).alias("avg_distance_km")]
edges_period = (trips_edges.groupBy(F.col("start_station").alias("src"), F.col("end_station").alias("dst"), "period")
                           .agg(*edge_aggs))
edges = (trips_edges.groupBy(F.col("start_station").alias("src"), F.col("end_station").alias("dst"))
                    .agg(*edge_aggs,
                         *[F.sum(F.when(F.col("period") == p, 1).otherwise(0)).alias(f"trips_{p}")
                           for p in ("matin", "journee", "soir")])
                    .withColumn("relationship", F.lit("TRIP"))
                    .join(vertices.select(F.col("id").alias("src"), "city"), "src")
                    .cache())
loops_agg = (loops.groupBy(F.col("start_station").alias("id"), "city")
                  .agg(F.count("*").alias("loop_trips"), F.round(F.avg("distance_km"), 2).alias("avg_distance_km")))

# exports pour GraphX (Scala) : memes tables, au format Parquet
t0 = time.perf_counter()
vertices.write.mode("overwrite").parquet(f"{GOLD}/graph_input/vertices")
edges.write.mode("overwrite").parquet(f"{GOLD}/graph_input/edges")
edges_period.write.mode("overwrite").parquet(f"{GOLD}/graph_input/edges_period")
loops_agg.write.mode("overwrite").parquet(f"{GOLD}/graph_input/loops")
note(f"tables exportees dans {GOLD}/graph_input/ ({time.perf_counter() - t0:.1f} s)")

# %% [markdown]
# ## 2. GraphFrame et controles

# %%
banner("2. GraphFrame(vertices, edges) et controles")
g = GraphFrame(vertices, edges)
n_v, n_e = g.vertices.count(), g.edges.count()
note(f"sommets : {n_v} | aretes (couples de stations) : {n_e} | trajets portes : "
     f"{edges.agg(F.sum('trips')).first()[0]}")
per_city = (g.vertices.groupBy("city").agg(F.count("*").alias("stations"))
             .join(g.edges.groupBy("city").agg(F.count("*").alias("aretes"), F.sum("trips").alias("trajets")), "city")
             .orderBy("city"))
per_city.show()
for r in per_city.collect():
    note(f"  {r.city:<11} sommets={r.stations:<4} aretes={r.aretes:<5} trajets={r.trajets}")
bad = g.edges.join(ids.withColumnRenamed("id", "src"), "src", "left_anti").count() + \
      g.edges.join(ids.withColumnRenamed("id", "dst"), "dst", "left_anti").count()
inter_city = (g.edges.join(vertices.select(F.col("id").alias("dst"), F.col("city").alias("dst_city")), "dst")
               .filter("city != dst_city").count())
note(f"controle : aretes orphelines restantes = {bad} | aretes inter-villes = {inter_city}")
assert bad == 0

# %% [markdown]
# ## 3. Motifs : allers-retours, boucles de 3 stations, corridors

# %%
banner("3a. Motif aller-retour (a)-[e1]->(b); (b)-[e2]->(a)")
t0 = time.perf_counter()
roundtrips = (g.find("(a)-[e1]->(b); (b)-[e2]->(a)")
               .filter("a.id < b.id")
               .select(F.col("a.city").alias("city"), F.col("a.id").alias("station_a"), F.col("a.name").alias("name_a"),
                       F.col("b.id").alias("station_b"), F.col("b.name").alias("name_b"),
                       F.col("e1.trips").alias("trips_a_to_b"), F.col("e2.trips").alias("trips_b_to_a"))
               .withColumn("total_trips", F.col("trips_a_to_b") + F.col("trips_b_to_a"))
               .withColumn("asymmetry", F.round(F.abs(F.col("trips_a_to_b") - F.col("trips_b_to_a"))
                                               / F.col("total_trips"), 3))
               .orderBy(F.desc("total_trips")).cache())
n_rt = roundtrips.count()
record_timing("p6_gf_motif_roundtrip", time.perf_counter() - t0)
note(f"allers-retours trouves : {n_rt}")
roundtrips.show(10, truncate=False)
export(roundtrips, "gf_motif_roundtrip")

banner(f"3b. Boucles de 3 stations (a)->(b)->(c)->(a) (>= {args.triangle_min_trips} trajets par arete)")
t0 = time.perf_counter()
g_strong = GraphFrame(vertices, edges.filter(F.col("trips") >= args.triangle_min_trips))
triangles = (g_strong.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
             .filter("a.id < b.id AND a.id < c.id")            # une seule rotation par cycle
             .select(F.col("a.city").alias("city"),
                     F.col("a.id").alias("station_a"), F.col("b.id").alias("station_b"), F.col("c.id").alias("station_c"),
                     F.concat_ws(" -> ", "a.name", "b.name", "c.name", "a.name").alias("loop"),
                     F.col("e1.trips").alias("trips_ab"), F.col("e2.trips").alias("trips_bc"),
                     F.col("e3.trips").alias("trips_ca"))
             .withColumn("min_trips", F.least("trips_ab", "trips_bc", "trips_ca"))
             .orderBy(F.desc("min_trips")).cache())
n_tri = triangles.count()
record_timing("p6_gf_motif_triangle", time.perf_counter() - t0)
note(f"boucles de 3 stations trouvees : {n_tri}")
triangles.show(10, truncate=False)
export(triangles, "gf_motif_triangle")

banner("3c. Corridors tres frequentes")
q99 = edges.approxQuantile("trips", [0.99], 0.001)[0]
corridors = (g.triplets.filter(F.col("edge.trips") >= q99)
              .select(F.col("src.city").alias("city"), F.col("src.id").alias("src"), F.col("src.name").alias("src_name"),
                      F.col("src.zone_type").alias("src_zone"), F.col("dst.id").alias("dst"),
                      F.col("dst.name").alias("dst_name"), F.col("dst.zone_type").alias("dst_zone"),
                      F.col("edge.trips").alias("trips"), F.col("edge.trips_matin").alias("trips_matin"),
                      F.col("edge.trips_soir").alias("trips_soir"), F.col("edge.avg_duration_s").alias("avg_duration_s"))
              .orderBy(F.desc("trips")).cache())
note(f"corridors (>= 99e percentile = {q99:.0f} trajets) : {corridors.count()}")
corridors.show(15, truncate=False)
export(corridors, "gf_corridors")

# %% [markdown]
# ## 4. Degres (GraphFrames) et degres ponderes -> solde net par station et par periode

# %%
banner("4. Degres et solde net (arrivees - departs)")
t0 = time.perf_counter()
w_in = g.edges.groupBy(F.col("dst").alias("id")).agg(F.sum("trips").alias("in_trips"))
w_out = g.edges.groupBy(F.col("src").alias("id")).agg(F.sum("trips").alias("out_trips"))
degrees = (vertices.select("id", "name", "city", "zone_type", "capacity")
           .join(g.inDegrees, "id", "left").join(g.outDegrees, "id", "left").join(g.degrees, "id", "left")
           .join(w_in, "id", "left").join(w_out, "id", "left")
           .fillna(0, ["inDegree", "outDegree", "degree", "in_trips", "out_trips"])
           .withColumn("net_trips", F.col("in_trips") - F.col("out_trips"))
           .cache())
degrees.count()
record_timing("p6_gf_degrees", time.perf_counter() - t0)
degrees.orderBy(F.desc("degree")).show(8, truncate=False)
export(degrees, "gf_degrees")

arr = edges_period.groupBy(F.col("dst").alias("id"), "period").agg(F.sum("trips").alias("arrivals"))
dep = edges_period.groupBy(F.col("src").alias("id"), "period").agg(F.sum("trips").alias("departures"))
periods = spark.createDataFrame([("matin",), ("journee",), ("soir",)], ["period"])
net = (vertices.select("id", "name", "city", "district", "zone_type", "capacity", "lat", "lon")
       .crossJoin(periods)
       .join(arr, ["id", "period"], "left").join(dep, ["id", "period"], "left")
       .fillna(0, ["arrivals", "departures"])
       .withColumn("net", F.col("arrivals") - F.col("departures"))
       .withColumn("net_per_day", F.round(F.col("net") / n_days, 2))
       .withColumn("net_ratio", F.round(F.col("net_per_day") / F.col("capacity"), 3))
       .withColumn("role", F.when(F.col("net_ratio") <= -args.net_threshold, "source (se vide)")
                            .when(F.col("net_ratio") >= args.net_threshold, "puits (sature)")
                            .otherwise("equilibre"))
       .cache())
net.filter("role != 'equilibre'").groupBy("city", "period", "role").count().orderBy("city", "period", "role").show(30)
note("stations qui se vident le plus (toutes periodes) :")
net_all = (net.groupBy("id", "name", "city", "zone_type", "capacity")
              .agg(F.sum("net").alias("net"), F.sum("arrivals").alias("arrivals"), F.sum("departures").alias("departures"))
              .withColumn("net_per_day", F.round(F.col("net") / n_days, 2)))
for r in net_all.orderBy("net").limit(5).collect():
    note(f"  {r.id} {r.name:<28} {r.city:<10} departs={r.departures:<4} arrivees={r.arrivals:<4} "
         f"solde/jour={r.net_per_day}")
export(net, "gf_net_balance")

# %% [markdown]
# ## 5. PageRank (GraphFrames) - pour la comparaison avec GraphX

# %%
banner("5. PageRank GraphFrames (resetProbability = 0.15, 20 iterations)")
t0 = time.perf_counter()
pr = g.pageRank(resetProbability=0.15, maxIter=20)
pagerank = pr.vertices.select("id", "name", "city", "zone_type", F.round("pagerank", 6).alias("pagerank")).cache()
pagerank.count()
record_timing("p6_gf_pagerank", time.perf_counter() - t0)
pagerank.orderBy(F.desc("pagerank")).show(10, truncate=False)
export(pagerank, "gf_pagerank")

# PageRank du graphe inverse (dst -> src) : importance d'une station comme point de DEPART.
# Une station qui se vide (beaucoup de departs, peu d'arrivees) a un PageRank classique faible
# alors qu'elle alimente une grande partie du reseau : c'est ce score qui sert a la prioriser.
g_rev = GraphFrame(vertices, edges.select(F.col("dst").alias("src"), F.col("src").alias("dst"), "trips"))
pagerank_out = (g_rev.pageRank(resetProbability=0.15, maxIter=20).vertices
                     .select("id", F.round("pagerank", 6).alias("pagerank_out")).cache())
pagerank_out.count()

# %% [markdown]
# ## 6. Recommandation de reequilibrage
# Seuils explicites :
#   * |solde net par jour et par periode| / capacite >= net_threshold (0.10 par defaut : au-dela de 10 % de la capacite
#     par jour, la station se vide ou sature en moins de 10 jours ; 0.25 ne signalait que S-CAS-073)
#   * priorite = |ratio| x sqrt(PageRank / PageRank moyen de la ville) : une station centrale
#     en desequilibre penalise davantage le reseau. PageRank classique (arrivees) pour une station
#     a delester, PageRank du graphe inverse (departs) pour une station a reapprovisionner.
#   * corridor explicatif : arete la plus frequentee qui alimente (puits) ou vide (source) la station
# Couples camion (glouton par priorite) : chaque station a reapprovisionner est servie, dans la meme
# ville et la meme periode, d'abord par les stations a delester les plus proches, puis par les autres
# stations excedentaires (>= 1 vehicule/jour, sous le seuil : gares et centres d'affaires a grande
# capacite le matin), enfin par le depot si le surplus local ne suffit pas.

# %%
banner("6. Recommandation de reequilibrage")
net_pd = net.filter("role != 'equilibre'").toPandas()
pr_pd = pagerank.join(pagerank_out, "id").toPandas()
for c in ("pagerank", "pagerank_out"):
    pr_pd[c + "_norm"] = pr_pd[c] / pr_pd.groupby("city")[c].transform("mean")
net_pd = net_pd.merge(pr_pd[["id", "pagerank", "pagerank_out", "pagerank_norm", "pagerank_out_norm"]],
                      on="id", how="left")
net_pd["action"] = net_pd["role"].map({"source (se vide)": "reapprovisionner", "puits (sature)": "delester"})
net_pd["pr_norm"] = net_pd["pagerank_norm"].where(net_pd["action"] == "delester", net_pd["pagerank_out_norm"])
net_pd["priority"] = (net_pd["net_ratio"].abs() * net_pd["pr_norm"].pow(0.5)).round(3)
net_pd["vehicles_per_day"] = net_pd["net_per_day"].abs().apply(math.ceil)

# corridor principal qui explique le desequilibre
ep = edges_period.toPandas()
names = dict(zip(pr_pd["id"], pr_pd["name"]))


def main_corridor(row):
    if row["action"] == "reapprovisionner":
        sub = ep[(ep["src"] == row["id"]) & (ep["period"] == row["period"])]
        if sub.empty:
            return ""
        top = sub.sort_values("trips", ascending=False).iloc[0]
        return f"{row['id']} -> {top['dst']} ({names.get(top['dst'], '')}, {int(top['trips'])} trajets)"
    sub = ep[(ep["dst"] == row["id"]) & (ep["period"] == row["period"])]
    if sub.empty:
        return ""
    top = sub.sort_values("trips", ascending=False).iloc[0]
    return f"{top['src']} ({names.get(top['src'], '')}, {int(top['trips'])} trajets) -> {row['id']}"


net_pd["main_corridor"] = net_pd.apply(main_corridor, axis=1)
net_pd["reason"] = net_pd.apply(
    lambda r: (f"{'perd' if r['net'] < 0 else 'recoit'} {abs(r['net_per_day']):.1f} vehicules/jour en "
               f"periode {r['period']} pour {r['capacity']} bornes (ratio {r['net_ratio']:+.2f}, "
               f"seuil {args.net_threshold}) ; PageRank {'entrant' if r['action'] == 'delester' else 'sortant'} "
               f"x{r['pr_norm']:.2f} la moyenne de la ville"), axis=1)
stations_reco = net_pd.sort_values(["priority"], ascending=False)[
    ["city", "period", "id", "name", "district", "zone_type", "capacity", "arrivals", "departures", "net",
     "net_per_day", "net_ratio", "pagerank", "pagerank_out", "priority", "action", "vehicles_per_day", "main_corridor", "reason",
     "lat", "lon"]]


def haversine(a_lat, a_lon, b_lat, b_lon):
    p1, p2 = math.radians(a_lat), math.radians(b_lat)
    h = (math.sin((p2 - p1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(b_lon - a_lon) / 2) ** 2)
    return 6371 * 2 * math.asin(math.sqrt(h))


surplus = net.filter("net_per_day >= 1").select("id", "name", "city", "period", "net_per_day", "lat", "lon").toPandas()
moves = []
for (city, period), grp in stations_reco.groupby(["city", "period"]):
    need = grp[grp["action"] == "reapprovisionner"].sort_values("priority", ascending=False).to_dict("records")
    flagged = set(grp.loc[grp["action"] == "delester", "id"])
    have = surplus[(surplus["city"] == city) & (surplus["period"] == period)].to_dict("records")
    stock = {h["id"]: (math.ceil(h["net_per_day"]) if h["id"] in flagged else math.floor(h["net_per_day"]))
             for h in have}
    for n in need:
        remaining = n["vehicles_per_day"]
        for h in sorted(have, key=lambda h: (h["id"] not in flagged,
                                             haversine(n["lat"], n["lon"], h["lat"], h["lon"]))):
            if remaining <= 0:
                break
            q = min(remaining, stock[h["id"]])
            if q <= 0:
                continue
            stock[h["id"]] -= q
            remaining -= q
            moves.append({"city": city, "period": period, "from_station": h["id"], "from_name": h["name"],
                          "from_role": "a delester" if h["id"] in flagged else "excedent",
                          "to_station": n["id"], "to_name": n["name"], "vehicles": int(q),
                          "distance_km": round(haversine(n["lat"], n["lon"], h["lat"], h["lon"]), 2),
                          "priority": n["priority"]})
        if remaining > 0:     # pas assez de surplus dans la ville : depot central
            moves.append({"city": city, "period": period, "from_station": "DEPOT", "from_name": "Depot / atelier",
                          "from_role": "depot", "to_station": n["id"], "to_name": n["name"], "vehicles": int(remaining),
                          "distance_km": None, "priority": n["priority"]})
moves_pd = pd.DataFrame(moves)

pd.set_option("display.width", 220)
pd.set_option("display.max_colwidth", 70)
note(f"stations a traiter : {len(stations_reco)} "
     f"({(stations_reco.action == 'reapprovisionner').sum()} a reapprovisionner, "
     f"{(stations_reco.action == 'delester').sum()} a delester) | mouvements camion proposes : {len(moves_pd)}")
if not moves_pd.empty:
    note("origine des vehicules : " + ", ".join(f"{k}={int(v)}" for k, v in
                                                 moves_pd.groupby("from_role")["vehicles"].sum().items()))
note("Top 12 des stations prioritaires :")
note(stations_reco.head(12)[["city", "period", "id", "name", "net_per_day", "capacity", "net_ratio",
                             "priority", "action"]].to_string(index=False))
note("Top 12 des mouvements camion (station a delester -> station a reapprovisionner) :")
if not moves_pd.empty:
    note(moves_pd.sort_values("priority", ascending=False).head(12)[
        ["city", "period", "from_station", "from_name", "from_role", "to_station", "to_name", "vehicles",
         "distance_km"]
    ].to_string(index=False))
stations_reco.to_csv(RESULTS / "part6_rebalancing_stations.csv", index=False)
moves_pd.to_csv(RESULTS / "part6_rebalancing_moves.csv", index=False)
export(spark.createDataFrame(stations_reco.drop(columns=["lat", "lon"])), "rebalancing_stations")
if not moves_pd.empty:
    export(spark.createDataFrame(moves_pd.fillna({"distance_km": -1.0})), "rebalancing_moves")

# %% [markdown]
# ## 7. Verification des scenarios injectes par producer.py

# %%
banner("7. Verification des scenarios injectes")
sc_lines = []
# a) station qui se vide
drain = SCENARIOS["draining_station"]
rank = net_all.filter("city = 'Casablanca'").orderBy("net").select("id").rdd.flatMap(lambda r: r).collect()
d = net_all.filter(F.col("id") == drain).first()
sc_lines.append(f"[station qui se vide] {drain} ({d.name}) : departs={d.departures} arrivees={d.arrivals} "
                f"solde/jour={d.net_per_day} -> rang {rank.index(drain) + 1} des soldes les plus negatifs de "
                f"Casablanca {'OK' if rank.index(drain) == 0 else ''}")
# b) boucle touristique
a, b, c = SCENARIOS["tourist_loop"]
tri = triangles.toPandas()
cyc = {(a, b, c), (b, c, a), (c, a, b)}
hit = tri[[tuple(x) in cyc for x in tri[["station_a", "station_b", "station_c"]].values]]
if not hit.empty:
    pos = hit.index[0] + 1
    sc_lines.append(f"[boucle touristique] {a} -> {b} -> {c} -> {a} retrouvee : {hit.iloc[0]['loop']} "
                    f"(min {hit.iloc[0]['min_trips']} trajets/arete, rang {pos}/{len(tri)} des boucles) OK")
else:
    sc_lines.append(f"[boucle touristique] {a}->{b}->{c}->{a} NON retrouvee")
# c) flux pendulaires : trajets residentiel -> zones d'emploi, matin vs soir
home, work = SCENARIOS["commute"]["home_zones"], SCENARIOS["commute"]["work_zones"]
zt = vertices.select("id", "zone_type")
flows = (edges_period.join(zt.select(F.col("id").alias("src"), F.col("zone_type").alias("zs")), "src")
                     .join(zt.select(F.col("id").alias("dst"), F.col("zone_type").alias("zd")), "dst")
                     .withColumn("dir", F.when(F.col("zs").isin(home) & F.col("zd").isin(work), "residentiel->travail")
                                         .when(F.col("zs").isin(work) & F.col("zd").isin(home), "travail->residentiel"))
                     .filter("dir IS NOT NULL")
                     .groupBy("period").pivot("dir").agg(F.sum("trips")).orderBy("period").toPandas())
for _, r in flows.iterrows():
    ratio = r["residentiel->travail"] / max(1, r["travail->residentiel"])
    sc_lines.append(f"[flux pendulaires] periode {r['period']:<8} residentiel->travail={int(r['residentiel->travail'])} "
                    f"travail->residentiel={int(r['travail->residentiel'])} ratio={ratio:.2f}")
work_net = (net.filter(F.col("zone_type").isin(work)).groupBy("period").agg(F.sum("net").alias("net")).toPandas())
sc_lines.append("[flux pendulaires] solde net des stations d'emploi : " +
                ", ".join(f"{r.period}={int(r.net):+d}" for r in work_net.itertuples()) +
                "  (positif le matin, negatif le soir attendu)")
# d) vehicule defectueux
fv = (silver.filter("status = 'FAULT_REPORTED'").groupBy("vehicle_id").count()
            .orderBy(F.desc("count")).limit(3).collect())
sc_lines.append(f"[vehicule defectueux] top signalements : " + ", ".join(f"{r.vehicle_id}={r['count']}" for r in fv) +
                (" OK" if fv and fv[0].vehicle_id == SCENARIOS["faulty_vehicle"] else ""))
for line in sc_lines:
    note(line)

save_text("part6_graphframes_report.txt", "\n".join(report) + "\n")
print(f"\nResultats Parquet : {OUT}/result_type=*/city=*/")
spark.stop()
