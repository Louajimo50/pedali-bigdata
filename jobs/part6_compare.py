# %% [markdown]
# # Partie 6 - Comparaison GraphX (Scala) / GraphFrames (PySpark) sur le meme graphe
#     docker compose exec jupyter spark-submit /opt/pedali/jobs/part6_compare.py

# %%
import json

import pandas as pd
from pyspark.sql import functions as F

from common import GOLD, RESULTS, banner, get_spark, save_text

spark = get_spark("pedali-part6-compare")
OUT = f"{GOLD}/graph_analysis"
lines = []


def note(s=""):
    print(s, flush=True)
    lines.append(str(s))


def load(rt):
    return spark.read.parquet(f"{OUT}/result_type={rt}")


# %%
banner("Degres : GraphFrames vs GraphX")
gf_d = load("gf_degrees").select("id", "city", *[F.col(c).alias(f"gf_{c}") for c in
                                                ["inDegree", "outDegree", "degree", "in_trips", "out_trips"]])
gx_d = load("gx_degrees").select("id", *[F.col(c).alias(f"gx_{c}") for c in
                                         ["inDegree", "outDegree", "degree", "in_trips", "out_trips"]])
deg = gf_d.join(gx_d, "id", "full_outer").toPandas()
note(f"stations comparees : {len(deg)}")
for c in ["inDegree", "outDegree", "degree", "in_trips", "out_trips"]:
    diff = (deg[f"gf_{c}"].fillna(0) - deg[f"gx_{c}"].fillna(0)).abs()
    note(f"  {c:<10} ecart max = {diff.max():.0f} | stations differentes = {(diff > 0).sum()}")

# %%
banner("PageRank : GraphFrames vs GraphX (meme graphe, 20 iterations, reset 0.15)")
gf_p = load("gf_pagerank").select("id", "city", "name", F.col("pagerank").alias("gf_pagerank"))
gx_p = load("gx_pagerank").select("id", F.col("pagerank").alias("gx_pagerank"),
                                  F.col("pagerank_weighted").alias("gx_pagerank_weighted"))
pr = gf_p.join(gx_p, "id").toPandas()
for c in ["gf_pagerank", "gx_pagerank", "gx_pagerank_weighted"]:
    pr[c + "_norm"] = pr[c] / pr[c].sum()
note(f"somme des scores : GraphFrames = {pr.gf_pagerank.sum():.2f}, GraphX = {pr.gx_pagerank.sum():.2f} "
     f"(nombre de sommets = {len(pr)})")
d = (pr.gf_pagerank_norm - pr.gx_pagerank_norm).abs()
note(f"ecart absolu max apres normalisation : {d.max():.2e}")
note(f"correlation de Pearson  : {pr.gf_pagerank.corr(pr.gx_pagerank):.6f}")
spearman = lambda a, b: a.rank().corr(b.rank())     # Pearson sur les rangs (evite la dependance scipy)
note(f"correlation de Spearman : {spearman(pr.gf_pagerank, pr.gx_pagerank):.6f}")
note(f"Spearman PageRank non pondere vs pondere (GraphX multigraphe) : "
     f"{spearman(pr.gx_pagerank, pr.gx_pagerank_weighted):.3f}")
top_gf = pr.sort_values("gf_pagerank", ascending=False).head(10)
top_gx = pr.sort_values("gx_pagerank", ascending=False).head(10)
top_w = pr.sort_values("gx_pagerank_weighted", ascending=False).head(10)
note(f"top 10 identiques : {list(top_gf.id) == list(top_gx.id)}")
cmp = pd.DataFrame({"rang": range(1, 11),
                    "GraphFrames": [f"{r.id} {r.name[:22]} ({r.gf_pagerank:.3f})" for r in top_gf.itertuples()],
                    "GraphX": [f"{r.id} ({r.gx_pagerank:.3f})" for r in top_gx.itertuples()],
                    "GraphX pondere": [f"{r.id} {r.name[:22]} ({r.gx_pagerank_weighted:.3f})" for r in top_w.itertuples()]})
note(cmp.to_string(index=False))
pr.to_csv(RESULTS / "part6_pagerank_comparison.csv", index=False)

# %%
banner("Temps d'execution")
gf_t = json.loads((RESULTS / "timings.json").read_text())
gx_t = {r.step: r.seconds for r in load("gx_timings").collect()}
rows = [("degres", gf_t.get("p6_gf_degrees"), gx_t.get("gx_degrees")),
        ("PageRank (20 it.)", gf_t.get("p6_gf_pagerank"), gx_t.get("gx_pagerank")),
        ("motif aller-retour", gf_t.get("p6_gf_motif_roundtrip"), None),
        ("motif boucle 3 stations", gf_t.get("p6_gf_motif_triangle"), None),
        ("composantes connexes", None, gx_t.get("gx_connected_components")),
        ("plus courts chemins", None, gx_t.get("gx_shortest_paths"))]
fmt = lambda v: f"{v:6.2f} s" if v is not None else "     -  "
note(f"{'etape':<26}{'GraphFrames':>12}{'GraphX':>12}")
for name, a, b in rows:
    note(f"{name:<26}{fmt(a):>12}{fmt(b):>12}")

comparison = spark.createDataFrame(pr[["id", "city", "gf_pagerank", "gx_pagerank", "gx_pagerank_weighted"]])
comparison.write.mode("overwrite").partitionBy("city").parquet(f"{OUT}/result_type=comparison_pagerank")
save_text("part6_comparison.txt", "\n".join(lines) + "\n")
spark.stop()
