# %% [markdown]
# # Partie 6 - Visualisation du reseau d'une ville
# Taille des sommets proportionnelle au PageRank, epaisseur des aretes proportionnelle au
# nombre de trajets, couleur = type de zone, contour rouge = station a reapprovisionner,
# contour bleu = station a delester.
#     docker compose exec jupyter spark-submit /opt/pedali/jobs/part6_visualize.py [--city Casablanca]

# %%
import argparse

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import networkx as nx  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

from common import GOLD, RESULTS, get_spark  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--city", default="all", help="ville a dessiner ou 'all'")
ap.add_argument("--min-trips", type=int, default=4, help="aretes affichees : trajets >= N")
args, _ = ap.parse_known_args()

spark = get_spark("pedali-part6-visualize")
OUT = f"{GOLD}/graph_analysis"
vertices = spark.read.parquet(f"{GOLD}/graph_input/vertices").toPandas()
edges = spark.read.parquet(f"{GOLD}/graph_input/edges").toPandas()
pr = spark.read.parquet(f"{OUT}/result_type=gf_pagerank").select("id", "pagerank").toPandas()
reco = spark.read.parquet(f"{OUT}/result_type=rebalancing_stations").select("id", "action", "priority").toPandas()
spark.stop()

ZONE_COLORS = {"gare": "#d62728", "centre_affaires": "#1f77b4", "universite": "#9467bd",
               "commercial": "#ff7f0e", "tourisme": "#2ca02c", "plage": "#17becf", "residentiel": "#8c8c8c"}
vertices = vertices.merge(pr, on="id", how="left")
actions = reco.groupby("id")["action"].agg(lambda s: "reapprovisionner" if "reapprovisionner" in set(s) else "delester")
cities = sorted(vertices.city.unique()) if args.city == "all" else [args.city]

for city in cities:
    v = vertices[vertices.city == city]
    e = edges[(edges.city == city) & (edges.trips >= args.min_trips)]
    G = nx.DiGraph()
    for r in v.itertuples():
        G.add_node(r.id, pos=(r.lon, r.lat), pr=r.pagerank, zone=r.zone_type, name=r.name)
    for r in e.itertuples():
        G.add_edge(r.src, r.dst, trips=r.trips)
    pos = nx.get_node_attributes(G, "pos")
    prs = [G.nodes[n]["pr"] for n in G.nodes]
    mean_pr = sum(prs) / len(prs)
    sizes = [40 + 260 * (p / mean_pr) for p in prs]
    colors = [ZONE_COLORS.get(G.nodes[n]["zone"], "#333") for n in G.nodes]
    edgecolors = ["red" if actions.get(n) == "reapprovisionner" else "blue" if actions.get(n) == "delester" else "white"
                  for n in G.nodes]
    max_t = max([d["trips"] for _, _, d in G.edges(data=True)] or [1])
    widths = [0.3 + 5 * d["trips"] / max_t for _, _, d in G.edges(data=True)]

    fig, ax = plt.subplots(figsize=(15, 11))
    nx.draw_networkx_edges(G, pos, ax=ax, width=widths, alpha=0.35, edge_color="#444", arrows=True,
                           arrowsize=6, connectionstyle="arc3,rad=0.08")
    nx.draw_networkx_nodes(G, pos, ax=ax, node_size=sizes, node_color=colors, edgecolors=edgecolors, linewidths=1.6)
    # etiquettes : 5 stations les plus centrales + 3 plus prioritaires a reequilibrer
    #              + extremites des 3 corridors les plus charges (ex. boucle touristique)
    top = sorted(G.nodes, key=lambda n: -G.nodes[n]["pr"])[:5]
    top += list(reco[reco.id.isin(list(G.nodes))].sort_values("priority", ascending=False).id.unique()[:3])
    for a, b, _ in sorted(G.edges(data=True), key=lambda x: -x[2]["trips"])[:3]:
        top += [a, b]
    for n in dict.fromkeys(top):
        x, y = pos[n]
        ax.annotate(G.nodes[n]["name"], (x, y), xytext=(6, 6), textcoords="offset points", fontsize=8,
                    bbox=dict(facecolor="white", alpha=0.75, edgecolor="none", pad=1))
    handles = [Line2D([0], [0], marker="o", color="w", markerfacecolor=c, markersize=9, label=z)
               for z, c in ZONE_COLORS.items()]
    handles += [Line2D([0], [0], marker="o", color="w", markeredgecolor="red", markerfacecolor="w", markersize=9,
                       markeredgewidth=2, label="a reapprovisionner"),
                Line2D([0], [0], marker="o", color="w", markeredgecolor="blue", markerfacecolor="w", markersize=9,
                       markeredgewidth=2, label="a delester")]
    ax.legend(handles=handles, loc="upper left", bbox_to_anchor=(1.01, 1), fontsize=8, framealpha=0.9)
    ax.set_title(f"Pedali - reseau {city} : taille = PageRank, epaisseur = trajets (aretes >= {args.min_trips} trajets)")
    ax.set_xlabel("longitude"); ax.set_ylabel("latitude")
    ax.tick_params(left=True, bottom=True, labelleft=True, labelbottom=True)
    fig.tight_layout()
    out = RESULTS / f"part6_network_{city}.png"
    fig.savefig(out, dpi=130)
    plt.close(fig)
    print(f"-> {out}  ({G.number_of_nodes()} stations, {G.number_of_edges()} aretes affichees)")
