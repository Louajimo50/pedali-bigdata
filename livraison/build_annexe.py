# -*- coding: utf-8 -*-
"""Annexe de preuves (captures obligatoires de l'enonce, section 4.1-3) -> PDF via Edge headless.

    python livraison/build_annexe.py [dossier_sortie]
"""
import html
import re
import subprocess
import sys
from pathlib import Path

PROJ = Path(__file__).resolve().parents[1]
R = PROJ / "results"
C = R / "captures"
OUT = Path(sys.argv[1]) if len(sys.argv) > 1 else PROJ / "livraison"
EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"


def lines(path):
    return path.read_text(encoding="utf-8", errors="replace").splitlines()


def pre(text_lines, w=165):
    out = [l if len(l) <= w else l[: w - 1] + "…" for l in text_lines]
    return "<pre>" + html.escape("\n".join(out)) + "</pre>"


def img(name, cap, width="100%"):
    return (f'<figure><img src="{(C / name).as_uri() if not name.startswith("/") else Path(name).as_uri()}" '
            f'style="width:{width}"><figcaption>{cap}</figcaption></figure>')


def block(path, start_pat, n, w=165):
    ls = lines(path)
    i = next(k for k, l in enumerate(ls) if re.search(start_pat, l))
    return pre(ls[i:i + n], w)


console = lines(R / "part4_console.log")
# 3 micro-batches successifs du flux brut (append) + 1 batch complete
raw_idx = [i for i, l in enumerate(console) if l.startswith("Batch: ")]
raw_batches = []
for i in raw_idx:
    hdr = console[i + 3] if i + 3 < len(console) else ""
    if hdr.startswith("|trip_id") and len(raw_batches) < 3:
        raw_batches += console[i - 1:i + 2] + console[i + 2:i + 9] + ["…"]
cs = next(i for i, l in enumerate(console) if l.startswith("|city      |status"))
cs2 = [i for i, l in enumerate(console) if l.startswith("|city      |status")][1]
complete = console[cs2 - 4:cs2 + 23]

mcls = lines(R / "proofs" / "mc_ls_lake.txt")
def first_with(prefix, k=2):
    return [l for l in mcls if l.split()[-1].startswith(prefix)][:k] if mcls else []
mc_extract = [mcls[0]]
for pfx in ["bronze/history/", "bronze/trips_raw/ingest_date", "silver/trips_history/city=", "silver/trips_clean/city=",
            "gold/kpi_city_10min/", "gold/kpi_city_sliding/", "gold/user_sessions/", "gold/graph_input/",
            "gold/graph_analysis/", "checkpoints/silver_trips_clean/offsets", "checkpoints/silver_trips_clean/commits"]:
    mc_extract += first_with(pfx, 2) + ["   …"]
mc_extract.append(f"({len(mcls) - 1} objets au total)")

gstats = lines(R / "part6_graphframes_report.txt")
graphx = lines(R / "part6_graphx_report.txt")
ga = [l.split()[-1] for l in mcls if "gold/graph_analysis/" in l]
types = {}
for p_ in ga:
    m = re.search(r"result_type=([^/]+)/(?:city=([^/]+)/)?", p_)
    if m:
        types.setdefault(m.group(1), set()).add(m.group(2) or "-")
exports = ["lake/gold/graph_analysis/  (Parquet, partitionne par result_type puis city)"] + \
          [f"  result_type={t:<22} city = {', '.join(sorted(c for c in v if c != '-')) or '(global)'}"
           for t, v in sorted(types.items())]

CSS = """
@page { size: A4; margin: 12mm 12mm 13mm 12mm;
  @bottom-center { content: "Pedali.ma — Annexe de preuves — page " counter(page) " / " counter(pages); font: 8pt 'Segoe UI', sans-serif; color:#667; } }
body { font-family: 'Segoe UI', Calibri, Arial, sans-serif; font-size: 9.6pt; line-height: 1.35; color:#1b1d22; }
.logos { display:flex; justify-content:space-between; align-items:center; margin-bottom:8px; }
.head { border-bottom: 2.5px solid #1f3a93; padding-bottom: 6px; margin-bottom: 8px; }
.head .t { font-size: 17pt; font-weight: 700; color:#1f3a93; } .head .m { font-size: 9.5pt; color:#444; }
h1 { font-size: 12.5pt; color:#1f3a93; border-bottom: 1.2px solid #c9d3ea; margin: 12px 0 5px; padding-bottom: 2px; page-break-after: avoid; }
h2 { font-size: 10.5pt; margin: 8px 0 3px; color:#23304f; page-break-after: avoid; }
p { margin: 3px 0 5px; }
pre { font-family: Consolas, monospace; font-size: 6.6pt; line-height: 1.2; background:#0f172a; color:#e2e8f0; border-radius: 4px;
      padding: 6px 8px; white-space: pre-wrap; word-break: break-all; page-break-inside: avoid; margin: 4px 0 8px; }
figure { margin: 5px 0 9px; text-align: center; page-break-inside: avoid; }
figure img { border: 1px solid #cfd6df; }
figcaption { font-size: 8.2pt; color:#445; font-style: italic; margin-top: 2px; }
.row { display: flex; gap: 10px; align-items: flex-start; } .row > * { flex: 1; }
.page { page-break-before: always; }
code { font-family: Consolas, monospace; font-size: 8.6pt; background:#f1f3f7; padding: 0 2px; }
"""

body = f"""
<div class="logos"><img src="{(PROJ / 'rapport' / 'assets' / 'logo_emsi.png').as_uri()}" style="height:13mm"><img src="{(PROJ / 'rapport' / 'assets' / 'logo_honoris.png').as_uri()}" style="height:11mm"></div>
<div class="head"><div class="t">Pedali.ma — Annexe : captures et preuves d'exécution</div>
<div class="m"><b>Binôme : MOHAFID Yassine — BARKAT Aymane</b> · Écosystème Big Data 2 — EMSI 2026-2027 ·
Liste des preuves obligatoires de l'énoncé (section 4.1, point 3). Captures prises dans le Spark History Server et
les interfaces web ; sorties texte copiées de <code>results/</code>.</div></div>

<h1>A1 — Spark Master UI : deux Workers actifs (Partie 1)</h1>
{img("01_spark_master_ui.png", "http://localhost:8080 — 2 Workers ALIVE, 4 cœurs, 2 Go au total")}
{pre(lines(R / "part1_cluster.txt"))}

<h1>A2 — Bucket <code>lake</code> dans MinIO et topic Kafka (Partie 1)</h1>
<p>Le bucket <code>lake</code> est créé au démarrage (variable <code>MINIO_DEFAULT_BUCKETS</code> et conteneur <code>mc</code>).
Taille par couche (<code>mc du --depth 3 local/lake</code>) et description du topic <code>trips</code> :</p>
<div class="row">{pre(lines(R / "proofs" / "mc_du_lake.txt"))}{pre(lines(R / "proofs" / "kafka_topic.txt"), 95)}</div>

<div class="page"></div>
<h1>A3 — DAG et stages dans la Spark UI (Parties 2 et 3)</h1>
<div class="row">
{img("02_dag_partie2_job4.png", "Partie 2 — job 4 (durée moyenne, part2_rdd.py:75) : 3 stages, le stage 8 est sauté (RDD en cache)", "100%")}
<div>{img("02b_jobs_partie2.png", "Partie 2 — liste des 8 jobs : chaque action (count, collect, takeOrdered) déclenche un job")}
{img("03_dag_partie3_sortmerge.png", "Partie 3 — job 62 (jointure forcée en SortMergeJoin) : 5 stages séparés par des Exchange")}</div>
</div>

<h1>A4 — <code>explain(True)</code> sur la jointure (Partie 3)</h1>
<div class="row">
{img("04_sql_broadcasthashjoin.png", "Graphe SQL : BroadcastExchange puis BroadcastHashJoin (stations diffusées)", "78%")}
{img("04b_sql_sortmergejoin.png", "Broadcast désactivé : Exchange + Sort de chaque côté, puis SortMergeJoin", "100%")}
</div>
<div class="page"></div>
<h2>Plans logique, optimisé et physique (extrait de <code>results/part3_explain.txt</code>)</h2>
{pre(lines(R / "part3_explain.txt")[:62], 170)}

<div class="page"></div>
<h1>A5 — Sink console avec plusieurs micro-batches (Partie 4)</h1>
<p>Flux brut en mode <code>append</code> (3 micro-batches successifs, 8 lignes affichées chacun) puis comptage par ville et
statut en mode <code>complete</code> :</p>
{pre(raw_batches, 170)}
{pre(complete)}
<h2>Watermark de 10 min : événements en retard (<code>results/part4_late_events.log</code>)</h2>
{pre(lines(R / "part4_late_events.log")[:6] + ["…"] + [l for l in lines(R / "part4_late_events.log") if "accepte" in l][:3], 175)}
<div class="row">
{img("05_streaming_partie4_requetes.png", "Onglet Structured Streaming : les 5 requêtes de la Partie 4")}
</div>
{img("05b_streaming_partie4_stats.png", "Requête city_status : débit d'entrée ~20 événements/s, durée des batches", "52%")}

<div class="page"></div>
<h1>A6 — <code>mc ls --recursive local/lake/</code> : couches Bronze, Silver et Gold</h1>
<p>Extrait (2 objets par dossier) de <code>results/proofs/mc_ls_lake.txt</code> :</p>
{pre(mc_extract, 170)}

<h1>A7 — <code>DESCRIBE HISTORY</code> sur la table Delta Gold <code>kpi_city_10min</code> (Partie 5)</h1>
{block(R / "part5_check3.log", r"DESCRIBE HISTORY", 14, 175)}

<h1>A8 — <code>kafka-consumer-groups.sh --describe</code> et checkpoint (Partie 5)</h1>
{pre(lines(R / "proofs" / "kafka_consumer_groups.txt"), 175)}
<p>Le CURRENT-OFFSET du groupe <code>pedali-silver_trips_clean</code> est égal, partition par partition, au contenu de
<code>checkpoints/silver_trips_clean/offsets/13</code> :</p>
{pre([l if len(l) < 140 else l[:139] + "…" for l in lines(R / "proofs" / "checkpoint_offsets.txt")])}
<h2>Reprise après arrêt : comptages Kafka vs Silver avant l'arrêt et après la reprise</h2>
<div class="row"><div><p>Avant l'arrêt (<code>part5_check1.log</code>, batch 1) :</p>{block(R / "part5_check1.log", r"messages Kafka dans la plage", 12, 90)}</div>
<div><p>Après la reprise (<code>part5_check2.log</code>, batch 7) :</p>{block(R / "part5_check2.log", r"messages Kafka dans la plage", 12, 90)}</div></div>
{img("06b_streaming_partie5_stats.png", "Requête silver_trips_clean après reprise (même id, nouveau runId) : rattrapage de l'arriéré puis régime établi", "52%")}

<div class="page"></div>
<h1>A9 — Partie 6 : graphe stations–trajets (GraphFrames et GraphX)</h1>
<h2>Modèle du graphe</h2>
<pre>Sommets  stations(id, name, city, district, zone_type, capacity, lat, lon)                       400 sommets
Arêtes   TRIP src -> dst agrégées par couple : trips, avg_duration_s, avg_distance_km,
         trips_matin, trips_journee, trips_soir   (+ table edges_period par (src, dst, period))     10 895 arêtes
Exclus   arêtes orphelines (stations décommissionnées S-XXX-9xx) : 23 trajets ; boucles src = dst : 209 (graph_input/loops)
GraphX   VertexId (Long) = zipWithIndex sur les identifiants triés ; Graph(verticesRDD, edgesRDD)</pre>
<h2>Motifs GraphFrames, soldes nets, rééquilibrage et scénarios retrouvés</h2>
{pre(gstats, 175)}
<div class="page"></div>
<h2>PageRank, composantes et plus courts chemins GraphX (Scala)</h2>
{pre(graphx[5:56], 160)}
<h2>Comparaison GraphFrames / GraphX (degrés et PageRank)</h2>
{pre(lines(R / "part6_comparison.txt"), 160)}
<h2>Exports Parquet (<code>mc ls local/lake/gold/graph_analysis/</code>)</h2>
{pre(exports)}
<h2>Visualisation du réseau et tableau de bord d'exploitation</h2>
<div class="row">
{img(str(R / "part6_network_Marrakech.png"), "Marrakech : taille = PageRank, épaisseur = trajets ; boucle touristique visible")}
{img(str(R / "part6_network_Casablanca.png"), "Casablanca : contour rouge = à réapprovisionner, bleu = à délester")}
</div>
{img("09c_dashboard_reequilibrage.png", "Tableau de bord Streamlit (http://localhost:8501) — onglet Rééquilibrage : 45 stations à réapprovisionner, 28 à délester, 113 véhicules/jour", "92%")}
<div class="row">
{img("09_dashboard_temps_reel.png", "Onglet Temps réel : KPI Gold Delta de la Partie 5")}
{img("09b_dashboard_reseau.png", "Onglet Réseau de stations : carte et PageRank")}
</div>
"""

page = f"""<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8"><title>Pedali.ma — Annexe de preuves</title>
<style>{CSS}</style></head><body>{body}</body></html>"""
OUT.mkdir(parents=True, exist_ok=True)
h = OUT / "_annexe.html"
h.write_text(page, encoding="utf-8")
pdf = OUT / "Annexe_Preuves_Pedali.pdf"
subprocess.run([EDGE, "--headless=new", "--disable-gpu", "--no-pdf-header-footer", "--allow-file-access-from-files",
                f"--print-to-pdf={pdf}", h.as_uri()], check=True, timeout=180)
h.unlink()
import pymupdf  # noqa: E402
print(pdf, "pages =", pymupdf.open(pdf).page_count)
