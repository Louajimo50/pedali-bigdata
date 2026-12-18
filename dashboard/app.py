"""
Tableau de bord d'exploitation Pedali.ma (http://localhost:8501)
Lit directement la couche Gold dans MinIO :
  - Delta  : gold/kpi_city_10min, gold/kpi_city_sliding, gold/user_sessions  (Partie 5)
  - Parquet: gold/graph_analysis/result_type=*                             (Partie 6)
"""
import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import pyarrow.dataset as ds
import streamlit as st
from deltalake import DeltaTable
from pyarrow import fs

ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
KEY, SECRET = os.getenv("S3_KEY", "minioadmin"), os.getenv("S3_SECRET", "minioadmin")
STORAGE = {"AWS_ACCESS_KEY_ID": KEY, "AWS_SECRET_ACCESS_KEY": SECRET, "AWS_ENDPOINT_URL": ENDPOINT,
           "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true", "AWS_S3_ALLOW_UNSAFE_RENAME": "true"}
S3 = fs.S3FileSystem(access_key=KEY, secret_key=SECRET, region="us-east-1",
                     endpoint_override=ENDPOINT.split("://")[1], scheme=ENDPOINT.split("://")[0])
RESULTS = Path("/results")

st.set_page_config(page_title="Pedali - exploitation", layout="wide")


@st.cache_data(ttl=30)
def delta(name):
    try:
        return DeltaTable(f"s3://lake/gold/{name}", storage_options=STORAGE).to_pandas()
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=60)
def parquet(path):
    try:
        return ds.dataset(f"lake/gold/{path}", filesystem=S3, format="parquet",
                          partitioning="hive").to_table().to_pandas()
    except Exception:
        return pd.DataFrame()


def graph(result_type):
    return parquet(f"graph_analysis/result_type={result_type}")


st.title("Pedali.ma - tableau de bord d'exploitation")
if st.button("Rafraichir"):
    st.cache_data.clear()

tab_rt, tab_net, tab_reb = st.tabs(["Temps reel (Partie 5)", "Reseau de stations (Partie 6)", "Reequilibrage"])

# ------------------------------------------------------------------ temps reel
with tab_rt:
    kpi = delta("kpi_city_10min")
    sliding = delta("kpi_city_sliding")
    sessions = delta("user_sessions")
    if kpi.empty:
        st.info("Table Delta gold/kpi_city_10min vide : lancer jobs/part5_pipeline.py et le producteur Kafka.")
    else:
        kpi = kpi.sort_values("window_start")
        last = kpi[kpi.window_start == kpi.window_start.max()]
        c = st.columns(4)
        c[0].metric("Trajets termines (toutes fenetres)", f"{int(kpi.ended_trips.sum()):,}")
        c[1].metric("Chiffre d'affaires (MAD)", f"{kpi.revenue_mad.sum():,.0f}")
        c[2].metric("Duree moyenne (min)", f"{(kpi.avg_duration_s * kpi.ended_trips).sum() / kpi.ended_trips.sum() / 60:.1f}")
        c[3].metric("Derniere fenetre", str(kpi.window_start.max())[:16])
        col1, col2 = st.columns(2)
        col1.plotly_chart(px.bar(kpi, x="window_start", y="ended_trips", color="city", title="Trajets termines / 10 min"),
                          use_container_width=True)
        col2.plotly_chart(px.line(kpi, x="window_start", y="revenue_mad", color="city", markers=True,
                                  title="Chiffre d'affaires / 10 min (MAD)"), use_container_width=True)
    if not sliding.empty:
        sliding = sliding.sort_values("window_start")
        col1, col2 = st.columns(2)
        col1.plotly_chart(px.line(sliding, x="window_start", y="fault_rate", color="city", markers=True,
                                  title="Taux de pannes (fenetre 10 min glissant de 5 min)"), use_container_width=True)
        col2.plotly_chart(px.line(sliding, x="window_start", y="cancel_rate", color="city", markers=True,
                                  title="Taux d'annulation"), use_container_width=True)
    if not sessions.empty:
        st.subheader("Sessions usagers (session_window 5 min)")
        c = st.columns(3)
        c[0].metric("Sessions fermees", f"{len(sessions):,}")
        c[1].metric("Trajets par session (moy.)", f"{sessions.trips_in_session.mean():.2f}")
        c[2].metric("Duree moyenne de session (min)", f"{sessions.session_duration_s.mean() / 60:.1f}")

# ------------------------------------------------------------------ reseau
with tab_net:
    pr = graph("gf_pagerank")
    deg = graph("gf_degrees")
    if pr.empty:
        st.info("Lancer jobs/part6_graphframes.py pour produire gold/graph_analysis/.")
    else:
        city = st.selectbox("Ville", sorted(pr.city.unique()))
        img = RESULTS / f"part6_network_{city}.png"
        col1, col2 = st.columns([3, 2])
        if img.exists():
            col1.image(str(img), caption=f"Reseau {city} (taille = PageRank, epaisseur = trajets)")
        top = pr[pr.city == city].sort_values("pagerank", ascending=False).head(15)
        col2.plotly_chart(px.bar(top, x="pagerank", y="name", orientation="h", color="zone_type",
                                 title="Stations les plus centrales (PageRank)").update_yaxes(autorange="reversed"),
                          use_container_width=True)
        if not deg.empty:
            d = deg[deg.city == city].sort_values("net_trips")
            st.plotly_chart(px.bar(pd.concat([d.head(10), d.tail(10)]), x="name", y="net_trips", color="zone_type",
                                   title="Solde net (arrivees - departs) : stations qui se vident / qui saturent"),
                            use_container_width=True)
        tri = graph("gf_motif_triangle")
        if not tri.empty:
            st.subheader("Boucles de 3 stations les plus frequentes")
            st.dataframe(tri[tri.city == city].sort_values("min_trips", ascending=False).head(10),
                         use_container_width=True, hide_index=True)

# ------------------------------------------------------------------ reequilibrage
with tab_reb:
    reco = graph("rebalancing_stations")
    moves = graph("rebalancing_moves")
    if reco.empty:
        st.info("Pas encore de recommandations (jobs/part6_graphframes.py).")
    else:
        f_city = st.multiselect("Villes", sorted(reco.city.unique()), default=sorted(reco.city.unique()))
        f_period = st.multiselect("Periodes", ["matin", "journee", "soir"], default=["matin", "journee", "soir"])
        r = reco[reco.city.isin(f_city) & reco.period.isin(f_period)].sort_values("priority", ascending=False)
        c = st.columns(3)
        c[0].metric("Stations a reapprovisionner", int((r.action == "reapprovisionner").sum()))
        c[1].metric("Stations a delester", int((r.action == "delester").sum()))
        c[2].metric("Vehicules a deplacer / jour", int(r[r.action == "reapprovisionner"].vehicles_per_day.sum()))
        st.dataframe(r[["city", "period", "id", "name", "zone_type", "capacity", "net_per_day", "net_ratio",
                        "priority", "action", "main_corridor", "reason"]], use_container_width=True, hide_index=True)
        coords = parquet("graph_input/vertices")
        if not coords.empty and len(f_city) == 1:
            pts = (r.groupby(["id", "name", "action"], as_index=False)
                    .agg(priority=("priority", "max"), net_per_day=("net_per_day", "sum"))
                    .merge(coords[["id", "lat", "lon"]], on="id"))
            fig = px.scatter_mapbox(pts, lat="lat", lon="lon", color="action", size="priority", hover_name="name",
                                    hover_data={"id": True, "net_per_day": True, "lat": False, "lon": False},
                                    color_discrete_map={"reapprovisionner": "#d62728", "delester": "#1f77b4"},
                                    zoom=11.5, height=520, title=f"Stations a traiter - {f_city[0]}")
            st.plotly_chart(fig.update_layout(mapbox_style="open-street-map", margin=dict(l=0, r=0, t=40, b=0)),
                            use_container_width=True)
        elif not coords.empty:
            st.caption("Selectionner une seule ville pour afficher la carte des stations a traiter.")
        if not moves.empty:
            st.subheader("Tournees de camions proposees (station a delester -> station a reapprovisionner)")
            m = moves[moves.city.isin(f_city) & moves.period.isin(f_period)].sort_values("priority", ascending=False)
            st.dataframe(m, use_container_width=True, hide_index=True)
