"""
Elements partages par tous les jobs PySpark Pedali : chemins du lac, schemas explicites,
creation de la SparkSession, mesure des temps d'execution et sauvegarde des resultats.
"""
import json
import os
import time
from contextlib import contextmanager
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType,
                               TimestampType)

# ------------------------------------------------------------------ chemins
LAKE = "s3a://lake"
BRONZE = f"{LAKE}/bronze"
SILVER = f"{LAKE}/silver"
GOLD = f"{LAKE}/gold"
CHECKPOINTS = f"{LAKE}/checkpoints"
STATIONS_PATH = f"{LAKE}/ref/stations/stations.json"
HISTORY_PATH = f"{BRONZE}/history/trips_history.jsonl"

ROOT = Path(os.getenv("PEDALI_HOME", "/opt/pedali"))
RESULTS = ROOT / "results"
RESULTS.mkdir(parents=True, exist_ok=True)
SCENARIOS = json.loads((ROOT / "data" / "scenarios.json").read_text(encoding="utf-8"))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "trips")

# ------------------------------------------------------------------ schemas explicites (pas d'inference)
TRIP_SCHEMA = StructType([
    StructField("trip_id", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("vehicle_id", StringType(), True),
    StructField("vehicle_type", StringType(), True),      # BIKE | EBIKE | SCOOTER
    StructField("start_station", StringType(), True),
    StructField("end_station", StringType(), True),       # null sauf ENDED
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),            # RESERVED | UNLOCKED | ENDED | CANCELLED | FAULT_REPORTED
    StructField("duration_s", IntegerType(), True),       # null sauf ENDED
    StructField("distance_km", DoubleType(), True),       # null sauf ENDED
    StructField("battery_pct", IntegerType(), True),      # null pour BIKE
    StructField("price_mad", DoubleType(), True),         # null sauf ENDED
    StructField("event_time", TimestampType(), True),     # ISO-8601 UTC
])

STATION_SCHEMA = StructType([
    StructField("station_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("district", StringType(), True),
    StructField("zone_type", StringType(), True),
    StructField("capacity", IntegerType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
])


# ------------------------------------------------------------------ session
def get_spark(app_name, **conf):
    """SparkSession connectee au Master standalone (config S3A/Delta dans spark-defaults.conf)."""
    b = SparkSession.builder.appName(app_name)
    for k, v in conf.items():
        b = b.config(k.replace("__", "."), v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def wait_for_executors(spark, n=2, timeout=60):
    """Attend que les executors soient enregistres (sinon defaultParallelism est sous-estime)."""
    sc = spark.sparkContext
    t0 = time.time()
    while time.time() - t0 < timeout:
        # getExecutorMemoryStatus inclut le driver
        if sc._jsc.sc().getExecutorMemoryStatus().size() - 1 >= n:
            return True
        time.sleep(1)
    return False


def read_stations(spark):
    return spark.read.schema(STATION_SCHEMA).json(STATIONS_PATH)


def trip_band_col(col="duration_s"):
    """Version native (sans UDF) de trip_band : court < 10 min <= moyen <= 30 min < long."""
    c = F.col(col)
    return (F.when(c.isNull(), F.lit(None))
             .when(c < 600, "court")
             .when(c <= 1800, "moyen")
             .otherwise("long"))


# ------------------------------------------------------------------ affichage / resultats
def banner(title):
    line = "=" * 90
    print(f"\n{line}\n  {title}\n{line}", flush=True)


_TIMINGS_FILE = RESULTS / "timings.json"


def record_timing(key, seconds):
    data = json.loads(_TIMINGS_FILE.read_text()) if _TIMINGS_FILE.exists() else {}
    data[key] = round(seconds, 3)
    _TIMINGS_FILE.write_text(json.dumps(data, indent=2, sort_keys=True))


@contextmanager
def timed(key, label=None):
    """Mesure le temps d'une action Spark et l'enregistre dans results/timings.json."""
    t0 = time.perf_counter()
    yield
    dt = time.perf_counter() - t0
    record_timing(key, dt)
    print(f"  [temps] {label or key} : {dt:.2f} s", flush=True)


def save_text(name, text):
    p = RESULTS / name
    p.write_text(text, encoding="utf-8")
    print(f"  -> {p}")


def save_rows(name, header, rows):
    """Ecrit un petit tableau (liste de tuples) en CSV dans results/."""
    import csv
    p = RESULTS / name
    with open(p, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print(f"  -> {p}")


def print_table(header, rows):
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) if rows else len(str(h))
              for i, h in enumerate(header)]
    fmt = " | ".join(f"{{:<{w}}}" for w in widths)
    print(fmt.format(*header))
    print("-+-".join("-" * w for w in widths))
    for r in rows:
        print(fmt.format(*r))


def explain_string(df, mode="extended"):
    """Equivalent de df.explain(True) mais renvoye sous forme de chaine (pour le rapport)."""
    return df.sparkSession._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), mode)


def hadoop_ls(spark, path, recursive=False):
    """Liste un chemin s3a:// via l'API Hadoop FileSystem (utilise pour les checkpoints)."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(conf)
    if not fs.exists(p):
        return []
    out = []
    it = fs.listFiles(p, recursive) if recursive else None
    if it is not None:
        while it.hasNext():
            st = it.next()
            out.append((st.getPath().toString(), st.getLen()))
    else:
        for st in fs.listStatus(p):
            out.append((st.getPath().toString(), st.getLen()))
    return sorted(out)


def hadoop_cat(spark, path):
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(conf)
    stream = fs.open(p)
    reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, "UTF-8"))
    lines = []
    line = reader.readLine()
    while line is not None:
        lines.append(line)
        line = reader.readLine()
    reader.close()
    return "\n".join(lines)
