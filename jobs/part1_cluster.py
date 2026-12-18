# %% [markdown]
# # Partie 1 - Mise en place du cluster et positionnement
# Verifie que la SparkSession est bien connectee au Master standalone, que les deux Workers
# fournissent des executors, que le bucket MinIO `lake` et le topic Kafka `trips` existent.
#
#     docker compose exec jupyter spark-submit /opt/pedali/jobs/part1_cluster.py

# %%
import socket

from common import (KAFKA_BOOTSTRAP, LAKE, TOPIC, banner, get_spark, hadoop_ls, save_text,
                    wait_for_executors)

spark = get_spark("pedali-part1-cluster")
sc = spark.sparkContext
wait_for_executors(spark, n=2)

# %%
banner("Partie 1 - SparkSession")
executors = sc._jsc.sc().getExecutorMemoryStatus()
# statusTracker : une entree par JVM (le driver + un executor par Worker)
exec_hosts = sorted(f"{e.host()}:{e.port()}" for e in sc._jsc.sc().statusTracker().getExecutorInfos())
info = {
    "Version de Spark": spark.version,
    "Master": sc.master,
    "appName": sc.appName,
    "applicationId": sc.applicationId,
    "sc.defaultParallelism (coeurs disponibles)": sc.defaultParallelism,
    "Driver (host)": f"{socket.gethostname()} / {sc.getConf().get('spark.driver.host', '?')}",
    "Executors enregistres (driver inclus)": executors.size(),
    "Hotes (driver + executors)": ", ".join(exec_hosts),
    "spark.executor.memory": sc.getConf().get("spark.executor.memory"),
    "spark.executor.cores": sc.getConf().get("spark.executor.cores"),
    "Spark UI du driver": sc.uiWebUrl,
}
lines = [f"{k:<45}: {v}" for k, v in info.items()]
print("\n".join(lines))

# %%
banner("Petit job distribue : repartition des taches sur les executors")
hosts = (sc.parallelize(range(sc.defaultParallelism * 4), sc.defaultParallelism * 4)
           .map(lambda _: socket.gethostname())
           .countByValue())
for h, n in sorted(hosts.items()):
    print(f"  executor sur {h:<20} : {n} taches")
lines.append("Taches par executor : " + ", ".join(f"{h}={n}" for h, n in sorted(hosts.items())))

# %%
banner("MinIO : contenu du bucket lake")
for path, size in hadoop_ls(spark, f"{LAKE}/"):
    print(f"  {path}")
    lines.append(f"lake: {path}")

# %%
banner("Kafka : topic trips")
try:
    from kafka import KafkaConsumer
    c = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
    parts = sorted(c.partitions_for_topic(TOPIC) or [])
    print(f"  topic '{TOPIC}' : {len(parts)} partitions -> {parts}")
    lines.append(f"Kafka topic {TOPIC} : {len(parts)} partitions {parts}")
    c.close()
except Exception as exc:  # pragma: no cover
    print(f"  Kafka injoignable : {exc}")

save_text("part1_cluster.txt", "\n".join(lines) + "\n")
spark.stop()
