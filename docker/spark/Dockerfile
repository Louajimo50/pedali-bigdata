# Image unique utilisee par le Master, les Workers, le History Server et Jupyter.
# Une seule image => meme version de Python cote driver et cote executors
# (sinon PySpark refuse de lancer les taches).
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# --- Dependances JVM (resolues une fois pour toutes, pas de --packages au runtime) ---
#   Kafka        : spark-sql-kafka 3.5.3 (+ kafka-clients, token-provider, commons-pool2)
#   MinIO / S3A  : hadoop-aws 3.3.4 (meme version que le Hadoop embarque dans Spark 3.5.3)
#   Delta Lake   : delta-spark 3.2.1 (compatible Spark 3.5.x)
#   GraphFrames  : 0.8.3-spark3.5-s_2.12 (le jar contient aussi le module Python)
ARG MVN=https://repo1.maven.org/maven2
ADD ${MVN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
    ${MVN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
    ${MVN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    ${MVN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
    ${MVN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    ${MVN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    ${MVN}/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
    ${MVN}/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
    https://repos.spark-packages.org/graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar \
    /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/*.jar

# --- Dependances Python ---
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt \
 && pip3 install --no-cache-dir --no-deps delta-spark==3.2.1

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY log4j2.properties /opt/spark/conf/log4j2.properties

ENV SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar:/opt/pedali/jobs \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH \
    HOME=/root

RUN mkdir -p /opt/spark-events /opt/pedali && ln -sf /usr/bin/python3 /usr/bin/python
WORKDIR /opt/pedali
