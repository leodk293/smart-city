from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    from_json,
    sum as spark_sum,
    to_timestamp,
    window,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from config.config import KAFKA_BOOTSTRAP_SERVERS, TOPICS, DB_URL, DB_PROPERTIES


# Job Spark Structured Streaming:
# - source: topic Kafka `transport_events`
# - sink 1: table Postgres `transport_latest` (événements "courants")
# - sink 2: table Postgres `transport_kpi_1min` (KPI agrégés par minute)
#
# Ce script illustre un pipeline classique "events -> état courant + agrégations".
spark = SparkSession.builder.appName("TransportStreaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Schéma attendu du JSON reçu depuis Kafka (champ `value`).
# Le parsing explicite évite les inférences fragiles et documente le contrat.
schema = StructType(
    [
        StructField("vehicle_id", StringType()),
        StructField("line", StringType()),
        StructField("city", StringType()),
        StructField("lat", DoubleType()),
        StructField("lon", DoubleType()),
        StructField("speed", DoubleType()),
        StructField("delay_min", IntegerType()),
        StructField("ts", StringType()),
    ]
)

# Lecture streaming depuis Kafka: `value` contient les messages JSON.
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", TOPICS["transport"])
    .option("startingOffsets", "latest")
    .load()
)

# Parsing JSON + enrichissements:
# - `event_time`: conversion du timestamp ISO en timestamp Spark
# - `is_late`: feature binaire pour compter les retards (KPI)
df = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_time", to_timestamp("ts"))
    .withColumn("is_late", col("delay_min") > 5)
)


def write_latest(batch_df, batch_id):
    """Écriture micro-batch vers la table 'latest'.

    Note: ici on écrit en `append`. Si `transport_latest.vehicle_id` est une
    clé primaire, l'append de plusieurs events pour le même bus peut échouer.
    Dans ce cas, préférer une table "events" (append-only) ou implémenter un
    upsert côté base (ON CONFLICT) via une stratégie dédiée.
    """
    latest = batch_df.select(
        "vehicle_id", "line", "city", "lat", "lon", "speed", "delay_min", "event_time"
    )
    latest.write.mode("append").jdbc(
        DB_URL,
        "transport_latest",
        properties=DB_PROPERTIES,
    )


# Démarre un premier sink pour l'état courant.
# `foreachBatch` permet de contrôler l'écriture JDBC (une fois par micro-batch).
df.writeStream.foreachBatch(write_latest).outputMode("update").start()

# KPI minute:
# - watermark: tolère des événements en retard (event-time) sur 1 minute
# - window: agrégation glissante par fenêtre fixe de 1 minute
kpi = (
    df.withWatermark("event_time", "1 minute")
    .groupBy(col("city"), window(col("event_time"), "1 minute"))
    .agg(
        avg("speed").alias("avg_speed"),
        spark_sum(col("is_late").cast("int")).alias("late_count"),
    )
    .select(
        col("city"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("avg_speed"),
        col("late_count"),
    )
)


def write_kpi(batch_df, batch_id):
    """Écrit les KPI agrégés (1 ligne par (city, window_start))."""
    batch_df.write.mode("append").jdbc(
        DB_URL,
        "transport_kpi_1min",
        properties=DB_PROPERTIES,
    )


kpi.writeStream.foreachBatch(write_kpi).outputMode("update").start().awaitTermination()
