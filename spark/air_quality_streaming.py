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


"""Streaming des mesures de qualité de l'air (Kafka -> Postgres).

Deux sorties:
- `air_latest`: mesures reçues (utile pour afficher l'état "courant")
- `air_kpi_1min`: KPI agrégés par minute (moyenne PM2.5 + compteur pollution)
"""

spark = SparkSession.builder.appName("AirQualityStreaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Schéma JSON attendu sur le topic Kafka `air_quality`.
schema = StructType(
    [
        StructField("sensor_id", StringType()),
        StructField("city", StringType()),
        StructField("pm25", DoubleType()),
        StructField("co2", IntegerType()),
        StructField("ts", StringType()),
    ]
)

# Lecture Structured Streaming depuis Kafka (le JSON est dans `value`).
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", TOPICS["air"])
    .option("startingOffsets", "latest")
    .load()
)

# Parsing + enrichissements:
# - `event_time`: event-time pour fenêtres/watermark
# - `is_polluted`: indicateur 0/1 agrégeable (seuils simples)
df = (
    raw.select(from_json(col("value").cast("string"), schema).alias("d"))
    .select("d.*")
    .withColumn("event_time", to_timestamp("ts"))
    .withColumn("is_polluted", (col("pm25") > 35) | (col("co2") > 900))
)


def write_latest(batch_df, batch_id):
    """Écrit les mesures brutes (micro-batch) dans `air_latest`."""
    batch_df.select("sensor_id", "city", "pm25", "co2", "event_time").write.mode(
        "append"
    ).jdbc(DB_URL, "air_latest", properties=DB_PROPERTIES)


# Sink 1: état courant.
df.writeStream.foreachBatch(write_latest).outputMode("update").start()

# Sink 2: KPI minute (watermark pour gérer les events en retard).
kpi = (
    df.withWatermark("event_time", "1 minute")
    .groupBy("city", window("event_time", "1 minute"))
    .agg(
        avg("pm25").alias("avg_pm25"),
        spark_sum(col("is_polluted").cast("int")).alias("pollution_count"),
    )
    .select(
        "city",
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "avg_pm25",
        "pollution_count",
    )
)


def write_kpi(batch_df, batch_id):
    """Écrit les KPI agrégés par minute vers `air_kpi_1min`."""
    batch_df.write.mode("append").jdbc(
        DB_URL,
        "air_kpi_1min",
        properties=DB_PROPERTIES,
    )


kpi.writeStream.foreachBatch(write_kpi).outputMode("update").start().awaitTermination()
