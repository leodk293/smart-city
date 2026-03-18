from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    from_json,
    max as spark_max,
    to_timestamp,
    window,
)
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from config.config import KAFKA_BOOTSTRAP_SERVERS, TOPICS, DB_URL, DB_PROPERTIES


"""Streaming des incidents (Kafka -> Postgres).

Sortie principale:
- `incidents_kpi_1min`: KPI agrégés par minute (nombre d'incidents + gravité max)
"""

spark = SparkSession.builder.appName("IncidentsStreaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Contrat JSON attendu sur le topic Kafka `incidents`.
schema = StructType(
    [
        StructField("incident_id", StringType()),
        StructField("city", StringType()),
        StructField("type", StringType()),
        StructField("severity", IntegerType()),
        StructField("ts", StringType()),
    ]
)

# Lecture streaming Kafka.
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", TOPICS["incidents"])
    .option("startingOffsets", "latest")
    .load()
)

# Parsing + enrichissements:
# - `event_time`: event-time pour fenêtres
# - `is_severe`: feature binaire (utile si vous souhaitez des KPI "severe_count")
df = (
    raw.select(from_json(col("value").cast("string"), schema).alias("d"))
    .select("d.*")
    .withColumn("event_time", to_timestamp("ts"))
    .withColumn("is_severe", col("severity") >= 3)
)

# KPI par minute (event-time + watermark pour gérer le retard de données).
kpi = (
    df.withWatermark("event_time", "1 minute")
    .groupBy("city", window("event_time", "1 minute"))
    .agg(
        count("*").alias("incident_count"),
        spark_max("severity").alias("max_severity"),
    )
    .select(
        "city",
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "incident_count",
        "max_severity",
    )
)


def write_kpi(batch_df, batch_id):
    """Écrit les KPI agrégés dans `incidents_kpi_1min`."""
    batch_df.write.mode("append").jdbc(
        DB_URL,
        "incidents_kpi_1min",
        properties=DB_PROPERTIES,
    )


kpi.writeStream.foreachBatch(write_kpi).outputMode("update").start().awaitTermination()
