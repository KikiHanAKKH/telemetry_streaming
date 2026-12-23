"""Step 3a: read vehicle-telemetry from Kafka and show exactly what Spark receives.

Nothing is parsed yet. Each micro-batch prints which offsets it covered per partition,
and a few raw rows, so you can see that the message arrives as bytes.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# No default on purpose: inside Docker "localhost" would point at the Spark container itself.
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

spark = SparkSession.builder.appName("read-kafka-raw").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# A streaming DataFrame: a table that keeps growing as messages arrive.
# Kafka's columns are fixed: key, value, topic, partition, offset, timestamp, timestampType.
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", "vehicle-telemetry")
    .option("startingOffsets", "earliest")  # no checkpoint yet (step 3c), so start at the oldest message
    .load()
)


def show_batch(batch_df, batch_id):
    """Runs once per micro-batch. batch_df is a normal (not streaming) DataFrame."""
    rows = batch_df.count()
    print(f"\n========== batch {batch_id}: {rows} messages ==========")
    if rows == 0:
        return
    # Which offsets this batch covered, per partition
    (batch_df.groupBy("partition")
        .agg(F.min("offset").alias("first_offset"), F.max("offset").alias("last_offset"), F.count("*").alias("messages"))
        .orderBy("partition")
        .show(12, truncate=False))
    # Three raw rows: value is bytes; cast to string to see the JSON inside
    (batch_df.select(
            "partition", "offset",
            F.col("key").cast("string").alias("key"),
            F.substring(F.hex("value"), 1, 24).alias("value_as_bytes (hex)"),
            F.col("value").cast("string").alias("value_as_string"))
        .orderBy("offset")
        .show(3, truncate=70))


query = (
    raw.writeStream
    .foreachBatch(show_batch)
    .trigger(processingTime="5 seconds")  # start a new micro-batch every 5 s
    .start()
)
query.awaitTermination()
