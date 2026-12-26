"""Step 3b: split every Kafka message into raw rows, parsed rows and dead-letter (DLQ) rows.

For now each micro-batch only PRINTS the three outputs. Writing them (Iceberg tables, DLQ topic)
comes in step 3d, once step 3c adds a checkpoint so a restart can't write the same rows twice.

Layout:
  to_raw()             Kafka DataFrame -> raw rows (text + Kafka metadata). Can't fail.
  parse_and_validate() raw rows -> (parsed rows, DLQ rows). The core logic; works on streaming
                       AND batch DataFrames, so a backfill from the raw table reuses it unchanged.
  find_schema_drift()  raw rows -> one row per added/missing field, for the "schema changed" alert.
  handle_batch()       what runs every micro-batch: persist, split, print.
"""
import json
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]  # no default: inside Docker, localhost is wrong
SCHEMA_FILE = Path(os.environ.get("SCHEMA_FILE", "/opt/spark/schemas/telemetry_event.json"))
# Where Spark saves "where am I": the offsets of every batch, and which batches finished.
# Must be on storage that outlives the container (here: a folder on the Mac; S3 in step 3d).
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/opt/spark/checkpoints/ingest")
# Most messages one micro-batch may take, across all partitions. After an outage the backlog is
# split into normal-sized batches instead of one giant batch that could run out of memory.
# Nothing is lost: the rest stays in Kafka for the next batches. Tuned during the load test.
MAX_OFFSETS_PER_TRIGGER = int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "100000"))
TOPIC = "vehicle-telemetry"

# ---------------------------------------------------------------------------------------------
# The schema: read from the same JSON Schema file the producer validates against (one source of truth)
# ---------------------------------------------------------------------------------------------
JSON_TO_SPARK = {"string": StringType(), "number": DoubleType(), "integer": LongType(), "boolean": BooleanType()}

json_schema = json.loads(SCHEMA_FILE.read_text())
REQUIRED = list(json_schema["required"])
KNOWN_FIELDS = list(json_schema["properties"])
OPTIONAL = [f for f in KNOWN_FIELDS if f not in REQUIRED]


def json_type(prop: dict) -> str:
    """JSON Schema type of one property. "const": 1 has no "type", so infer it from the value."""
    if "type" in prop:
        return prop["type"]
    value = prop["const"]
    if isinstance(value, bool):
        return "boolean"
    return "integer" if isinstance(value, int) else "number" if isinstance(value, float) else "string"


# The types each field SHOULD have, e.g. speed_mps -> double, event_time -> string (converted below).
TARGET_TYPES = {name: JSON_TO_SPARK[json_type(prop)] for name, prop in json_schema["properties"].items()}

# Limits, also from the schema file (never hardcoded here):
#   hard = physically impossible  -> the row is rejected (DLQ)
#   soft = possible but suspicious -> the row is kept, tagged in quality_flags, and counted
SPEED = json_schema["properties"]["speed_mps"]
SPEED_MIN, SPEED_MAX = SPEED["minimum"], SPEED["maximum"]
SPEED_SOFT_MAX = SPEED["x-soft-maximum"]  # our own keyword; JSON Schema validators ignore x- keywords

# Parse loosely, check strictly: from_json reads every field as TEXT, so a wrong type ("fast" as speed)
# can't blank out the whole row. Converting to the real type happens in the checks, one field at a time,
# so each failure gets its own reason.
LOOSE_SCHEMA = StructType([StructField(name, StringType()) for name in KNOWN_FIELDS])


# ---------------------------------------------------------------------------------------------
# The logic
# ---------------------------------------------------------------------------------------------
def to_raw(kafka_df: DataFrame) -> DataFrame:
    """Kafka's bytes as text, plus where each message came from. Nothing here can fail."""
    return kafka_df.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),  # when Kafka stored it
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
    )


def parse_and_validate(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """raw rows -> (parsed rows, DLQ rows). No reading or writing in here, only transformations."""
    p = F.col("p")  # the loosely parsed struct, all text

    # Convert each field to its real type. try_cast returns null on bad input instead of raising
    # an error (Spark 4 is strict by default, and one bad message must not crash the stream).
    schema_version = p["schema_version"].try_cast(TARGET_TYPES["schema_version"])
    event_time = F.try_to_timestamp(p["event_time"])
    speed = p["speed_mps"].try_cast(TARGET_TYPES["speed_mps"])

    checked = raw.select(
        "*",
        F.json_object_keys("value").alias("keys"),  # null when value isn't a JSON object at all
        F.from_json("value", LOOSE_SCHEMA).alias("p"),
    ).select(
        "*",
        schema_version.alias("schema_version_typed"),
        event_time.alias("event_time_typed"),
        speed.alias("speed_typed"),
    )

    any_required_missing = F.lit(False)
    for name in REQUIRED:
        any_required_missing = any_required_missing | p[name].isNull()

    # The rules, in order: (reason, condition that means the row FAILS). Adding a check = one line here.
    # The first rule a row fails becomes its error_reason.
    rules = [
        ("invalid_json", F.col("keys").isNull()),
        ("missing_field", any_required_missing),
        ("unsupported_schema_version", F.col("schema_version_typed").isNull() | (F.col("schema_version_typed") != 1)),
        ("bad_event_time", F.col("event_time_typed").isNull()),
        # Not a number at all (a producer bug). try_cast turns "NaN" into a real NaN, so check it.
        ("bad_speed", F.col("speed_typed").isNull() | F.isnan("speed_typed")),
        # A number, but physically impossible (a sensor problem), e.g. the 182 m/s "all bits on" glitch.
        ("speed_out_of_range", ~F.col("speed_typed").between(SPEED_MIN, SPEED_MAX)),
    ]

    # Flag rules: the row is KEPT, but tagged. (flag name, condition that means "suspicious")
    flag_rules = [
        ("speed_suspicious", F.col("speed_typed") > SPEED_SOFT_MAX),
    ]
    # One array per row, e.g. ["speed_suspicious"], or [] when nothing is suspicious.
    quality_flags = F.filter(
        F.array(*[F.when(cond, F.lit(name)) for name, cond in flag_rules]),
        lambda flag: flag.isNotNull(),
    )

    reason = F.when(rules[0][1], rules[0][0])
    for name, fails in rules[1:]:
        reason = reason.when(fails, name)

    # Catch-all. In Spark SQL a condition can be true, false, OR null ("unknown", e.g. null != 1 is null),
    # and when() treats null like false. So a rule that comes out null would silently let a bad row through.
    # A row is good only if every rule is definitely false; anything else gets "unknown".
    all_definitely_passed = F.lit(True)
    for _, fails in rules:
        all_definitely_passed = all_definitely_passed & fails.eqNullSafe(False)
    reason = reason.when(~all_definitely_passed, "unknown")

    checked = checked.withColumn("error_reason", reason)

    parsed = checked.where(F.col("error_reason").isNull()).select(
        F.col("schema_version_typed").cast("int").alias("schema_version"),
        p["event_id"].alias("event_id"),
        p["run_id"].alias("run_id"),
        p["vehicle_id"].alias("vehicle_id"),
        F.col("event_time_typed").alias("event_time"),
        F.col("speed_typed").alias("speed_mps"),
        quality_flags.alias("quality_flags"),
        # lineage: where the row came from, and when
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("kafka_timestamp"),
        F.current_timestamp().alias("ingest_time"),
    )

    dlq = checked.where(F.col("error_reason").isNotNull()).select(
        "error_reason",
        F.col("value").alias("raw_value"),  # the original message, unchanged, so it can be replayed
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        F.current_timestamp().alias("failed_at"),
    )
    return parsed, dlq


def find_schema_drift(raw: DataFrame) -> DataFrame:
    """One row per (change, field): how many messages showed it, and one example to look at."""
    with_keys = raw.select("partition", "offset", F.json_object_keys("value").alias("keys")).where(
        F.col("keys").isNotNull()  # invalid JSON is the DLQ's job, not drift
    )
    known = F.array(*[F.lit(f) for f in KNOWN_FIELDS])
    optional = F.array(*[F.lit(f) for f in OPTIONAL]) if OPTIONAL else F.array().cast("array<string>")

    added = with_keys.select(
        F.lit("new field").alias("change"), F.explode(F.array_except("keys", known)).alias("field"), "partition", "offset"
    )
    missing = with_keys.select(
        F.lit("missing optional field").alias("change"), F.explode(F.array_except(optional, "keys")).alias("field"), "partition", "offset"
    )
    return added.unionByName(missing).groupBy("change", "field").agg(
        F.count("*").alias("messages"),
        F.min(F.struct("partition", "offset")).alias("example"),  # one example: the lowest partition/offset
    )


# ---------------------------------------------------------------------------------------------
# Running it as a stream
# ---------------------------------------------------------------------------------------------
def handle_batch(batch_df: DataFrame, batch_id: int) -> None:
    raw = to_raw(batch_df).persist()  # read Kafka once; parsed, DLQ and drift all reuse it
    try:
        total = raw.count()
        if total == 0:
            return
        parsed, dlq = parse_and_validate(raw)
        parsed_n, dlq_n = parsed.count(), dlq.count()
        print(f"\n========== batch {batch_id}: {total} raw = {parsed_n} parsed + {dlq_n} DLQ ==========")

        print("raw (first 2):")
        raw.orderBy("partition", "offset").show(2, truncate=60)

        print("parsed (first 3):")
        parsed.orderBy("kafka_partition", "kafka_offset").show(3, truncate=False)

        flagged = parsed.where(F.size("quality_flags") > 0)
        flagged_n = flagged.count()
        if flagged_n:
            print(f"suspicious but kept: {flagged_n} rows")
            flagged.select(F.explode("quality_flags").alias("flag")).groupBy("flag").count().show(truncate=False)

        if dlq_n:
            print("DLQ by reason:")
            dlq.groupBy("error_reason").count().orderBy("error_reason").show(truncate=False)
            dlq.orderBy("partition", "offset").show(10, truncate=60)

        for row in find_schema_drift(raw).collect():
            print(f'SCHEMA CHANGE: {row.change} "{row.field}" in {row.messages} messages '
                  f"(batch {batch_id}, e.g. partition {row.example.partition} offset {row.example.offset})")
    finally:
        raw.unpersist()


if __name__ == "__main__":
    spark = SparkSession.builder.appName("ingest").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print(f"schema from {SCHEMA_FILE}: required={REQUIRED} optional={OPTIONAL}")
    print(f"checkpoint at {CHECKPOINT_DIR}, max {MAX_OFFSETS_PER_TRIGGER} messages per batch")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        # Only used on the very FIRST run, when no checkpoint exists. After that, the checkpoint decides.
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .load()
    )
    query = (
        kafka_df.writeStream.foreachBatch(handle_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="5 seconds")
        .start()
    )
    query.awaitTermination()
