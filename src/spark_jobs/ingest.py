"""Step 3d: read Kafka, split every message into raw, parsed and dead-letter (DLQ) rows, and write
each to its own Iceberg table, exactly once per table even when a batch reruns after a crash.

Layout:
  to_raw()               Kafka DataFrame -> raw rows (text + Kafka metadata). Can't fail.
  parse_and_validate()   raw rows -> checked rows: every row, with its error_reason and quality_flags.
                         The core logic; works on streaming AND batch DataFrames, so a backfill from
                         the raw table reuses it unchanged.
  to_parsed(), to_dlq()  checked rows -> the columns of the parsed and dlq tables.
  find_schema_drift()    checked rows -> one row per added/missing field, for the "schema changed" alert.
  write_once()           append to a table unless this batch is already in it (the batch check).
  handle_batch()         what runs every micro-batch: persist, write raw -> parsed -> dlq, print one line.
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
# Must be on storage that outlives the container (here: a folder on the Mac).
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/opt/spark/checkpoints/ingest")
# Most messages one micro-batch may take, across all partitions. After an outage the backlog is
# split into normal-sized batches instead of one giant batch that could run out of memory.
# Nothing is lost: the rest stays in Kafka for the next batches. Tuned during the load test.
MAX_OFFSETS_PER_TRIGGER = int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "100000"))
# How often a micro-batch starts. Each batch is one Iceberg commit per table, so a short interval
# means many small files; 1 minute is fresh enough for history and analytics (alerts read Kafka directly).
TRIGGER_INTERVAL = os.environ.get("TRIGGER_INTERVAL", "1 minute")
TOPIC = "vehicle-telemetry"

# The Iceberg tables (created by create_tables.py; "lake" is the Glue catalog in spark-defaults.conf)
RAW_TABLE = "lake.telemetry.raw"
PARSED_TABLE = "lake.telemetry.parsed"
DLQ_TABLE = "lake.telemetry.dlq"

# Notes stored in every commit's snapshot summary; the batch check reads them back.
QUERY_ID_PROP = "ingest.query-id"
BATCH_ID_PROP = "ingest.batch-id"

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


def parse_and_validate(raw: DataFrame) -> DataFrame:
    """raw rows -> checked rows: every raw column plus keys, p (the parsed struct), the typed columns,
    error_reason (null = passed) and quality_flags. No reading or writing in here, only transformations."""
    p = F.col("p")  # the loosely parsed struct, all text

    # Convert each field to its real type. try_cast returns null on bad input instead of raising
    # an error (Spark 4 is strict by default, and one bad message must not crash the stream).
    schema_version = p["schema_version"].try_cast(TARGET_TYPES["schema_version"])
    event_time = F.try_to_timestamp(p["event_time"])
    speed = p["speed_mps"].try_cast(TARGET_TYPES["speed_mps"])
    # Optional field: null when left out. Not try_cast: Spark would also accept "yes", "1" or "t" as true.
    # JSON true/false arrive here as the text "true"/"false"; anything else stays null and fails bad_brake.
    brake = F.when(p["brake_pressed"] == "true", True).when(p["brake_pressed"] == "false", False)

    checked = raw.select(
        "*",
        F.json_object_keys("value").alias("keys"),  # null when value isn't a JSON object at all
        F.from_json("value", LOOSE_SCHEMA).alias("p"),
    ).select(
        "*",
        schema_version.alias("schema_version_typed"),
        event_time.alias("event_time_typed"),
        speed.alias("speed_typed"),
        brake.alias("brake_typed"),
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
        # Optional field: leaving it out is fine (= unknown), but if it's there it must be true/false.
        ("bad_brake", p["brake_pressed"].isNotNull() & F.col("brake_typed").isNull()),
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

    return checked.withColumn("error_reason", reason).withColumn("quality_flags", quality_flags)


def to_parsed(checked: DataFrame) -> DataFrame:
    """Rows that passed every check, in the columns of the parsed table."""
    p = F.col("p")
    return checked.where(F.col("error_reason").isNull()).select(
        F.col("schema_version_typed").cast("int").alias("schema_version"),
        p["event_id"].alias("event_id"),
        p["run_id"].alias("run_id"),
        p["vehicle_id"].alias("vehicle_id"),
        F.col("event_time_typed").alias("event_time"),
        F.col("speed_typed").alias("speed_mps"),
        F.col("brake_typed").alias("brake_pressed"),
        F.col("quality_flags"),
        # lineage: where the row came from, and when
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("kafka_timestamp"),
        F.current_timestamp().alias("ingest_time"),
    )


def to_dlq(checked: DataFrame) -> DataFrame:
    """Rows that failed a check, in the columns of the dlq table."""
    return checked.where(F.col("error_reason").isNotNull()).select(
        "error_reason",
        F.col("value").alias("raw_value"),  # the original message, unchanged, so it can be replayed
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        F.current_timestamp().alias("failed_at"),
    )


def find_schema_drift(checked: DataFrame) -> DataFrame:
    """One row per (change, field): how many messages showed it, and one example to look at.
    Reuses the keys column parse_and_validate already computed, so the JSON isn't read twice."""
    with_keys = checked.select("partition", "offset", "keys").where(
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
_query_id = None


def get_query_id() -> str:
    """The streaming query's id: created with the checkpoint, the same across restarts, new only if
    the checkpoint is deleted. Spark writes it to <checkpoint>/metadata before the first batch."""
    global _query_id
    if _query_id is None:
        _query_id = json.loads(Path(CHECKPOINT_DIR, "metadata").read_text())["id"]
    return _query_id


def last_committed_batch(spark: SparkSession, table: str, query_id: str):
    """Highest batch id this query has committed to the table, or None. Reads only metadata (the
    table's snapshot list), never data. Compaction snapshots have no query id, so they never match."""
    # DataFrame API, not SQL text: query_id is passed as a value and can never change the query
    # (same safety as a parameterized query; spark.sql(args=...) loses its parameters behind
    # Iceberg's SQL extension parser in Spark 4.1 + Iceberg 1.11).
    summary = F.col("summary")
    return (
        spark.table(f"{table}.snapshots")
        .where(summary[QUERY_ID_PROP] == query_id)
        .agg(F.max(summary[BATCH_ID_PROP].cast("bigint")).alias("b"))
        .first().b
    )


def write_once(df: DataFrame, table: str, query_id: str, batch_id: int) -> str:
    """Append df to the table, unless this batch (or a later one) is already committed there.
    The batch notes go into the same atomic commit as the rows, so they can never disagree."""
    last = last_committed_batch(df.sparkSession, table, query_id)
    if last is not None and last >= batch_id:
        return "skipped (already committed)"
    (
        df.writeTo(table)
        .option(f"snapshot-property.{QUERY_ID_PROP}", query_id)
        .option(f"snapshot-property.{BATCH_ID_PROP}", str(batch_id))
        .append()
    )
    return "written"


def handle_batch(batch_df: DataFrame, batch_id: int) -> None:
    raw = to_raw(batch_df).persist()  # read Kafka once; the raw write and the checks both reuse it
    checked = None
    try:
        if raw.isEmpty():
            return
        checked = parse_and_validate(raw).persist()  # parse and check once; every step below reuses it
        query_id = get_query_id()

        # One pass for all the counts: one row per error_reason (null = parsed).
        counts = checked.groupBy("error_reason").agg(
            F.count("*").alias("n"),
            F.sum(F.when(F.size("quality_flags") > 0, 1).otherwise(0)).alias("flagged"),
        ).collect()
        parsed_n = sum(r.n for r in counts if r.error_reason is None)
        flagged_n = sum(r.flagged for r in counts if r.error_reason is None)
        dlq_by_reason = {r.error_reason: r.n for r in counts if r.error_reason is not None}
        dlq_n = sum(dlq_by_reason.values())

        # Order: raw first (the exact copy of Kafka, independent of our parsing code), dlq last.
        status = {"raw": write_once(raw, RAW_TABLE, query_id, batch_id)}
        status["parsed"] = write_once(to_parsed(checked), PARSED_TABLE, query_id, batch_id) if parsed_n else "nothing to write"
        status["dlq"] = write_once(to_dlq(checked), DLQ_TABLE, query_id, batch_id) if dlq_n else "nothing to write"

        reasons = ", ".join(f"{k}: {v}" for k, v in sorted(dlq_by_reason.items()))
        print(f"batch {batch_id}: {parsed_n + dlq_n} raw -> {parsed_n} parsed ({flagged_n} flagged), "
              f"{dlq_n} dlq {{{reasons}}} | " + ", ".join(f"{t} {s}" for t, s in status.items()), flush=True)

        for row in find_schema_drift(checked).collect():
            print(f'SCHEMA CHANGE: {row.change} "{row.field}" in {row.messages} messages '
                  f"(batch {batch_id}, e.g. partition {row.example.partition} offset {row.example.offset})", flush=True)
    finally:
        if checked is not None:
            checked.unpersist()
        raw.unpersist()


if __name__ == "__main__":
    spark = SparkSession.builder.appName("ingest").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print(f"schema from {SCHEMA_FILE}: required={REQUIRED} optional={OPTIONAL}")
    print(f"checkpoint at {CHECKPOINT_DIR}, max {MAX_OFFSETS_PER_TRIGGER} messages per batch, "
          f"trigger every {TRIGGER_INTERVAL}")
    print(f"writing to {RAW_TABLE}, {PARSED_TABLE}, {DLQ_TABLE}")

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
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    query.awaitTermination()
