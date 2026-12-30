"""Step 3e: detect hard braking from the live Kafka stream and upsert it into Postgres.

The hot path. ingest.py keeps history in Iceberg once a minute; this job reads the same Kafka topic
every 2 seconds and writes only what crossed the threshold, for dashboards and alerts.

  1. Kafka -> to_raw -> parse_and_validate (the same checks as ingest.py) -> good rows only
  2. Watermark on event_time: how long to wait for late rows before a window is final
  3. Per car, 1.1-second windows starting every 0.1 s: speed at the window's first and last row,
     the real time between them, pedal seen?
  4. Deceleration = speed drop / that time. Keep windows above 3.5 m/s² (about 0.36 g)
  5. Upsert them into Postgres (hard_brake_windows). The view hard_brake_episodes merges
     back-to-back windows into one row per brake and applies the brake-pedal rule.
"""
import os
import time
from datetime import datetime, timezone

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Reused from ingest.py, so both jobs read Kafka the same way and apply exactly the same checks.
# Importing ingest doesn't start its stream: that only happens under its `if __name__ == "__main__"`.
from ingest import KAFKA_BOOTSTRAP, MAX_OFFSETS_PER_TRIGGER, TOPIC, parse_and_validate, to_raw

CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/opt/spark/checkpoints/detect_events")
# The hot path: a short trigger so alerts arrive within seconds (ingest uses 1 minute).
TRIGGER_INTERVAL = os.environ.get("TRIGGER_INTERVAL", "2 seconds")
# How long to wait for late rows. Longer = more late rows counted, but later alerts and more state.
WATERMARK_DELAY = "10 seconds"
# Hard braking is measured as a RATE: deceleration = speed drop / the real time between the first and
# last row, in m/s². The window only picks which rows to compare; the time between them is measured,
# because real timestamps aren't perfectly even and rows can be missing (a bad row goes to the DLQ).
# 1.1 s of rows at 0.1 s spacing = first to last 1.0 s when nothing is missing.
WINDOW_LENGTH = "1100 milliseconds"
WINDOW_SLIDE = "100 milliseconds"    # a new window every 0.1 s; must match the gap in init.sql's view
DECEL_THRESHOLD_MPS2 = 3.5           # about 0.36 g (1 g = 9.81 m/s²)
# Too short a span makes the rate noisy: a 0.5 m/s sensor error over 0.3 s alone reads as 1.7 m/s².
# Windows at the edge of a drive, or with readings missing at their edges, fall below this and are skipped.
MIN_SPAN_S = 0.8
# How many pieces Spark splits the per-car state into. FIXED by the checkpoint on the first run:
# changing it later needs a new checkpoint. 4 = the 4 cores of local[4].
STATE_PARTITIONS = os.environ.get("STATE_PARTITIONS", "4")

POSTGRES = {
    "host": os.environ.get("POSTGRES_HOST", "postgres"),
    "dbname": os.environ.get("POSTGRES_DB", "telemetry"),
    "user": os.environ.get("POSTGRES_USER", "telemetry"),
    "password": os.environ["POSTGRES_PASSWORD"],  # no default: comes from infrastructure/.env
    "connect_timeout": 5,
}
# If Postgres is briefly down: try again after 1, 2, then 4 s. Still failing -> the batch fails, the
# stream stops, and after a restart the batch reruns from the checkpoint (the upsert makes that safe).
RETRY_DELAYS_S = [1, 2, 4]

UPSERT_SQL = """
    INSERT INTO hard_brake_windows
        (vehicle_id, window_start, window_end, speed_start_mps, speed_end_mps, drop_mps,
         span_s, decel_mps2, pedal_seen, row_count)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (vehicle_id, window_start) DO UPDATE SET
        window_end      = EXCLUDED.window_end,
        speed_start_mps = EXCLUDED.speed_start_mps,
        speed_end_mps   = EXCLUDED.speed_end_mps,
        drop_mps        = EXCLUDED.drop_mps,
        span_s          = EXCLUDED.span_s,
        decel_mps2      = EXCLUDED.decel_mps2,
        pedal_seen      = EXCLUDED.pedal_seen,
        row_count       = EXCLUDED.row_count
    -- detected_at is not updated: it keeps the time the window was FIRST written
"""


def good_rows(kafka_df: DataFrame) -> DataFrame:
    """Kafka messages -> rows that passed every check, with only the columns detection needs."""
    checked = parse_and_validate(to_raw(kafka_df))
    return checked.where(F.col("error_reason").isNull()).select(
        F.col("p")["vehicle_id"].alias("vehicle_id"),
        F.col("event_time_typed").alias("event_time"),
        F.col("speed_typed").alias("speed_mps"),
        F.col("brake_typed").alias("brake_pressed"),
    )


def hard_brake_windows(rows: DataFrame) -> DataFrame:
    """Good rows -> one row per (car, window) in which the car slowed faster than the threshold."""
    return (
        rows.withWatermark("event_time", WATERMARK_DELAY)
        .groupBy("vehicle_id", F.window("event_time", WINDOW_LENGTH, WINDOW_SLIDE).alias("w"))
        .agg(
            # Speed at the earliest and latest row by event time, not min/max speed:
            # that way a speed-UP (low first, high last) can't look like braking.
            F.min_by("speed_mps", "event_time").alias("speed_start_mps"),
            F.max_by("speed_mps", "event_time").alias("speed_end_mps"),
            # true if any row had the pedal pressed; false if all false; null if no row had pedal data
            F.bool_or("brake_pressed").alias("pedal_seen"),
            F.count("*").alias("row_count"),
            # The real times of the first and last row: the span the speed drop happened over.
            F.min("event_time").alias("first_time"),
            F.max("event_time").alias("last_time"),
        )
        .withColumn("drop_mps", F.col("speed_start_mps") - F.col("speed_end_mps"))
        .withColumn("span_s", (F.unix_micros("last_time") - F.unix_micros("first_time")) / 1_000_000)
        # try_divide: null instead of a crash if span is 0 (a window with one row). Spark 4 is strict:
        # plain division by zero would raise an error and stop the stream.
        .withColumn("decel_mps2", F.try_divide("drop_mps", "span_s"))
        .select(
            "vehicle_id",
            # As whole microseconds since 1970 (UTC): exact, and no time zone can shift it on the way out.
            F.unix_micros(F.col("w.start")).alias("window_start_us"),
            F.unix_micros(F.col("w.end")).alias("window_end_us"),
            "speed_start_mps",
            "speed_end_mps",
            "drop_mps",
            "span_s",
            "decel_mps2",
            "pedal_seen",
            "row_count",
        )
        # The pedal is NOT required here: a driver can let go while the speed is still falling, and
        # dropping those windows would split one brake into pieces. The view applies the pedal rule.
        .where((F.col("span_s") >= MIN_SPAN_S) & (F.col("decel_mps2") > DECEL_THRESHOLD_MPS2))
    )


def to_utc(micros: int) -> datetime:
    return datetime.fromtimestamp(micros / 1_000_000, tz=timezone.utc)


def upsert_windows(batch_df: DataFrame, batch_id: int) -> None:
    """Runs once per micro-batch: write this batch's hard-brake windows to Postgres."""
    # Usually 0 rows, at most a few dozen, so bringing them to the driver is fine.
    # (Thousands of rows per batch would call for batch_df.foreachPartition instead.)
    rows = batch_df.collect()
    if not rows:
        return
    values = [
        (r.vehicle_id, to_utc(r.window_start_us), to_utc(r.window_end_us), r.speed_start_mps,
         r.speed_end_mps, r.drop_mps, r.span_s, r.decel_mps2, r.pedal_seen, r.row_count)
        for r in rows
    ]

    for attempt, delay in enumerate([0, *RETRY_DELAYS_S], start=1):
        time.sleep(delay)
        try:
            # `with` commits when the block ends without an error, and rolls back if one happens:
            # all of this batch's rows are written, or none are.
            with psycopg.connect(**POSTGRES) as conn:
                conn.cursor().executemany(UPSERT_SQL, values)
            break
        except psycopg.OperationalError as e:  # can't connect / connection lost; not a bug in our SQL
            if attempt == len(RETRY_DELAYS_S) + 1:
                raise  # out of retries: fail the batch, the stream stops, a restart reruns it
            print(f"batch {batch_id}: Postgres unavailable (attempt {attempt}): {e}".strip())

    per_car = {}
    for r in rows:
        per_car[r.vehicle_id] = per_car.get(r.vehicle_id, 0) + 1
    print(f"batch {batch_id}: {len(rows)} hard-brake windows upserted "
          + ", ".join(f"{car} x{n}" for car, n in sorted(per_car.items())))


if __name__ == "__main__":
    spark = (
        SparkSession.builder.appName("detect-events")
        .config("spark.sql.shuffle.partitions", STATE_PARTITIONS)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"checkpoint at {CHECKPOINT_DIR}, trigger every {TRIGGER_INTERVAL}, watermark {WATERMARK_DELAY}")
    print(f"windows {WINDOW_LENGTH} sliding {WINDOW_SLIDE}, deceleration > {DECEL_THRESHOLD_MPS2} m/s² "
          f"over at least {MIN_SPAN_S} s -> postgres {POSTGRES['host']}/{POSTGRES['dbname']}")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        # Only for the very first run: an alert job starts at "now"; old brakes need no alert.
        # After that the checkpoint decides, so a restart still processes what it missed.
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .load()
    )
    query = (
        hard_brake_windows(good_rows(kafka_df))
        .writeStream.outputMode("append")  # each window written once, when the watermark makes it final
        .foreachBatch(upsert_windows)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    query.awaitTermination()
