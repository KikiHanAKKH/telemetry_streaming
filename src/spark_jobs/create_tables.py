"""One-time setup: create the Iceberg tables that ingest.py writes to. Safe to run again.

Tables are defined here, not inside the streaming job, so a job can never change a table's shape
by accident. (Production keeps table definitions separate too, like database migrations.)

Run (from infrastructure/):
  docker compose run --rm --no-deps spark /opt/spark/bin/spark-submit /opt/spark/jobs/create_tables.py
"""
from pyspark.sql import SparkSession

# "lake" is the Glue catalog set up in spark-defaults.conf; "telemetry" is the Glue database.
TABLES = {
    # Every message exactly as received. Partitioned by when Kafka stored it: raw rows have no
    # trusted event_time (they may not even be JSON).
    "lake.telemetry.raw": """
        topic            STRING,
        partition        INT,
        offset           BIGINT,
        kafka_timestamp  TIMESTAMP,
        key              STRING,
        value            STRING
    """,
    # Rows that passed every check, with real types. Partitioned by event day, so a query for one
    # day reads only that day's files.
    "lake.telemetry.parsed": """
        schema_version   INT,
        event_id         STRING,
        run_id           STRING,
        vehicle_id       STRING,
        event_time       TIMESTAMP,
        speed_mps        DOUBLE,
        brake_pressed    BOOLEAN,
        quality_flags    ARRAY<STRING>,
        kafka_partition  INT,
        kafka_offset     BIGINT,
        kafka_timestamp  TIMESTAMP,
        ingest_time      TIMESTAMP
    """,
    # Rows that failed a check: the reason plus the original message, so they can be replayed.
    # Partitioned by when they failed: a broken message has no trusted event_time.
    "lake.telemetry.dlq": """
        error_reason     STRING,
        raw_value        STRING,
        topic            STRING,
        partition        INT,
        offset           BIGINT,
        kafka_timestamp  TIMESTAMP,
        failed_at        TIMESTAMP
    """,
}
PARTITIONING = {
    "lake.telemetry.raw": "days(kafka_timestamp)",
    "lake.telemetry.parsed": "days(event_time)",
    "lake.telemetry.dlq": "days(failed_at)",
}
# Columns added after a table was first created: (table, column, type, the column it goes after).
# CREATE TABLE IF NOT EXISTS skips tables that already exist, so they need ALTER TABLE ADD COLUMN.
# Iceberg only updates metadata (no data files are rewritten); older rows read the new column as null.
ADDED_COLUMNS = [
    ("lake.telemetry.parsed", "brake_pressed", "BOOLEAN", "speed_mps"),  # step 3e: brake pedal
]
# Every commit writes a new metadata.json; keep only the last 100 instead of all of them forever.
TABLE_PROPERTIES = {
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "100",
}

spark = SparkSession.builder.appName("create-tables").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

for table, columns in TABLES.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({columns}) USING iceberg PARTITIONED BY ({PARTITIONING[table]})")
    # SET TBLPROPERTIES also applies to tables that already existed, so running this again updates them.
    props = ", ".join(f"'{k}' = '{v}'" for k, v in TABLE_PROPERTIES.items())
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({props})")
    for t, column, col_type, after in ADDED_COLUMNS:
        if t == table and column not in spark.table(table).columns:
            spark.sql(f"ALTER TABLE {table} ADD COLUMN {column} {col_type} AFTER {after}")
            print(f"added column {column} to {table}")
    print(f"\n{table}")
    spark.sql(f"DESCRIBE TABLE EXTENDED {table}").where("col_name IN ('Location', 'Provider', '_partition', 'Part 0')").show(truncate=False)
    spark.sql(f"SHOW TBLPROPERTIES {table}").where("key LIKE 'write.metadata%'").show(truncate=False)

spark.sql("SHOW TABLES IN lake.telemetry").show()
spark.stop()
