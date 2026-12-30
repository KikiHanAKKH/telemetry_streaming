"""Maintenance job: keep the Iceberg tables fast and their S3 storage from growing forever.
Run by hand for now (a scheduler such as Airflow would run it nightly in production). Safe to run
while ingest.py is streaming: compaction only touches closed days, never today's partition.

Every commit adds files and never changes old ones, so four kinds of leftovers pile up:
  1. rewrite_data_files   many small data files      -> merged into fewer large ones (closed days only)
  2. rewrite_manifests    many small manifests       -> merged, so query planning stays fast
  3. expire_snapshots     snapshots older than 7 days -> dropped, and files only they used are DELETED
                          (this is the step that frees space; compaction alone only adds files)
  4. remove_orphan_files  files from crashed writes  -> deleted (only if older than 3 days, so a
                          write still in progress is never touched)
Old metadata.json files are handled by a table property set in create_tables.py.

Run (from infrastructure/):
  docker compose run --rm --no-deps spark /opt/spark/bin/spark-submit /opt/spark/jobs/maintain_tables.py
"""
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

# table (catalog.database.table) -> the column its day partitions come from
TABLES = {
    "lake.telemetry.raw": "kafka_timestamp",
    "lake.telemetry.parsed": "event_time",
    "lake.telemetry.dlq": "failed_at",
}
KEEP_SNAPSHOTS_DAYS = 7   # time travel window; also longer than Kafka's 1-day retention (see notes)
# A file not referenced by the table counts as an orphan only if it is older than this. A write still
# in progress has uploaded files that no snapshot references YET; without this margin they'd be deleted
# and that commit would point at missing files. Passed explicitly instead of relying on Iceberg's default.
ORPHAN_MIN_AGE_DAYS = 3

spark = SparkSession.builder.appName("maintain-tables").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
now = datetime.now(timezone.utc)
cutoff = (now - timedelta(days=KEEP_SNAPSHOTS_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
orphan_cutoff = (now - timedelta(days=ORPHAN_MIN_AGE_DAYS)).strftime("%Y-%m-%d %H:%M:%S")


def files_and_rows(table: str) -> str:
    """Data files, rows and snapshots the table's current state has, from Iceberg's metadata tables."""
    f = spark.sql(f"SELECT count(*) AS files, coalesce(sum(record_count), 0) AS rows FROM {table}.files").first()
    snaps = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first().n
    return f"{f.files} data files, {f.rows} rows, {snaps} snapshots"


# Table names and columns below are our own constants, not outside input, so they are written into
# the SQL text directly (CALL arguments don't take parameter markers).
for table, day_column in TABLES.items():
    print(f"\n=== {table} ===")
    print(f"before: {files_and_rows(table)}")

    r = spark.sql(f"""CALL lake.system.rewrite_data_files(
        table => '{table}',
        where => '{day_column} < current_date()')""").first()
    print(f"rewrite_data_files:  {r.rewritten_data_files_count} files merged into {r.added_data_files_count}")

    r = spark.sql(f"CALL lake.system.rewrite_manifests(table => '{table}')").first()
    print(f"rewrite_manifests:   {r.rewritten_manifests_count} manifests merged into {r.added_manifests_count}")

    r = spark.sql(f"""CALL lake.system.expire_snapshots(
        table => '{table}',
        older_than => TIMESTAMP '{cutoff}',
        retain_last => 1)""").first()
    print(f"expire_snapshots:    deleted {r.deleted_data_files_count} data files, "
          f"{r.deleted_manifest_files_count} manifests, {r.deleted_manifest_lists_count} manifest lists "
          f"(snapshots older than {cutoff} UTC)")

    # prefix_listing: list files through Iceberg's own S3 client; the default uses Hadoop's file
    # system, which this image doesn't include (Iceberg's S3FileIO replaces it everywhere else).
    orphans = spark.sql(f"""
        CALL lake.system.remove_orphan_files(
            table => '{table}',
            older_than => TIMESTAMP '{orphan_cutoff}',
            prefix_listing => true)
    """).count()
    print(f"remove_orphan_files: deleted {orphans} files (only files older than {orphan_cutoff} UTC)")

    print(f"after:  {files_and_rows(table)}")

spark.stop()
