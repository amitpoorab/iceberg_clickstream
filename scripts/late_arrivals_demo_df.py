"""
Late-Arriving Events Demo for Apache Iceberg (DataFrame-first)
Shows how Iceberg handles late-arriving events, time travel, and corrections
using DataFrame APIs for most operations.

Run via:
  spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0 scripts/late_arrivals_demo_df.py
"""

from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
    DateType,
)


def create_spark_session():
    return (
        SparkSession.builder
        .appName("LateArrivalsDemoDataFrame")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "hadoop")
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.defaultCatalog", "iceberg")
        .getOrCreate()
    )


def print_section(title):
    print("\n" + "=" * 80)
    print(f"  {title}")
    print("=" * 80 + "\n")


def add_ingest_ts_column(spark, table_name):
    try:
        spark.sql(f"ALTER TABLE {table_name} ADD COLUMN ingest_ts TIMESTAMP")
    except Exception:
        pass


def demo():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    table_name = "iceberg.clickstream.events_by_date"
    add_ingest_ts_column(spark, table_name)

    print_section("STEP 1: BASELINE STATE (Current table snapshot)")

    snapshots_df = spark.read.table(f"{table_name}.snapshots")
    snapshots_df.orderBy(F.col("committed_at").desc()).limit(1).show(truncate=False)

    total_count = spark.read.table(table_name).count()
    print(f"Current total records: {total_count}\n")

    print("Records by event_date (baseline):")
    (
        spark.read.table(table_name)
        .groupBy("event_date")
        .count()
        .orderBy("event_date")
        .show()
    )

    print("\nCurrent data files (sample):")
    spark.read.table(f"{table_name}.files").select(
        "file_path", "record_count", "file_size_in_bytes"
    ).limit(5).show(truncate=False)

    print("\nCurrent manifests:")
    spark.read.table(f"{table_name}.manifests").select(
        "added_snapshot_id", "content", "added_data_files_count"
    ).show(truncate=False)

    baseline_snapshot = (
        snapshots_df.select("snapshot_id")
        .orderBy(F.col("committed_at").desc())
        .limit(1)
        .collect()[0][0]
    )
    print(f"\nBaseline snapshot ID: {baseline_snapshot}")

    print_section("STEP 2: LATE-ARRIVING EVENTS (Append using DataFrames)")
    print("Inserting 5 late-arriving events with event_date=2026-02-24...\n")

    schema = StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("session_id", StringType(), False),
            StructField("timestamp", TimestampType(), False),
            StructField("event_type", StringType(), False),
            StructField("page_url", StringType(), False),
            StructField("device_type", StringType(), True),
            StructField("browser", StringType(), True),
            StructField("os", StringType(), True),
            StructField("country", StringType(), True),
            StructField("city", StringType(), True),
            StructField("page_load_time_ms", IntegerType(), True),
            StructField("scroll_depth_percent", IntegerType(), True),
            StructField("time_on_page_seconds", IntegerType(), True),
            StructField("is_bounce", BooleanType(), True),
            StructField("event_date", DateType(), False),
            StructField("ingest_ts", TimestampType(), True),
        ]
    )

    late_rows = [
        (
            "late-evt-1",
            "user_late_1",
            "sess_late_1",
            datetime(2026, 2, 24, 8, 30, 0),
            "click",
            "/late1",
            "mobile",
            "Chrome",
            "Linux",
            "US",
            "NY",
            150,
            25,
            45,
            False,
            datetime(2026, 2, 24).date(),
            None,
        ),
        (
            "late-evt-2",
            "user_late_2",
            "sess_late_2",
            datetime(2026, 2, 24, 9, 15, 0),
            "page_view",
            "/late2",
            "desktop",
            "Firefox",
            "Windows",
            "UK",
            "London",
            200,
            50,
            120,
            False,
            datetime(2026, 2, 24).date(),
            None,
        ),
        (
            "late-evt-3",
            "user_late_3",
            "sess_late_3",
            datetime(2026, 2, 24, 10, 45, 0),
            "scroll",
            "/late3",
            "tablet",
            "Safari",
            "macOS",
            "CA",
            "Toronto",
            180,
            75,
            90,
            False,
            datetime(2026, 2, 24).date(),
            None,
        ),
        (
            "late-evt-4",
            "user_late_1",
            "sess_late_1",
            datetime(2026, 2, 24, 11, 0, 0),
            "add_to_cart",
            "/late1",
            "mobile",
            "Chrome",
            "Linux",
            "US",
            "NY",
            160,
            30,
            60,
            False,
            datetime(2026, 2, 24).date(),
            None,
        ),
        (
            "late-evt-5",
            "user_late_4",
            "sess_late_4",
            datetime(2026, 2, 24, 11, 30, 0),
            "purchase",
            "/late4",
            "desktop",
            "Chrome",
            "Windows",
            "AU",
            "Sydney",
            210,
            65,
            150,
            False,
            datetime(2026, 2, 24).date(),
            None,
        ),
    ]

    late_df = spark.createDataFrame(late_rows, schema=schema).withColumn(
        "ingest_ts", F.current_timestamp()
    )

    late_df.writeTo(table_name).append()
    print("✓ Late events appended\n")

    print("NEW SNAPSHOT (after late arrivals):")
    spark.read.table(f"{table_name}.snapshots").orderBy(
        F.col("committed_at").desc()
    ).limit(1).show(truncate=False)

    new_count = spark.read.table(table_name).count()
    print(f"Updated total records: {new_count} (added {new_count - total_count})\n")

    print("Records by event_date (after late arrivals):")
    (
        spark.read.table(table_name)
        .groupBy("event_date")
        .count()
        .orderBy("event_date")
        .show()
    )

    print("\nNew files created (most recent):")
    spark.read.table(f"{table_name}.files").orderBy(
        F.col("file_path").desc()
    ).select("file_path", "record_count", "file_size_in_bytes").limit(3).show(truncate=False)

    print_section("STEP 3: TIME TRAVEL (DataFrame read at baseline snapshot)")
    baseline_df = (
        spark.read.format("iceberg")
        .option("snapshot-id", baseline_snapshot)
        .load(table_name)
    )
    print(f"Querying table AS OF baseline snapshot {baseline_snapshot}...\n")
    baseline_df.agg(F.count("*").alias("count_at_baseline")).show()

    print_section("STEP 4: CORRECTION (DELETE + APPEND using DataFrames)")
    print("Applying correction to late-evt-2 via delete + append...\n")

    spark.sql(
        f"""
        DELETE FROM {table_name}
        WHERE event_id = 'late-evt-2'
          AND event_date = DATE('2026-02-24')
        """
    )

    correction_schema = StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("session_id", StringType(), False),
            StructField("timestamp", TimestampType(), False),
            StructField("event_type", StringType(), False),
            StructField("page_url", StringType(), False),
            StructField("device_type", StringType(), True),
            StructField("browser", StringType(), True),
            StructField("os", StringType(), True),
            StructField("country", StringType(), True),
            StructField("city", StringType(), True),
            StructField("page_load_time_ms", IntegerType(), True),
            StructField("scroll_depth_percent", IntegerType(), True),
            StructField("time_on_page_seconds", IntegerType(), True),
            StructField("is_bounce", BooleanType(), True),
            StructField("event_date", DateType(), False),
            StructField("ingest_ts", TimestampType(), True),
        ]
    )

    corrected_row = [
        (
            "late-evt-2",
            "user_late_2",
            "sess_late_2",
            datetime(2026, 2, 24, 9, 15, 0),
            "page_view",
            "/late2",
            "desktop",
            "Firefox",
            "Windows",
            "UK",
            "London",
            200,
            50,
            999,
            False,
            datetime(2026, 2, 24).date(),
            None,
        )
    ]

    correction_df = spark.createDataFrame(corrected_row, schema=correction_schema).withColumn(
        "ingest_ts", F.current_timestamp()
    )

    correction_df.writeTo(table_name).append()
    print("✓ Correction applied\n")

    print_section("STEP 5: SNAPSHOT & MANIFEST EVOLUTION")
    spark.read.table(f"{table_name}.snapshots").orderBy(
        F.col("committed_at").desc()
    ).show(truncate=False)

    spark.read.table(f"{table_name}.manifests").select(
        "added_snapshot_id", "content", "added_data_files_count"
    ).show(truncate=False)

    print_section("STEP 6: SUMMARY")
    print(
        "Late arrivals appended using DataFrames, time travel verified, and a correction was applied via delete + append."
    )

    spark.stop()


if __name__ == "__main__":
    demo()
