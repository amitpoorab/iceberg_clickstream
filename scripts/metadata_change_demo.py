#!/usr/bin/env python3
"""
Demonstrate Iceberg metadata changes before/after a small MERGE.
"""

from pyspark.sql import SparkSession

TABLE = "iceberg.clickstream.events_by_date"


def create_spark_session():
    """Create a Spark session with Iceberg support"""
    return SparkSession.builder \
        .appName("IcebergMetadataChangeDemo") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.defaultCatalog", "iceberg") \
        .getOrCreate()


def scalar(spark, sql):
    return spark.sql(sql).collect()[0][0]


def print_metadata(spark, label):
    print("\n" + "=" * 80)
    print(f"{label}")
    print("=" * 80)

    try:
        snapshots = scalar(spark, f"SELECT COUNT(*) FROM {TABLE}.snapshots")
        manifests = scalar(spark, f"SELECT COUNT(*) FROM {TABLE}.manifests")
        files = scalar(spark, f"SELECT COUNT(*) FROM {TABLE}.files")
        entries = scalar(spark, f"SELECT COUNT(*) FROM {TABLE}.entries")
        total_rows = scalar(spark, f"SELECT COUNT(*) FROM {TABLE}")

        print(f"Snapshots: {snapshots}")
        print(f"Manifests: {manifests}")
        print(f"Files: {files}")
        print(f"Entries: {entries}")
        print(f"Total rows: {total_rows}")
    except Exception as e:
        print(f"Metadata query failed: {e}")


def run_demo():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print_metadata(spark, "BEFORE MERGE")

    # Append a small batch to generate a new snapshot
    spark.sql(f"""
        INSERT INTO {TABLE}
        SELECT *
        FROM {TABLE}
        LIMIT 1000
    """)

    print_metadata(spark, "AFTER MERGE")

    # Show latest snapshots (top 5)
    print("\nLatest snapshots:")
    spark.sql(f"SELECT snapshot_id, parent_id, committed_at FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 5").show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    run_demo()
