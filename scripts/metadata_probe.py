#!/usr/bin/env python3
"""
Read-only probe for Iceberg metadata tables.
"""

from pyspark.sql import SparkSession

TABLE = "iceberg.clickstream.events_by_date"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("MetadataProbe")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "hadoop")
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.defaultCatalog", "iceberg")
        .getOrCreate()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("\n=== SNAPSHOTS (latest 5) ===")
    spark.sql(
        f"""
        SELECT
          snapshot_id,
          parent_id,
          committed_at,
          operation,
          summary['added-records'] AS added_records,
          summary['total-records'] AS total_records,
          summary['added-data-files'] AS added_data_files
        FROM {TABLE}.snapshots
        ORDER BY committed_at DESC
        LIMIT 5
        """
    ).show(truncate=False)

    print("\n=== MANIFESTS (latest 10 by added_snapshot_id) ===")
    spark.sql(
        f"""
        SELECT
          added_snapshot_id,
          content,
          added_data_files_count,
          existing_data_files_count,
          deleted_data_files_count,
          partition_summaries
        FROM {TABLE}.manifests
        ORDER BY added_snapshot_id DESC
        LIMIT 10
        """
    ).show(truncate=False)

    print("\n=== FILES (partition-level summary) ===")
    spark.sql(
        f"""
        SELECT
          partition,
          COUNT(*) AS file_count,
          SUM(record_count) AS total_rows,
          ROUND(SUM(file_size_in_bytes) / 1024.0 / 1024.0, 2) AS total_size_mb,
          ROUND(AVG(file_size_in_bytes) / 1024.0 / 1024.0, 2) AS avg_file_mb
        FROM {TABLE}.files
        GROUP BY partition
        ORDER BY partition
        """
    ).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
