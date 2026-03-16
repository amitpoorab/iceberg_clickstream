#!/usr/bin/env python3
"""
Run Iceberg compaction (rewrite data files) and show before/after file counts.
"""

from pyspark.sql import SparkSession

TABLE = "iceberg.clickstream.events_by_date"


def create_spark_session():
    return SparkSession.builder \
        .appName("IcebergCompactionDemo") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.defaultCatalog", "iceberg") \
        .config("spark.sql.shuffle.partitions", "20") \
        .getOrCreate()


def scalar(spark, sql):
    return spark.sql(sql).collect()[0][0]


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("\n=== BEFORE COMPACTION ===")
    files_before = scalar(spark, f"SELECT COUNT(*) FROM {TABLE}.files")
    manifests_before = scalar(spark, f"SELECT COUNT(*) FROM {TABLE}.manifests")
    print(f"Files: {files_before}")
    print(f"Manifests: {manifests_before}")

    print("\nRunning rewrite_data_files...")
    spark.sql(f"""
        CALL iceberg.system.rewrite_data_files(
            table => '{TABLE}',
            options => map(
                'target-file-size-bytes', '268435456',
                'max-file-group-size-bytes', '536870912',
                'min-input-files', '5'
            )
        )
    """)

    print("\n=== AFTER COMPACTION ===")
    files_after = scalar(spark, f"SELECT COUNT(*) FROM {TABLE}.files")
    manifests_after = scalar(spark, f"SELECT COUNT(*) FROM {TABLE}.manifests")
    print(f"Files: {files_after}")
    print(f"Manifests: {manifests_after}")

    spark.stop()


if __name__ == "__main__":
    main()
