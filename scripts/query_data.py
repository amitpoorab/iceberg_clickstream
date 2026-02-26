#!/usr/bin/env python3
"""
Quick query script to verify Iceberg table
"""

from pyspark.sql import SparkSession

def create_spark_session():
    """Create a Spark session with Iceberg support"""
    return SparkSession.builder \
        .appName("DataQuery") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.defaultCatalog", "iceberg") \
        .getOrCreate()

spark = create_spark_session()
spark.sparkContext.setLogLevel("WARN")

try:
    result = spark.sql("SELECT COUNT(*) as total_events FROM iceberg.clickstream.events")
    result.show()
except Exception as e:
    print(f"Error: {e}")
finally:
    spark.stop()
