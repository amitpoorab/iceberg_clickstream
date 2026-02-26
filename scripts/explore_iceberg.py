#!/usr/bin/env python3
"""
Explore Iceberg table structure, metadata, and data samples
"""

from pyspark.sql import SparkSession
import json
import os

def create_spark_session():
    """Create a Spark session with Iceberg support"""
    return SparkSession.builder \
        .appName("IcebergExplorer") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.defaultCatalog", "iceberg") \
        .getOrCreate()

spark = create_spark_session()
spark.sparkContext.setLogLevel("WARN")

print("\n" + "="*80)
print("ICEBERG TABLE EXPLORER")
print("="*80 + "\n")

# 1. List all namespaces
print("1. NAMESPACES IN CATALOG")
print("-" * 80)
spark.sql("SHOW NAMESPACES").show()

# 2. List all tables in clickstream namespace
print("\n2. TABLES IN 'clickstream' NAMESPACE")
print("-" * 80)
spark.sql("SHOW TABLES IN iceberg.clickstream").show()

# 3. Describe table schema
print("\n3. TABLE SCHEMA (Full Details)")
print("-" * 80)
spark.sql("DESCRIBE EXTENDED iceberg.clickstream.events").show(truncate=False)

# 4. Table properties
print("\n4. TABLE PROPERTIES")
print("-" * 80)
spark.sql("SHOW TBLPROPERTIES iceberg.clickstream.events").show(truncate=False)

# 5. Show snapshots/table history
print("\n5. TABLE SNAPSHOTS (Time Travel History)")
print("-" * 80)
try:
    snap_df = spark.sql("SELECT * FROM iceberg.clickstream.events.snapshots")
    snap_df.show(truncate=False)
except Exception as e:
    print(f"Snapshots info: {e}")

# 6. Manifests
print("\n6. TABLE MANIFESTS")
print("-" * 80)
try:
    mani_df = spark.sql("SELECT * FROM iceberg.clickstream.events.manifests")
    mani_df.show(truncate=False)
except Exception as e:
    print(f"Manifests info: {e}")

# 7. Files in the table
print("\n7. DATA FILES IN TABLE")
print("-" * 80)
try:
    files_df = spark.sql("SELECT * FROM iceberg.clickstream.events.files")
    files_df.select("file_path", "file_size_in_bytes", "record_count").show(truncate=False)
except Exception as e:
    print(f"Files info: {e}")

# 8. Data statistics
print("\n8. DATA STATISTICS")
print("-" * 80)
spark.sql("""
    SELECT 
        COUNT(*) as total_records,
        COUNT(DISTINCT user_id) as unique_users,
        COUNT(DISTINCT session_id) as unique_sessions,
        COUNT(DISTINCT event_type) as event_types,
        COUNT(DISTINCT country) as countries,
        COUNT(DISTINCT device_type) as device_types
    FROM iceberg.clickstream.events
""").show()

# 9. Sample data (first 5 rows)
print("\n9. SAMPLE DATA (First 5 Records)")
print("-" * 80)
spark.sql("""
    SELECT 
        event_id, user_id, event_type, country, device_type, 
        timestamp, page_url, is_bounce
    FROM iceberg.clickstream.events
    LIMIT 5
""").show(truncate=False)

# 10. Data by event type
print("\n10. EVENT TYPE BREAKDOWN")
print("-" * 80)
spark.sql("""
    SELECT 
        event_type,
        COUNT(*) as count,
        ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM iceberg.clickstream.events), 2) as percentage
    FROM iceberg.clickstream.events
    GROUP BY event_type
    ORDER BY count DESC
""").show()

# 11. Data by device type
print("\n11. DEVICE TYPE BREAKDOWN")
print("-" * 80)
spark.sql("""
    SELECT 
        device_type,
        COUNT(*) as count,
        ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM iceberg.clickstream.events), 2) as percentage
    FROM iceberg.clickstream.events
    GROUP BY device_type
    ORDER BY count DESC
""").show()

# 12. Data by country
print("\n12. TOP 15 COUNTRIES")
print("-" * 80)
spark.sql("""
    SELECT 
        country,
        COUNT(*) as count
    FROM iceberg.clickstream.events
    GROUP BY country
    ORDER BY count DESC
    LIMIT 15
""").show()

# 13. Time range
print("\n13. DATA TIME RANGE")
print("-" * 80)
spark.sql("""
    SELECT 
        MIN(timestamp) as earliest,
        MAX(timestamp) as latest,
        DATEDIFF(MAX(timestamp), MIN(timestamp)) as days_span
    FROM iceberg.clickstream.events
""").show()

# 14. User behavior metrics
print("\n14. USER BEHAVIOR METRICS")
print("-" * 80)
spark.sql("""
    SELECT 
        ROUND(AVG(page_load_time_ms), 2) as avg_page_load_ms,
        ROUND(AVG(time_on_page_seconds), 2) as avg_time_on_page_sec,
        ROUND(AVG(scroll_depth_percent), 2) as avg_scroll_depth,
        SUM(CASE WHEN is_bounce = true THEN 1 ELSE 0 END) as bounce_count,
        ROUND(SUM(CASE WHEN is_bounce = true THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as bounce_rate_pct
    FROM iceberg.clickstream.events
""").show()

print("\n" + "="*80)
print("PHYSICAL STORAGE INFO")
print("="*80 + "\n")

warehouse_path = "/home/jovyan/work/data/iceberg_warehouse/clickstream/events"

# Show file structure
print(f"Warehouse Location: {warehouse_path}\n")

# Count parquet files
parquet_files = len([f for f in os.listdir(f"{warehouse_path}/data") if f.endswith(".parquet")])
print(f"Parquet Data Files: {parquet_files}")

# Get total size
import subprocess
result = subprocess.run(
    ["du", "-sh", warehouse_path],
    capture_output=True,
    text=True
)
print(f"Total Data Size: {result.stdout.strip()}")

# Show metadata
metadata_path = f"{warehouse_path}/metadata"
if os.path.exists(metadata_path):
    metadata_files = os.listdir(metadata_path)
    print(f"\nMetadata Files ({len(metadata_files)}):")
    for f in sorted(metadata_files):
        print(f"  - {f}")
        
    # Show latest metadata.json
    metadata_json = f"{metadata_path}/v1.metadata.json"
    if os.path.exists(metadata_json):
        print(f"\nLatest Metadata (v1.metadata.json):")
        with open(metadata_json, 'r') as f:
            metadata = json.load(f)
            print(f"  Format Version: {metadata.get('format-version')}")
            print(f"  Schema ID: {metadata.get('current-schema-id')}")
            print(f"  Snapshot ID: {metadata.get('current-snapshot-id')}")
            print(f"  Partition Spec ID: {metadata.get('default-partition-spec-id')}")

print("\n" + "="*80 + "\n")

spark.stop()
