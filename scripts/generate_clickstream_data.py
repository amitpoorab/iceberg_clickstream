"""
Generate clickstream data and load into Iceberg tables

This script:
1. Generates clickstream events
2. Creates Iceberg tables in Polaris
3. Loads events into the tables
4. Displays statistics
"""

import os
import sys
from datetime import datetime, timedelta
import json

# Add scripts directory to path
sys.path.insert(0, '/home/jovyan/work/scripts')

from clickstream_generator import ClickstreamGenerator
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, BooleanType, TimestampType
from pyspark.sql import functions as F

def create_spark_session():
    """Create a Spark session with Iceberg support"""
    return SparkSession.builder \
        .appName("ClickstreamGenerator") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.defaultCatalog", "iceberg") \
        .getOrCreate()

def get_event_schema():
    """Define the schema for clickstream events"""
    return StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("event_type", StringType(), True),
        StructField("page_url", StringType(), True),
        StructField("referrer_url", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("browser", StringType(), True),
        StructField("os", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("ip_address", StringType(), True),
        StructField("page_load_time_ms", IntegerType(), True),
        StructField("scroll_depth_percent", IntegerType(), True),
        StructField("time_on_page_seconds", IntegerType(), True),
        StructField("is_bounce", BooleanType(), True),
    ])

def generate_and_load_data(spark, num_events=10000, batch_date=None):
    """Generate clickstream data and load into Iceberg"""
    if batch_date is None:
        batch_date = datetime.now() - timedelta(days=1)
    
    print(f"\n{'='*80}")
    print(f"Generating {num_events} clickstream events...")
    print(f"{'='*80}\n")
    
    # Create namespace if not exists
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.clickstream")
    except Exception as e:
        print(f"Namespace creation note: {e}")
    
    # Generate events
    generator = ClickstreamGenerator()
    events = generator.generate_batch(num_events, batch_date)
    
    # Convert to list of dicts and convert timestamp strings to timestamps
    events_data = []
    for event in events:
        event_dict = event.to_dict()
        # Parse timestamp string back to datetime object if it's a string
        if isinstance(event_dict['timestamp'], str):
            event_dict['timestamp'] = datetime.fromisoformat(event_dict['timestamp'])
        events_data.append(event_dict)
    
    print(f"Generated {len(events_data)} events")
    
    # Create DataFrame
    schema = get_event_schema()
    df = spark.createDataFrame(events_data, schema=schema)
    
    # Create table if not exists and insert data
    table_name = "iceberg.clickstream.events"
    
    print(f"\nCreating/updating Iceberg table: {table_name}")
    
    # Write to Iceberg table (create or append)
    try:
        df.writeTo(table_name).create()
        print(f"Created new Iceberg table: {table_name}")
    except:
        # Table already exists, append data
        df.writeTo(table_name).append()
        print(f"Appended {num_events} events to existing table: {table_name}")

    # Also maintain a partitioned table by event_date (derived from timestamp)
    partitioned_table = "iceberg.clickstream.events_by_date"
    df_by_date = df.withColumn("event_date", F.to_date(F.col("timestamp")))

    print(f"\nCreating/updating partitioned Iceberg table: {partitioned_table}")
    try:
        df_by_date.writeTo(partitioned_table).partitionedBy("event_date").create()
        print(f"Created new partitioned table: {partitioned_table}")
    except Exception:
        df_by_date.writeTo(partitioned_table).append()
        print(f"Appended {num_events} events to existing partitioned table: {partitioned_table}")
    
    # Show statistics
    print(f"\n{'='*80}")
    print("Events Statistics:")
    print(f"{'='*80}\n")
    
    spark.sql(f"SELECT COUNT(*) as total_events FROM {table_name}").show()
    spark.sql(f"SELECT event_type, COUNT(*) as count FROM {table_name} GROUP BY event_type ORDER BY count DESC").show()
    spark.sql(f"SELECT country, COUNT(*) as count FROM {table_name} GROUP BY country ORDER BY count DESC LIMIT 10").show()
    spark.sql(f"SELECT device_type, COUNT(*) as count FROM {table_name} GROUP BY device_type ORDER BY count DESC").show()
    
    return df

def main():
    """Main entry point"""
    print("\n" + "="*80)
    print("Iceberg Clickstream Data Generator")
    print("="*80)
    
    # Create Spark session
    print("\nInitializing Spark session...")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    # Generate and load data
    num_events = 1000000  # Generate 100k events
    generate_and_load_data(spark, num_events)
    
    print(f"\n{'='*80}")
    print("Data generation complete!")
    print(f"Access Polaris at: http://localhost:8181")
    print(f"MinIO Console at: http://localhost:9001 (admin/password)")
    print(f"Jupyter Spark at: http://localhost:8888")
    print(f"{'='*80}\n")
    
    spark.stop()

if __name__ == "__main__":
    main()
