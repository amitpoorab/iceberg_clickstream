#!/usr/bin/env python3
"""
Validate and test Iceberg data - check if data is properly inserted into Iceberg table
"""

import sys
from pyspark.sql import SparkSession

def create_spark_session():
    """Create a Spark session with Iceberg support"""
    return SparkSession.builder \
        .appName("DataValidator") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.defaultCatalog", "iceberg") \
        .getOrCreate()

def main():
    """Main validation function"""
    print("\n" + "="*80)
    print("Iceberg Data Validation")
    print("="*80 + "\n")
    
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    table_name = "iceberg.clickstream.events"
    
    try:
        # Test 1: Count total events
        print("✓ Test 1: Counting total events...")
        result = spark.sql(f"SELECT COUNT(*) as total FROM {table_name}")
        total_count = result.collect()[0][0]
        print(f"  Total events: {total_count}")
        
        if total_count == 0:
            print("  ⚠ WARNING: Table is empty!")
            return False
        
        # Test 2: Check event distribution
        print("\n✓ Test 2: Event type distribution...")
        spark.sql(f"""
            SELECT event_type, COUNT(*) as count, 
                   ROUND(COUNT(*) * 100.0 / {total_count}, 2) as percentage
            FROM {table_name}
            GROUP BY event_type
            ORDER BY count DESC
        """).show()
        
        # Test 3: Geographic distribution
        print("\n✓ Test 3: Top 10 countries...")
        spark.sql(f"""
            SELECT country, COUNT(*) as count
            FROM {table_name}
            GROUP BY country
            ORDER BY count DESC
            LIMIT 10
        """).show()
        
        # Test 4: Device distribution
        print("\n✓ Test 4: Device type distribution...")
        spark.sql(f"""
            SELECT device_type, COUNT(*) as count
            FROM {table_name}
            GROUP BY device_type
            ORDER BY count DESC
        """).show()
        
        # Test 5: Data quality checks
        print("\n✓ Test 5: Data quality metrics...")
        spark.sql(f"""
            SELECT 
                COUNT(*) as total_events,
                COUNT(DISTINCT user_id) as unique_users,
                COUNT(DISTINCT session_id) as unique_sessions,
                COUNT(DISTINCT device_type) as device_types,
                COUNT(DISTINCT country) as countries
            FROM {table_name}
        """).show()
        
        # Test 6: Sample records
        print("\n✓ Test 6: Sample 5 records...")
        spark.sql(f"""
            SELECT user_id, session_id, event_type, page_url, device_type, country, timestamp
            FROM {table_name}
            LIMIT 5
        """).show(truncate=False)
        
        # Test 7: Table metadata
        print("\n✓ Test 7: Table information...")
        spark.sql(f"DESCRIBE {table_name}").show(truncate=False)
        
        # Test 8: Iceberg snapshots (table history)
        print("\n✓ Test 8: Table snapshots/history...")
        try:
            spark.sql(f"SELECT * FROM {table_name}.snapshots").show()
        except:
            print("  (Snapshots not available for this table type)")
        
        # Test 9: Bounce rate analysis
        print("\n✓ Test 9: Bounce rate statistics...")
        spark.sql(f"""
            SELECT 
                COUNT(*) as total_events,
                SUM(CASE WHEN is_bounce = true THEN 1 ELSE 0 END) as bounce_count,
                ROUND(SUM(CASE WHEN is_bounce = true THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as bounce_rate_percent
            FROM {table_name}
        """).show()
        
        # Test 10: Timestamp range
        print("\n✓ Test 10: Data time range...")
        spark.sql(f"""
            SELECT 
                MIN(timestamp) as earliest_timestamp,
                MAX(timestamp) as latest_timestamp
            FROM {table_name}
        """).show()
        
        print("\n" + "="*80)
        print("✓ All validation tests completed successfully!")
        print("="*80 + "\n")
        
        return True
        
    except Exception as e:
        print(f"\n✗ Error during validation: {e}")
        print("\nPlease ensure you have run 'make generate' first to create the table.")
        return False
    finally:
        spark.stop()

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
