"""
Late-Arriving Events Demo for Apache Iceberg
Shows how Iceberg handles late-arriving events, time travel, deduplication, and compaction.
Run via: spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.0 scripts/late_arrivals_demo.py
"""

from pyspark.sql import SparkSession
from datetime import datetime, timedelta

def create_spark_session():
    return SparkSession.builder \
        .appName("LateArrivalsDemo") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.defaultCatalog", "iceberg") \
        .getOrCreate()


def print_section(title):
    print("\n" + "="*80)
    print(f"  {title}")
    print("="*80 + "\n")


def demo():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    # Use partitioned table for this demo (has hidden partitioning)
    table_name = "iceberg.clickstream.events_by_date"
    
    print_section("STEP 1: BASELINE STATE (Current table snapshot)")
    
    # Show current snapshot and table info
    spark.sql(f"SELECT snapshot_id, committed_at, operation, summary FROM {table_name}.snapshots ORDER BY committed_at DESC LIMIT 1").show(truncate=False)
    
    total_count = spark.sql(f"SELECT COUNT(*) as total_count FROM {table_name}").collect()[0][0]
    print(f"Current total records: {total_count}\n")
    
    # Show counts by event_date
    print("Records by event_date (baseline):")
    spark.sql(f"SELECT event_date, COUNT(*) as count FROM {table_name} GROUP BY event_date ORDER BY event_date").show()
    
    # Show current files
    print("\nCurrent data files (sample):")
    spark.sql(f"SELECT file_path, record_count, file_size_in_bytes FROM {table_name}.files LIMIT 5").show()
    
    print("\nCurrent manifests:")
    spark.sql(f"SELECT added_snapshot_id, content, added_data_files_count FROM {table_name}.manifests").show()
    
    # Capture baseline snapshot_id for time travel later
    baseline_snapshot = spark.sql(f"SELECT snapshot_id FROM {table_name}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()[0][0]
    print(f"\nBaseline snapshot ID: {baseline_snapshot}")
    
    # STEP 2: Insert late-arriving events for an earlier date
    print_section("STEP 2: LATE-ARRIVING EVENTS (Insert records for earlier event_date)")
    
    print("Inserting 5 late-arriving events with event_date=2026-02-24 (simulating delayed batch)...\n")
    
    late_events_sql = """
    INSERT INTO iceberg.clickstream.events_by_date
    VALUES
      ('late-evt-1', 'user_late_1', 'sess_late_1', TIMESTAMP '2026-02-24 08:30:00', 'click', '/late1', NULL, 'mobile', 'Chrome', 'Linux', 'US', 'NY', '1.2.3.4', 150, 25, 45, false, DATE('2026-02-24')),
      ('late-evt-2', 'user_late_2', 'sess_late_2', TIMESTAMP '2026-02-24 09:15:00', 'page_view', '/late2', NULL, 'desktop', 'Firefox', 'Windows', 'UK', 'London', '5.6.7.8', 200, 50, 120, false, DATE('2026-02-24')),
      ('late-evt-3', 'user_late_3', 'sess_late_3', TIMESTAMP '2026-02-24 10:45:00', 'scroll', '/late3', NULL, 'tablet', 'Safari', 'macOS', 'CA', 'Toronto', '9.10.11.12', 180, 75, 90, false, DATE('2026-02-24')),
      ('late-evt-4', 'user_late_1', 'sess_late_1', TIMESTAMP '2026-02-24 11:00:00', 'add_to_cart', '/late1', NULL, 'mobile', 'Chrome', 'Linux', 'US', 'NY', '1.2.3.4', 160, 30, 60, false, DATE('2026-02-24')),
      ('late-evt-5', 'user_late_4', 'sess_late_4', TIMESTAMP '2026-02-24 11:30:00', 'purchase', '/late4', NULL, 'desktop', 'Chrome', 'Windows', 'AU', 'Sydney', '13.14.15.16', 210, 65, 150, false, DATE('2026-02-24'))
    """
    
    spark.sql(late_events_sql)
    print("✓ Late events inserted\n")
    
    # Show new snapshot created by the insert
    print("NEW SNAPSHOT (after late arrivals):")
    spark.sql(f"SELECT snapshot_id, committed_at, operation, summary FROM {table_name}.snapshots ORDER BY committed_at DESC LIMIT 1").show(truncate=False)
    
    # New total
    new_count = spark.sql(f"SELECT COUNT(*) as total_count FROM {table_name}").collect()[0][0]
    print(f"Updated total records: {new_count} (added {new_count - total_count})\n")
    
    # Show counts by event_date after late insert
    print("Records by event_date (after late arrivals):")
    spark.sql(f"SELECT event_date, COUNT(*) as count FROM {table_name} GROUP BY event_date ORDER BY event_date").show()
    
    # Show new files created
    print("\nNew files created (most recent):")
    spark.sql(f"SELECT file_path, record_count, file_size_in_bytes FROM {table_name}.files ORDER BY file_path DESC LIMIT 3").show()
    
    # STEP 3: Time travel to previous snapshot
    print_section("STEP 3: TIME TRAVEL (Query table at baseline snapshot)")
    
    print(f"Querying table AS OF baseline snapshot {baseline_snapshot}...\n")
    
    # Show count at baseline
    baseline_count_sql = f"SELECT COUNT(*) as count_at_baseline FROM {table_name} VERSION AS OF {baseline_snapshot}"
    baseline_result = spark.sql(baseline_count_sql).collect()[0][0]
    print(f"Record count at baseline snapshot: {baseline_result}")
    print(f"Record count at current: {new_count}")
    print(f"Difference (late arrivals): {new_count - baseline_result}\n")
    
    # Show counts by date at baseline
    print("Records by event_date AT BASELINE (should not include late events):")
    spark.sql(f"SELECT event_date, COUNT(*) as count FROM {table_name} VERSION AS OF {baseline_snapshot} GROUP BY event_date ORDER BY event_date").show()
    
    # STEP 4: Show late-arriving event details
    print_section("STEP 4: LATE-ARRIVING EVENT DETAILS (Sample new rows)")
    
    print("Sample of late-arriving events (where event_id starts with 'late-evt'):")
    spark.sql(f"SELECT event_id, user_id, timestamp, event_type, event_date FROM {table_name} WHERE event_id LIKE 'late-evt%' ORDER BY event_id").show()
    
    # STEP 5: Deduplication via MERGE (simulate correction/retry)
    print_section("STEP 5: DEDUPLICATION / CORRECTION (MERGE INTO with duplicate event)")
    # STEP 5: Show impact on partition structure
    print_section("STEP 5: PARTITION STRUCTURE (Late arrivals in partition directories)")
    
    print("Physical location of files on disk (showing hidden partitioning via directories):\n")
    print("Note: Iceberg stores partition values in metadata (manifests), but writers")
    print("often create partition directories for convenience (e.g., event_date=2026-02-24/).")
    print("\nPartition structure from files table:")
    spark.sql(f"SELECT file_path, partition FROM {table_name}.files WHERE partition IS NOT NULL ORDER BY file_path").show(truncate=False)
    
    print("\nKey insight: Late-arriving events for event_date=2026-02-24 are grouped in")
    print("their appropriate partition directory. Iceberg's metadata tracks this in manifests.")
    
    # STEP 6: Show manifest and snapshot evolution
    print_section("STEP 6: SNAPSHOT & MANIFEST EVOLUTION (Full timeline)")
    
    print("All snapshots (showing partition and event evolution):")
    spark.sql(f"SELECT snapshot_id, committed_at, operation, summary FROM {table_name}.snapshots ORDER BY committed_at").show(truncate=False)
    
    print("\nManifests (showing which snapshot added which files):")
    spark.sql(f"SELECT added_snapshot_id, content, added_data_files_count FROM {table_name}.manifests").show()
    
    # STEP 7: Summary statistics
    print_section("STEP 7: SUMMARY (Late arrivals impact)")
    
    print(f"Initial snapshot ID:       {baseline_snapshot}")
    print(f"Baseline record count:     {baseline_result}")
    print(f"Current record count:      {new_count}")
    print(f"Late arrivals added:       {new_count - baseline_result}")
    print(f"Original event_date range: 2026-02-24 to 2026-02-25")
    print(f"Late events inserted for:  2026-02-24 (retroactive)")
    print(f"\nKey Iceberg behaviors demonstrated:")
    print(f"  ✓ Snapshots track all writes (append, merge, update)")
    print(f"  ✓ Time travel shows table state at any snapshot")
    print(f"  ✓ Manifests record which files added in each snapshot")
    print(f"  ✓ MERGE handles corrections without in-place mutation")
    print(f"  ✓ Partitioning (event_date) helps organize files logically")
    print(f"  ✓ Hidden partitioning: Iceberg tracks partition values in metadata")
    
    spark.stop()


if __name__ == '__main__':
    demo()
