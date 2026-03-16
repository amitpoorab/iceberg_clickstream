#!/usr/bin/env python3
"""
Simulate late-arriving data without MERGE by appending corrected rows
and querying a deduplicated view using ingest_ts.
"""

from pyspark.sql import SparkSession

TABLE = "iceberg.clickstream.events_by_date"


def create_spark_session():
    return SparkSession.builder \
        .appName("LateArrivalSimulation") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.defaultCatalog", "iceberg") \
        .getOrCreate()


def run():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Add ingest_ts column if it doesn't exist
    try:
        spark.sql(f"""
            ALTER TABLE {TABLE}
            ADD COLUMN ingest_ts TIMESTAMP
        """)
    except Exception:
        pass

    # Snapshot count before
    before_snapshots = spark.sql(f"SELECT COUNT(*) FROM {TABLE}.snapshots").collect()[0][0]

    # Create synthetic "late" rows without scanning the full table
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW late_base AS
        SELECT
            CONCAT('late_event_', id) AS event_id,
            CONCAT('late_user_', id) AS user_id,
            CONCAT('late_session_', id) AS session_id,
            current_timestamp() - INTERVAL 1 DAY AS timestamp,
            'click' AS event_type,
            '/late-arrival' AS page_url,
            'mobile' AS device_type,
            'Chrome' AS browser,
            'macOS' AS os,
            'US' AS country,
            'Seattle' AS city,
            1200 AS page_load_time_ms,
            45 AS scroll_depth_percent,
            30 AS time_on_page_seconds,
            false AS is_bounce,
            TO_DATE(current_timestamp() - INTERVAL 1 DAY) AS event_date,
            current_timestamp() AS ingest_ts
        FROM range(1000)
    """)

    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW late_updates AS
        SELECT
            event_id,
            user_id,
            session_id,
            timestamp,
            event_type,
            page_url,
            device_type,
            browser,
            os,
            country,
            city,
            page_load_time_ms,
            scroll_depth_percent,
            time_on_page_seconds + 5 AS time_on_page_seconds,
            is_bounce,
            event_date,
            current_timestamp() AS ingest_ts
        FROM late_base
    """)

    # Insert base rows then corrected updates (same event_id)
    spark.sql(f"INSERT INTO {TABLE} SELECT * FROM late_base")
    spark.sql(f"INSERT INTO {TABLE} SELECT * FROM late_updates")

    # Snapshot count after
    after_snapshots = spark.sql(f"SELECT COUNT(*) FROM {TABLE}.snapshots").collect()[0][0]

    base_count = spark.sql("SELECT COUNT(*) FROM late_base").collect()[0][0]
    update_count = spark.sql("SELECT COUNT(*) FROM late_updates").collect()[0][0]

    print("\nLate-arrival simulation complete")
    print(f"Snapshots before: {before_snapshots}")
    print(f"Snapshots after:  {after_snapshots}")
    print(f"Late base rows inserted: {base_count}")
    print(f"Late update rows inserted: {update_count}")

    latest_snapshot = spark.sql(
        f"SELECT snapshot_id FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()[0][0]

    print("\nLatest snapshot file stats:")
    spark.sql(f"""
        SELECT status, SUM(data_file.record_count) AS records
        FROM {TABLE}.entries
        WHERE snapshot_id = {latest_snapshot}
        GROUP BY status
        ORDER BY status
    """).show()

    print("\nExample dedup query (not executed to avoid full-table scan):")
    print(
        f"""
SELECT *
FROM (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ingest_ts DESC NULLS LAST) AS rn
    FROM {TABLE}
    WHERE event_id LIKE 'late_event_%'
)
WHERE rn = 1
LIMIT 5
        """.strip()
    )

    spark.stop()


if __name__ == "__main__":
    run()
