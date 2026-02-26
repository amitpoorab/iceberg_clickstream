import sys
from pyspark.sql import SparkSession

# Ensure scripts on path for consistency with other scripts in repo
sys.path.insert(0, '/home/jovyan/work/scripts')


def create_spark_session():
    return SparkSession.builder \
        .appName("CreatePartitionedTable") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.defaultCatalog", "iceberg") \
        .getOrCreate()


def main():
    print("Creating partitioned table: iceberg.clickstream.events_by_date")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Ensure namespace exists
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.clickstream")
    except Exception as e:
        print(f"Namespace creation note: {e}")

    # Attempt to create a new partitioned table as a CTAS. If table already exists, fallback to INSERT.
    create_sql = """
    CREATE TABLE iceberg.clickstream.events_by_date
    USING iceberg
    PARTITIONED BY (event_date)
    AS
    SELECT *, DATE(timestamp) AS event_date FROM iceberg.clickstream.events
    """

    try:
        spark.sql(create_sql)
        print("Created table iceberg.clickstream.events_by_date and populated data.")
    except Exception as e:
        print(f"Create failed or table exists: {e}\nAttempting to INSERT INTO existing table...")
        insert_sql = "INSERT INTO iceberg.clickstream.events_by_date SELECT *, DATE(timestamp) AS event_date FROM iceberg.clickstream.events"
        spark.sql(insert_sql)
        print("Inserted data into existing iceberg.clickstream.events_by_date table.")

    spark.stop()


if __name__ == '__main__':
    main()
