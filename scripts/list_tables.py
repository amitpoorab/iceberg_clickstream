from pyspark.sql import SparkSession


def create_spark_session():
    return SparkSession.builder \
        .appName("ListIcebergTables") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/home/jovyan/work/data/iceberg_warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.defaultCatalog", "iceberg") \
        .getOrCreate()


if __name__ == '__main__':
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print("\nTables in namespace 'iceberg.clickstream':")
    spark.sql("SHOW TABLES IN iceberg.clickstream").show(truncate=False)
    print("\nDescribe iceberg.clickstream.events_by_date:")
    try:
        spark.sql("DESCRIBE EXTENDED iceberg.clickstream.events_by_date").show(truncate=False)
    except Exception as e:
        print(f"Describe failed: {e}")
    spark.stop()
