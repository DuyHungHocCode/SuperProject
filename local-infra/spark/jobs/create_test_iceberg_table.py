"""End-to-end smoke test for the Spark <-> Iceberg REST <-> MinIO path.

Run:
    docker exec -it spark spark-submit /opt/spark/jobs/create_test_iceberg_table.py
"""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("iceberg-smoke-test").getOrCreate()
)

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.demo")

spark.sql(
    """
    CREATE TABLE IF NOT EXISTS lakehouse.demo.smoke (
        id     BIGINT,
        label  STRING,
        ts     TIMESTAMP
    ) USING iceberg
    """
)

spark.sql(
    """
    INSERT INTO lakehouse.demo.smoke VALUES
        (1, 'first',  current_timestamp()),
        (2, 'second', current_timestamp()),
        (3, 'third',  current_timestamp())
    """
)

print("=== rows in lakehouse.demo.smoke ===")
spark.sql("SELECT * FROM lakehouse.demo.smoke ORDER BY id").show(truncate=False)

print("=== snapshots ===")
spark.sql("SELECT * FROM lakehouse.demo.smoke.snapshots").show(truncate=False)

spark.stop()
