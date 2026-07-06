import logging
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, get_json_object, to_timestamp
from pyspark.sql.types import DecimalType, IntegerType, LongType, StringType, StructField, StructType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC = "cdc.source_db.orders"
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minio")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minio_secret_2024")

CDC_SCHEMA = StructType(
    [
        StructField("order_id", IntegerType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("amount", StringType(), True),  # decimal.handling.mode=string
        StructField("order_date", StringType(), True),  # ZonedTimestamp as ISO-8601 string
        StructField("__deleted", StringType(), True),
        StructField("__op", StringType(), True),  # c/u/d/r
        StructField("__ts_ms", LongType(), True),
        StructField("__db", StringType(), True),
        StructField("__table", StringType(), True),
    ]
)

BRONZE_TABLE = "lakehouse.bronze.orders"

CREATE_TABLE_DDL = f"""
    CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
        order_id     INT,
        customer_id  INT,
        amount       DECIMAL(10, 2),
        order_date   TIMESTAMP,
        _cdc_deleted BOOLEAN,
        _cdc_op      STRING,
        _cdc_ts_ms   BIGINT,
        _ingested_at TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (days(order_date))
"""


def main():
    spark = (
        SparkSession.builder.appName("CDC_Kafka_to_Iceberg_Bronze")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
        .config("spark.sql.catalog.lakehouse.warehouse", "s3://lakehouse/")
        .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
        .config("spark.openlineage.transport.type", "http")
        .config("spark.openlineage.transport.url", "http://marquez:5000")
        .config("spark.openlineage.namespace", "lakehouse-pipeline")
        .getOrCreate()
    )

    # Read all existing Kafka messages as a static batch (one-shot, then exit).
    df_raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    df = (
        df_raw.select(
            from_json(
                get_json_object(col("value").cast("string"), "$.payload"),
                CDC_SCHEMA,
            ).alias("d")
        )
        .select("d.*")
        .filter(col("order_id").isNotNull())
        .select(
            col("order_id").cast(IntegerType()),
            col("customer_id").cast(IntegerType()),
            col("amount").cast(DecimalType(10, 2)),
            to_timestamp(col("order_date")).alias("order_date"),
            (col("__deleted") == "true").alias("_cdc_deleted"),
            col("__op").alias("_cdc_op"),
            col("__ts_ms").alias("_cdc_ts_ms"),
            current_timestamp().alias("_ingested_at"),
        )
    )

    count = df.count()
    logger.info("Loaded %d order records from Kafka (topic: %s)", count, KAFKA_TOPIC)

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    spark.sql(CREATE_TABLE_DDL)

    df.writeTo(BRONZE_TABLE).append()
    logger.info("Written %d rows to %s — batch complete.", count, BRONZE_TABLE)

    spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logger.error("Job failed: %s", str(e))
        sys.exit(1)
