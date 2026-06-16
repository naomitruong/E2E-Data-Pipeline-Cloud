import logging
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, to_timestamp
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
CHECKPOINT_DIR = "/opt/spark_checkpoints/iceberg_bronze_orders"

CDC_SCHEMA = StructType([
    StructField("order_id",    IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("amount",      StringType(),  True),  # decimal.handling.mode=string
    StructField("order_date",  StringType(),  True),  # ZonedTimestamp as ISO-8601 string
    StructField("__deleted",   StringType(),  True),
    StructField("__op",        StringType(),  True),  # c/u/d/r
    StructField("__ts_ms",     LongType(),    True),
    StructField("__db",        StringType(),  True),
    StructField("__table",     StringType(),  True),
])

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


def write_to_bronze(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    count = batch_df.count()
    logger.info("Batch %d — writing %d rows to %s", batch_id, count, BRONZE_TABLE)
    spark = batch_df.sparkSession
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    spark.sql(CREATE_TABLE_DDL)
    (
        batch_df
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
        .writeTo(BRONZE_TABLE)
        .append()
    )
    logger.info("Batch %d — committed to Iceberg.", batch_id)


def main():
    global spark
    spark = (
        SparkSession.builder
        .appName("CDC_Kafka_to_Iceberg_Bronze")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse",
                "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
        .config("spark.sql.catalog.lakehouse.s3.endpoint", MINIO_ENDPOINT)
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        .config("spark.sql.catalog.lakehouse.s3.access-key-id", MINIO_ACCESS_KEY)
        .config("spark.sql.catalog.lakehouse.s3.secret-access-key", MINIO_SECRET_KEY)
        .config("spark.sql.catalog.lakehouse.warehouse", "s3://lakehouse/")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )

    df_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    df_parsed = (
        df_raw
        .select(from_json(col("value").cast("string"), CDC_SCHEMA).alias("d"))
        .select("d.*")
        .filter(col("order_id").isNotNull())
    )

    query = (
        df_parsed.writeStream
        .foreachBatch(write_to_bronze)
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="30 seconds")
        .queryName("cdc_to_bronze_orders")
        .start()
    )

    logger.info("Streaming job started — CDC → Iceberg Bronze (topic: %s)", KAFKA_TOPIC)
    query.awaitTermination()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logger.error("Job failed: %s", str(e))
        sys.exit(1)
