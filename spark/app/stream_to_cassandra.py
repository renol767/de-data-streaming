import json
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    upper,
    initcap,
    round as spark_round,
    lit,
    sha2,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
)


try:
    # Optionally load .env for local dev; safe to ignore if missing
    from dotenv import load_dotenv  # type: ignore

    load_dotenv()
except Exception:
    pass

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "events")
CASSANDRA_HOST = os.environ.get("CASSANDRA_HOST", "cassandra")
CHECKPOINT_LOCATION = os.environ.get(
    "CHECKPOINT_LOCATION", "/tmp/checkpoints/kafka_to_cassandra"
)
STARTING_OFFSETS = os.environ.get("STARTING_OFFSETS", "earliest")


def write_to_cassandra(batch_df, batch_id):
    # Per-batch deduplication by event_id
    cleaned = batch_df.dropDuplicates(["event_id"])
    (
        cleaned.select(
            "event_id",
            "user_id",
            "event_type",
            "amount",
            "event_time",
            "city",
            "country",
        )
        .write.format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(table="events", keyspace="de_stream")
        .save()
    )


def main():
    spark = (
        SparkSession.builder.appName("KafkaToCassandra")
        .config("spark.cassandra.connection.host", CASSANDRA_HOST)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    schema = StructType(
        [
            StructField("event_id", StringType()),
            StructField("user_id", StringType()),
            StructField("event_type", StringType()),
            StructField("amount", DoubleType()),
            StructField("event_time", StringType()),
            StructField("city", StringType()),
            StructField("country", StringType()),
        ]
    )

    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .load()
    )

    json_df = raw_df.select(col("key").cast("string"), col("value").cast("string").alias("json"))

    parsed_df = json_df.select(from_json(col("json"), schema).alias("data")).select(
        "data.*"
    )

    # Transformations: normalize text, add VAT 10%, parse timestamp, pseudonymize user_id
    parsed_df = (
        parsed_df.withColumn("event_type", upper(col("event_type")))
        .withColumn("city", initcap(col("city")))
        .withColumn("country", upper(col("country")))
        .withColumn("amount", spark_round(col("amount") * lit(1.10), 2))
        .withColumn(
            "event_time",
            to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        )
        .withColumn("user_id", sha2(col("user_id"), 256))
        .filter(col("amount") > 0)
    )

    query = (
        parsed_df.writeStream.outputMode("append")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .foreachBatch(write_to_cassandra)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
