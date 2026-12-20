import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


DATA = Path("/data")
BRONZE = DATA / "lakehouse" / "bronze"
HISTORY = str(BRONZE / "history")
KAFKA = str(BRONZE / "kafka")
KAFKA_CHECKPOINT = str(DATA / "lakehouse" / "checkpoints" / "bronze-kafka")
KAFKA_TOPIC = "retail.sales.raw"


def load_history(spark):
    history = (
        spark.read.text(str(DATA / "history.jsonl"))
        .select(
            F.col("value").alias("raw_payload"),
            F.lit("batch").alias("source"),
            F.input_file_name().alias("source_file"),
            F.current_timestamp().alias("ingested_at"),
        )
    )
    # The prepared file is a complete historical snapshot. Replacement is atomic.
    history.write.format("delta").mode("overwrite").save(HISTORY)


def load_kafka(spark, *, follow):
    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .select(
            F.col("value").cast("string").alias("raw_payload"),
            F.lit("kafka").alias("source"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingested_at"),
        )
    )
    writer = (
        events.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", KAFKA_CHECKPOINT)
    )
    if follow:
        writer = writer.trigger(processingTime="5 seconds")
    else:
        writer = writer.trigger(availableNow=True)
    writer.start(KAFKA).awaitTermination()


def show_counts(spark):
    for source, table in [("history", HISTORY), ("kafka", KAFKA)]:
        rows = spark.read.format("delta").load(table).count()
        print(f"BRONZE {source}: {rows} lignes", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Alimenter les tables Delta Bronze de SmartSales.")
    parser.add_argument("mode", choices=["load", "follow", "check"])
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("SmartSales Bronze")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.mode == "load":
            load_history(spark)
            load_kafka(spark, follow=False)
            show_counts(spark)
        elif args.mode == "follow":
            load_kafka(spark, follow=True)
        else:
            show_counts(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
