import json
from pathlib import Path
from tempfile import NamedTemporaryFile

import great_expectations as gx
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.storagelevel import StorageLevel

from bronze import BRONZE, HISTORY, KAFKA


SILVER = BRONZE.parent / "silver" / "transactions"
QUALITY_REPORT = BRONZE.parent / "quality" / "silver.json"
RETAIL_SCHEMA = """
    event_id STRING, invoice_no STRING, stock_code STRING, description STRING,
    quantity INT, invoice_date STRING, unit_price DECIMAL(18,6), country STRING
"""


def classify_transactions(spark):
    history = spark.read.format("delta").load(HISTORY)
    kafka = spark.read.format("delta").load(KAFKA)
    bronze = history.unionByName(kafka, allowMissingColumns=True)
    typed = (
        bronze.withColumn("retail", F.from_json("raw_payload", RETAIL_SCHEMA))
        .select("*", "retail.*")
        .drop("retail")
        .withColumn(
            "invoice_date",
            F.try_to_timestamp("invoice_date", F.lit("yyyy-MM-dd'T'HH:mm:ss")),
        )
    )
    for column in ["event_id", "invoice_no", "stock_code", "description", "country"]:
        typed = typed.withColumn(column, F.trim(F.col(column)))

    reason = (
        F.when(F.col("event_id").isNull() | (F.col("event_id") == ""), "invalid_event_id")
        .when(F.col("invoice_no").isNull() | (F.col("invoice_no") == ""), "invalid_invoice")
        .when(F.col("stock_code").isNull() | (F.col("stock_code") == ""), "invalid_stock_code")
        .when(F.col("country").isNull() | (F.col("country") == ""), "invalid_country")
        .when(F.col("invoice_date").isNull(), "invalid_invoice_date")
        .when(F.col("quantity").isNull() | (F.col("quantity") == 0), "invalid_quantity")
        .when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), "invalid_unit_price")
    )
    rows = typed.withColumn("reject_reason", reason)
    replay_order = Window.partitionBy("event_id").orderBy(
        F.col("reject_reason").isNotNull(),
        F.col("source"),
        F.col("kafka_offset").asc_nulls_last(),
        F.col("ingested_at"),
        F.col("raw_payload"),
    )
    return (
        rows.withColumn("event_rank", F.row_number().over(replay_order))
        .withColumn(
            "reject_reason",
            F.when(
                F.col("reject_reason").isNull() & (F.col("event_rank") > 1),
                F.lit("duplicate_event_id"),
            ).otherwise(F.col("reject_reason")),
        )
        .withColumn("quality_status", F.when(F.col("reject_reason").isNull(), "accepted").otherwise("quarantined"))
        .withColumn(
            "transaction_type",
            F.when(
                F.col("reject_reason").isNull(),
                F.when(
                    (F.col("quantity") < 0) | F.upper(F.col("invoice_no")).startswith("C"),
                    "return_or_cancellation",
                ).otherwise("sale"),
            ),
        )
        .drop("event_rank")
    )


def validate(accepted):
    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_spark(name="smartsales")
    asset = data_source.add_dataframe_asset(name="transactions")
    batch = asset.add_batch_definition_whole_dataframe(name="silver_input")
    suite = context.suites.add(gx.ExpectationSuite(name="silver_transactions"))
    for column in ["event_id", "invoice_no", "stock_code", "country", "invoice_date", "quantity", "unit_price"]:
        suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column=column))
    suite.add_expectation(gx.expectations.ExpectTableRowCountToBeBetween(min_value=1))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column="event_id"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(column="unit_price", min_value=0))
    definition = context.validation_definitions.add(
        gx.ValidationDefinition(name="silver_input", data=batch, suite=suite)
    )
    return definition.run(
        batch_parameters={"dataframe": accepted},
        result_format={"result_format": "BASIC", "partial_unexpected_count": 0},
    )


def write_quality_report(result, counts, *, published):
    QUALITY_REPORT.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=QUALITY_REPORT.parent, delete=False) as report:
        json.dump(
            {"published": published, "row_counts": counts, "validation": result.to_json_dict()},
            report,
            indent=2,
            default=str,
        )
    temporary = Path(report.name)
    try:
        temporary.replace(QUALITY_REPORT)
    finally:
        temporary.unlink(missing_ok=True)


def main():
    spark = (
        SparkSession.builder.appName("SmartSales Silver")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        rows = classify_transactions(spark).persist(StorageLevel.DISK_ONLY)
        counts = {row.quality_status: row["count"] for row in rows.groupBy("quality_status").count().collect()}
        result = validate(rows.filter(F.col("quality_status") == "accepted"))
        if not result.success:
            write_quality_report(result, counts, published=False)
            raise RuntimeError("Validation Great Expectations échouée. Voir le rapport Silver.")

        # Publish accepted and rejected rows in one Delta transaction.
        rows.write.format("delta").mode("overwrite").partitionBy("quality_status").save(str(SILVER))
        write_quality_report(result, counts, published=True)
        print(f"SILVER accepted: {counts.get('accepted', 0)} lignes", flush=True)
        print(f"SILVER quarantined: {counts.get('quarantined', 0)} lignes", flush=True)
        print(f"GREAT EXPECTATIONS: {result.statistics['successful_expectations']} contrôles validés", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
