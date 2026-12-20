from pyspark.sql import SparkSession, Window, functions as F
from pyspark.storagelevel import StorageLevel

from bronze import BRONZE


SILVER = str(BRONZE.parent / "silver" / "transactions")
GOLD = BRONZE.parent / "gold"
SALES_CUBE = str(GOLD / "sales_cube")
DEMAND_FEATURES = str(GOLD / "demand_features")


def build_sales_cube(accepted):
    accepted.createOrReplaceTempView("accepted_transactions")
    return accepted.sparkSession.sql("""
        WITH valued AS (
            SELECT
                sale_date,
                stock_code,
                country,
                source,
                transaction_type = 'sale' AS is_sale,
                ABS(CAST(quantity AS BIGINT)) AS units,
                ABS(CAST(quantity AS BIGINT)) * unit_price AS amount_gbp
            FROM accepted_transactions
        ),
        by_source AS (
            SELECT
                sale_date,
                stock_code,
                country,
                source,
                COUNT(*) AS transaction_lines,
                SUM(CASE WHEN is_sale THEN units ELSE 0 END) AS units_sold,
                SUM(CASE WHEN is_sale THEN 0 ELSE units END) AS units_returned,
                SUM(CASE WHEN is_sale THEN 0 ELSE 1 END) AS return_or_cancellation_lines,
                SUM(CASE WHEN is_sale THEN amount_gbp ELSE 0 END) AS gross_sales_gbp,
                SUM(CASE WHEN is_sale THEN 0 ELSE amount_gbp END) AS refunds_gbp,
                SUM(CASE WHEN is_sale THEN amount_gbp ELSE -amount_gbp END) AS net_sales_gbp
            FROM valued
            GROUP BY sale_date, stock_code, country, source
        )
        SELECT
            sale_date,
            stock_code,
            country,
            source,
            GROUPING_ID() AS grouping_id,
            SUM(transaction_lines) AS transaction_lines,
            SUM(units_sold) AS units_sold,
            SUM(units_returned) AS units_returned,
            SUM(return_or_cancellation_lines) AS return_or_cancellation_lines,
            SUM(gross_sales_gbp) AS gross_sales_gbp,
            SUM(refunds_gbp) AS refunds_gbp,
            SUM(net_sales_gbp) AS net_sales_gbp
        FROM by_source
        GROUP BY CUBE(sale_date, stock_code, country, source)
    """)


def build_demand_features(accepted, forecast_date=None):
    history = accepted.filter(F.col("source") == "batch")
    if forecast_date is None:
        calendar_end = history.agg(F.max("sale_date").alias("calendar_end"))
    else:
        history = history.filter(F.col("sale_date") < F.lit(forecast_date))
        calendar_end = accepted.sparkSession.range(1).select(F.lit(forecast_date).alias("calendar_end"))
    daily_sales = (
        history.filter(
            (F.col("transaction_type") == "sale")
            & F.col("stock_code").rlike(r"^[0-9]{5}[A-Za-z0-9]*$")
        )
        .groupBy("stock_code", "sale_date")
        .agg(F.sum("quantity").alias("target_units"))
    )
    calendar = (
        daily_sales.groupBy("stock_code")
        .agg(F.min("sale_date").alias("first_sale_date"))
        .crossJoin(F.broadcast(calendar_end))
        .select(
            "stock_code",
            F.explode(F.sequence("first_sale_date", "calendar_end")).alias("sale_date"),
        )
    )
    by_day = Window.partitionBy("stock_code").orderBy("sale_date")
    features = (
        calendar.join(daily_sales, ["stock_code", "sale_date"], "left")
        .fillna({"target_units": 0})
        .select(
            "stock_code",
            F.col("sale_date").alias("target_date"),
            "target_units",
            F.lag("target_units", 1).over(by_day).alias("units_lag_1d"),
            F.lag("target_units", 7).over(by_day).alias("units_lag_7d"),
            F.avg("target_units").over(by_day.rowsBetween(-7, -1)).alias("units_avg_7d"),
            F.avg("target_units").over(by_day.rowsBetween(-28, -1)).alias("units_avg_28d"),
            F.dayofweek("sale_date").alias("day_of_week"),
            F.month("sale_date").alias("month"),
            F.lag("target_units", 28).over(by_day).alias("units_lag_28d"),
        )
        .filter(F.col("units_lag_28d").isNotNull())
        .drop("units_lag_28d")
    )
    if forecast_date is not None:
        return features.filter(F.col("target_date") == F.lit(forecast_date)).drop("target_units")
    return features


def main():
    spark = (
        SparkSession.builder.appName("SmartSales Gold")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        accepted = (
            spark.read.format("delta").load(SILVER)
            .filter(F.col("quality_status") == "accepted")
            .select(
                F.to_date("invoice_date").alias("sale_date"),
                "stock_code", "country", "source", "transaction_type", "quantity", "unit_price",
            )
            .persist(StorageLevel.DISK_ONLY)
        )
        build_sales_cube(accepted).write.format("delta").mode("overwrite").save(SALES_CUBE)
        build_demand_features(accepted).write.format("delta").mode("overwrite").save(DEMAND_FEATURES)

        cube = spark.read.format("delta").load(SALES_CUBE)
        print("GOLD sales_cube — totaux par source et total consolidé", flush=True)
        (
            cube.filter(F.col("grouping_id").isin(14, 15))
            .orderBy("grouping_id", "source")
            .select(
                F.coalesce("source", F.lit("total")).alias("source"),
                "transaction_lines", "units_sold", "units_returned", "net_sales_gbp",
            )
            .show(truncate=False)
        )
        features = spark.read.format("delta").load(DEMAND_FEATURES)
        print(f"GOLD demand_features — {features.count()} lignes", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
