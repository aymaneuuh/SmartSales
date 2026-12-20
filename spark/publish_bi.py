import os
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F

from gold import GOLD, SALES_CUBE, SILVER


JDBC_URL = "jdbc:postgresql://bi-postgres:5432/smartsales"
GOLD_SOURCES = {
    "sales_daily": SALES_CUBE,
    "demand_forecast": str(GOLD / "demand_forecast"),
    "demand_metrics": str(GOLD / "demand_metrics"),
}
FORECAST_VIEW_SQL = """
CREATE OR REPLACE VIEW analytics.sales_forecast AS
SELECT f.target_date, f.stock_code, f.model_units,
       COALESCE(p.product_name, 'Produit sans nom') AS product_name,
       COALESCE(p.product_name, 'Produit sans nom') || ' · ' || f.stock_code AS product_label
FROM analytics.demand_forecast AS f
LEFT JOIN analytics.product_catalog AS p USING (stock_code)
"""


def product_catalog(spark):
    return (
        spark.read.format("delta").load(SILVER)
        .filter(
            (F.col("quality_status") == "accepted")
            & (F.col("transaction_type") == "sale")
            & (F.trim(F.col("description")) != "")
        )
        .groupBy("stock_code")
        .agg(F.max(F.struct("invoice_date", F.trim(F.col("description")).alias("description"))).alias("latest"))
        .select("stock_code", F.initcap("latest.description").alias("product_name"))
    )


def publish(spark):
    jdbc_options = {
        "user": "smartsales",
        "password": os.environ["SMARTSALES_BI_DB_PASSWORD"],
    }
    jvm = spark.sparkContext._jvm
    properties = jvm.java.util.Properties()
    for key, value in jdbc_options.items():
        properties.setProperty(key, value)

    connection = jvm.org.postgresql.Driver().connect(JDBC_URL, properties)
    connection.setAutoCommit(False)
    statement = connection.createStatement()
    suffix = uuid4().hex[:12]
    stages = {name: f"bi_staging.{name}_{suffix}" for name in (*GOLD_SOURCES, "product_catalog")}
    row_counts = {}
    try:
        statement.execute("SELECT pg_advisory_xact_lock(321917)")
        for name, stage in stages.items():
            frame = (
                product_catalog(spark) if name == "product_catalog"
                else spark.read.format("delta").load(GOLD_SOURCES[name])
            )
            if name == "sales_daily":
                frame = frame.filter(F.col("grouping_id") == 1).drop("grouping_id", "source")
            frame.coalesce(2).write.jdbc(
                JDBC_URL, stage, properties={**jdbc_options, "driver": "org.postgresql.Driver", "batchsize": "5000"},
            )

        for name, stage in stages.items():
            target = f"analytics.{name}"
            statement.executeUpdate(f"CREATE TABLE IF NOT EXISTS {target} (LIKE {stage})")
            statement.executeUpdate(f"DELETE FROM {target}")
            row_counts[name] = statement.executeUpdate(f"INSERT INTO {target} SELECT * FROM {stage}")
            statement.executeUpdate(f"DROP TABLE {stage}")
        statement.execute(FORECAST_VIEW_SQL)
        connection.commit()
    except Exception:
        connection.rollback()
        try:
            for stage in stages.values():
                statement.executeUpdate(f"DROP TABLE IF EXISTS {stage}")
            connection.commit()
        except Exception as cleanup_error:
            print(f"Staging cleanup failed: {cleanup_error}", flush=True)
        raise
    finally:
        statement.close()
        connection.close()

    for name, count in row_counts.items():
        print(f"SMARTSALES BI - analytics.{name}: {count} lignes publiées", flush=True)


def main():
    spark = SparkSession.builder.appName("SmartSales BI Export").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        publish(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
