import os
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.ml import PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import SparkSession, functions as F

from gold import DEMAND_FEATURES, GOLD, SILVER, build_demand_features


FEATURE_COLUMNS = [
    "units_lag_1d",
    "units_lag_7d",
    "units_avg_7d",
    "units_avg_28d",
    "day_of_week",
    "month",
]
TEST_DAYS = 28
METRICS = str(GOLD / "demand_metrics")
FORECAST = str(GOLD / "demand_forecast")


@contextmanager
def tracking_run():
    if not os.environ.get("MLFLOW_TRACKING_URI"):
        yield None
        return

    import mlflow

    mlflow.set_experiment("SmartSales - Prévision des ventes")
    with mlflow.start_run(run_name="Random Forest") as run:
        print(f"SMARTSALES MLFLOW - run {run.info.run_id}", flush=True)
        yield mlflow


def log_models(tracking, assembler, evaluation_model, forecast_model):
    with TemporaryDirectory(prefix="smartsales-models-") as directory:
        for name, model in (("evaluation", evaluation_model), ("forecast", forecast_model)):
            path = Path(directory) / name
            PipelineModel(stages=[assembler, model]).save(path.as_uri())
            tracking.log_artifacts(str(path), artifact_path=f"models/{name}")


def predict(model, features):
    return model.transform(features).select(
        "*",
        F.greatest(F.col("prediction"), F.lit(0.0)).alias("model_units"),
        F.col("units_avg_7d").alias("baseline_units"),
    )


def evaluate(predictions):
    model_error = F.col("model_units") - F.col("target_units")
    baseline_error = F.col("baseline_units") - F.col("target_units")
    return predictions.agg(
        F.count("*").alias("test_rows"),
        F.min("target_date").alias("test_start"),
        F.max("target_date").alias("test_end"),
        F.avg(F.abs(model_error)).alias("model_mae"),
        F.sqrt(F.avg(model_error * model_error)).alias("model_rmse"),
        F.avg(F.abs(baseline_error)).alias("baseline_mae"),
        F.sqrt(F.avg(baseline_error * baseline_error)).alias("baseline_rmse"),
    )


def train_forecast(spark, tracking):
    history = spark.read.format("delta").load(DEMAND_FEATURES)
    dates = history.agg(
        F.min("target_date").alias("first_date"),
        F.max("target_date").alias("last_date"),
    ).first()
    if dates.last_date is None or (dates.last_date - dates.first_date).days < TEST_DAYS:
        raise ValueError(f"Le jeu Gold doit couvrir plus de {TEST_DAYS} jours pour entraîner et tester le modèle.")

    test_start = dates.last_date - timedelta(days=TEST_DAYS - 1)
    evaluation_train_end = test_start - timedelta(days=1)
    forecast_date = dates.last_date + timedelta(days=1)
    assembler = VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features")
    dataset = assembler.transform(history).select("target_date", "target_units", "units_avg_7d", "features")
    train = dataset.filter(F.col("target_date") < F.lit(test_start))
    test = dataset.filter(F.col("target_date") >= F.lit(test_start))
    regressor = RandomForestRegressor(labelCol="target_units", numTrees=16, maxDepth=6, seed=42)
    if tracking is not None:
        tracking.log_params({
            "model": "RandomForestRegressor",
            "num_trees": regressor.getNumTrees(),
            "max_depth": regressor.getMaxDepth(),
            "seed": regressor.getSeed(),
            "features": ", ".join(FEATURE_COLUMNS),
            "baseline": "moving_average_7_days",
            "test_start": test_start.isoformat(),
            "test_end": dates.last_date.isoformat(),
            "evaluation_train_end": evaluation_train_end.isoformat(),
            "forecast_train_end": dates.last_date.isoformat(),
            "forecast_date": forecast_date.isoformat(),
        })

    evaluation_model = regressor.fit(train)
    metrics = evaluate(predict(evaluation_model, test)).withColumn(
        "evaluation_train_end", F.lit(evaluation_train_end)
    ).cache()

    # Refit avec tout l'historique pour prévoir la journée suivante.
    forecast_model = regressor.fit(dataset)
    accepted_sales = (
        spark.read.format("delta").load(SILVER)
        .filter(F.col("quality_status") == "accepted")
        .select(F.to_date("invoice_date").alias("sale_date"), "stock_code", "source", "transaction_type", "quantity")
    )
    tomorrow = assembler.transform(build_demand_features(accepted_sales, forecast_date))
    forecast = predict(forecast_model, tomorrow).select(
        "target_date", "stock_code", "model_units", "baseline_units",
    )
    forecast.write.format("delta").mode("overwrite").save(FORECAST)
    metrics.write.format("delta").mode("overwrite").save(METRICS)

    if tracking is not None:
        result = metrics.first()
        tracking.log_metrics({
            name: result[name] for name in ("model_mae", "model_rmse", "baseline_mae", "baseline_rmse", "test_rows")
        })
        log_models(tracking, assembler, evaluation_model, forecast_model)

    print("SMARTSALES ML - Évaluation sur les 28 derniers jours", flush=True)
    metrics.show(vertical=True, truncate=False)
    print(f"SMARTSALES ML - Exemples de prévisions pour le {forecast_date}", flush=True)
    spark.read.format("delta").load(FORECAST).orderBy(F.desc("model_units"), "stock_code").show(10)


def main():
    with tracking_run() as tracking:
        spark = (
            SparkSession.builder.appName("SmartSales Demand Forecast")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        try:
            train_forecast(spark, tracking)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
