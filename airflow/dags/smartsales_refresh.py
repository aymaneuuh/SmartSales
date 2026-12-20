from datetime import datetime, timedelta, timezone
from shlex import join

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


DELTA = "io.delta:delta-spark_2.12:3.3.2"
KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10"
POSTGRESQL = "org.postgresql:postgresql:42.7.8"


def spark_task(task_id, script, *, packages=(), arguments=()):
    command = [
        "/opt/spark/bin/spark-submit",
        "--master", "local[2]",
        "--driver-memory", "1g",
        "--packages", ",".join((DELTA, *packages)),
        "--conf", "spark.jars.ivy=/data/.spark-ivy",
        "--conf", "spark.jars.repositories=https://repo.maven.apache.org/maven2",
        "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
        "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "--conf", "spark.sql.shuffle.partitions=4",
        "--conf", "spark.databricks.delta.snapshotPartitions=2",
        f"/project/{script}",
        *arguments,
    ]
    return BashOperator(task_id=task_id, bash_command=join(command), do_xcom_push=False, skip_on_exit_code=None)


with DAG(
    dag_id="smartsales_refresh",
    description="Actualiser les ventes SmartSales dans Superset",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=20),
    },
    tags=["smartsales"],
) as dag:
    bronze = spark_task("bronze", "bronze.py", packages=(KAFKA,), arguments=("load",))
    silver = spark_task("silver", "silver.py")
    gold = spark_task("gold", "gold.py")
    publish = spark_task("publier_postgresql", "publish_bi.py", packages=(POSTGRESQL,))

    bronze >> silver >> gold >> publish
