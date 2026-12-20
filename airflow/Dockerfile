FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu AS spark
FROM apache/airflow:3.1.8-python3.11

USER root
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
RUN python -m venv /opt/smartsales-spark-venv \
    && /opt/smartsales-spark-venv/bin/python -m pip install --no-cache-dir great-expectations==1.5.11

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=/opt/smartsales-spark-venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/smartsales-spark-venv/bin/python \
    GX_ANALYTICS_ENABLED=False

USER airflow
RUN /opt/spark/bin/spark-submit --version \
    && /opt/smartsales-spark-venv/bin/python -c 'import great_expectations' \
    && python -c 'from airflow.sdk import DAG; from airflow.providers.standard.operators.bash import BashOperator'
