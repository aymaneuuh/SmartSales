FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root
RUN /usr/bin/python3 -m pip install --no-cache-dir --only-binary=:all: numpy==1.26.4 mlflow-skinny==3.5.1

ENV PYSPARK_PYTHON=/usr/bin/python3
ENV PYSPARK_DRIVER_PYTHON=/usr/bin/python3
USER spark

RUN set -eu; \
    set -- /opt/spark/python/lib/py4j-*.zip; \
    PYTHONPATH="/opt/spark/python/lib/pyspark.zip:$1" "$PYSPARK_DRIVER_PYTHON" \
        -c "import mlflow; from pyspark.ml.feature import VectorAssembler; from pyspark.ml.regression import RandomForestRegressor"
