FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-venv \
    && python3 -m venv /opt/smartsales-venv \
    && /opt/smartsales-venv/bin/pip install --no-cache-dir great-expectations==1.5.11 \
    && rm -rf /var/lib/apt/lists/*

ENV PYSPARK_PYTHON=/opt/smartsales-venv/bin/python
ENV PYSPARK_DRIVER_PYTHON=/opt/smartsales-venv/bin/python
ENV GX_ANALYTICS_ENABLED=False
USER spark
