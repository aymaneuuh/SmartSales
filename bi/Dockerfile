FROM apache/superset:6.0.0

USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache --only-binary=:all: psycopg2-binary==2.9.11
USER superset
