import os

from sqlalchemy.engine import URL


SQLALCHEMY_DATABASE_URI = URL.create(
    "postgresql+psycopg2",
    username="smartsales",
    password=os.environ["SMARTSALES_BI_DB_PASSWORD"],
    host="bi-postgres",
    database="superset",
).render_as_string(hide_password=False)
