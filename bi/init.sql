\set ON_ERROR_STOP on
\getenv reader_password SMARTSALES_BI_READER_PASSWORD

CREATE ROLE smartsales_reader LOGIN PASSWORD :'reader_password';
CREATE SCHEMA analytics;
CREATE SCHEMA bi_staging;
GRANT CONNECT ON DATABASE smartsales TO smartsales_reader;
GRANT USAGE ON SCHEMA analytics TO smartsales_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT SELECT ON TABLES TO smartsales_reader;

CREATE DATABASE superset;
REVOKE CONNECT ON DATABASE superset FROM PUBLIC;
