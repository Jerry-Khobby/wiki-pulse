#!/bin/sh
# Runs once, on the first start of an empty Postgres volume.
# Creates the Airflow and Metabase metadata databases named in .env.
set -eu

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<EOSQL
CREATE DATABASE "$AIRFLOW_DB";
CREATE DATABASE "$METABASE_DB";
EOSQL
