#!/usr/bin/env sh
set -e

echo "Init: creating databases (if needed)..."

# cria DB se não existir (createdb roda fora de transação)
if ! psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" \
  -tAc "SELECT 1 FROM pg_database WHERE datname='${AIRFLOW_DB}'" | grep -q 1; then
  createdb --username "$POSTGRES_USER" "${AIRFLOW_DB}"
fi

if ! psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" \
  -tAc "SELECT 1 FROM pg_database WHERE datname='${ICEBERG_DB}'" | grep -q 1; then
  createdb --username "$POSTGRES_USER" "${ICEBERG_DB}"
fi

echo "Init: granting privileges..."
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<-EOSQL
  GRANT ALL PRIVILEGES ON DATABASE "${AIRFLOW_DB}" TO "${POSTGRES_USER}";
  GRANT ALL PRIVILEGES ON DATABASE "${ICEBERG_DB}" TO "${POSTGRES_USER}";
EOSQL

echo "Init: creating Iceberg JDBC catalog tables (if needed)..."
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$ICEBERG_DB" <<-'EOSQL'
CREATE TABLE IF NOT EXISTS iceberg_tables (
  catalog_name               VARCHAR NOT NULL,
  table_namespace            VARCHAR NOT NULL,
  table_name                 VARCHAR NOT NULL,
  iceberg_type               VARCHAR NOT NULL DEFAULT 'TABLE',
  metadata_location          VARCHAR,
  previous_metadata_location VARCHAR,
  PRIMARY KEY (catalog_name, table_namespace, table_name)
);

CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
  catalog_name   VARCHAR NOT NULL,
  namespace      VARCHAR NOT NULL,
  property_key   VARCHAR NOT NULL,
  property_value VARCHAR,
  PRIMARY KEY (catalog_name, namespace, property_key)
);
EOSQL

echo "Init: done."
