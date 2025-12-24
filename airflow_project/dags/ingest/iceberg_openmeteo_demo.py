from __future__ import annotations

from datetime import datetime
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.trino.operators.trino import TrinoOperator
from airflow.providers.trino.hooks.trino import TrinoHook


CATALOG = "iceberg"
SCHEMA = "demo"
TABLE = "weather_daily"


def fetch_and_insert_openmeteo():
    # São Paulo (exemplo)
    lat, lon = -23.55, -46.63

    # Open-Meteo: daily + timezone
    url = (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}"
        "&daily=temperature_2m_max,temperature_2m_min"
        "&timezone=America%2FSao_Paulo"
    )

    r = requests.get(url, timeout=30)
    r.raise_for_status()
    data = r.json()

    dates = data["daily"]["time"]
    tmax = data["daily"]["temperature_2m_max"]
    tmin = data["daily"]["temperature_2m_min"]

    # Monta um INSERT pequeno (bom pra demo)
    city = "sao_paulo"
    values = []
    for d, mx, mn in zip(dates, tmax, tmin):
        values.append(f"(DATE '{d}', {float(mx)}, {float(mn)}, '{city}')")

    sql = f"INSERT INTO {CATALOG}.{SCHEMA}.{TABLE} VALUES " + ", ".join(values)

    hook = TrinoHook(trino_conn_id="trino_default")
    conn = hook.get_conn()
    cur = conn.cursor()
    cur.execute(sql)
    cur.close()


with DAG(
    dag_id="iceberg_openmeteo_demo",
    start_date=datetime(2025, 12, 1),
    schedule="@daily",
    catchup=False,
    tags=["demo", "iceberg", "trino"],
) as dag:

    # opcional: schema com location (se quiser controlar a pasta no MinIO/S3)
    create_schema = TrinoOperator(
        task_id="create_schema",
        trino_conn_id="trino_default",
        sql=f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}",
    )

    create_table = TrinoOperator(
        task_id="create_table",
        trino_conn_id="trino_default",
        sql=f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.{TABLE} (
          dt DATE,
          temp_max DOUBLE,
          temp_min DOUBLE,
          city VARCHAR
        )
        WITH (
          format = 'PARQUET',
          partitioning = ARRAY['city']
        )
        """,
    )

    load_api = PythonOperator(
        task_id="fetch_and_insert_openmeteo",
        python_callable=fetch_and_insert_openmeteo,
    )

    validate = TrinoOperator(
        task_id="validate",
        trino_conn_id="trino_default",
        sql=f"SELECT city, count(*) AS n, min(dt) AS min_dt, max(dt) AS max_dt FROM {CATALOG}.{SCHEMA}.{TABLE} GROUP BY 1",
        handler=list,
    )

    create_schema >> create_table >> load_api >> validate
