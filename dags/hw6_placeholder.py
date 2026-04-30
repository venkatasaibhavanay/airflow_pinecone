from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.operators.python import get_current_context
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

from datetime import datetime, timedelta

import os
import requests
import pandas as pd


def return_snowflake_conn():
    # Match reference code pattern (SnowflakeHook -> cursor)
    # IMPORTANT: your Airflow UI connection id is snowflake_default
    hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
    conn = hook.get_conn()
    return conn.cursor()


def get_logical_date():
    context = get_current_context()
    return str(context["logical_date"])[:10]


def get_next_day(date_str):
    date_obj = datetime.strptime(date_str, "%Y-%m-%d")
    next_day = date_obj + timedelta(days=1)
    return next_day.strftime("%Y-%m-%d")


def get_past_weather(start_date, end_date, latitude, longitude):
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start_date,
        "end_date": end_date,
        "daily": [
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_sum",
            "weather_code",
        ],
        "timezone": "America/Los_Angeles",
    }

    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()

    df = pd.DataFrame({
        "date": data["daily"]["time"],
        "temp_max": data["daily"]["temperature_2m_max"],
        "temp_min": data["daily"]["temperature_2m_min"],
        "precipitation": data["daily"]["precipitation_sum"],
        "weather_code": data["daily"]["weather_code"],
    })

    df["date"] = pd.to_datetime(df["date"]).dt.date
    return df


def save_weather_data(city, latitude, longitude, start_date, end_date, file_path):
    df = get_past_weather(start_date, end_date, latitude, longitude)
    df["city"] = city
    df.to_csv(file_path, index=False)


def populate_table_via_stage(cur, database, schema, table, file_path):
    stage_name = f"TEMP_STAGE_{table}"
    file_name = os.path.basename(file_path)

    cur.execute(f"USE SCHEMA {database}.{schema}")
    cur.execute(f"CREATE TEMPORARY STAGE {stage_name}")
    cur.execute(f"PUT file://{file_path} @{stage_name}")

    copy_query = f"""
        COPY INTO {schema}.{table}
        FROM @{stage_name}/{file_name}
        FILE_FORMAT = (
            TYPE = 'CSV'
            FIELD_OPTIONALLY_ENCLOSED_BY = '"'
            SKIP_HEADER = 1
        )
    """
    cur.execute(copy_query)


@task
def extract(city, latitude, longitude):
    date_to_fetch = get_logical_date()
    next_day_of_date_to_fetch = get_next_day(date_to_fetch)

    print(f"========= Reading {date_to_fetch}'s data ===========")

    file_path = f"/tmp/{city}_{date_to_fetch}.csv"
    save_weather_data(city, latitude, longitude, date_to_fetch, next_day_of_date_to_fetch, file_path)

    return file_path


@task
def load(file_path, database, schema, target_table):
    date_to_fetch = get_logical_date()

    print(f"========= Updating {date_to_fetch}'s data ===========")
    cur = return_snowflake_conn()

    try:
        cur.execute("BEGIN;")

        # Create table if not exists (matches your weather schema)
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {database}.{schema}.{target_table} (
            date date, temp_max float, temp_min float, precipitation float, weather_code varchar, city varchar
        )""")

        # ✅ Incremental update logic (MATCHES reference style exactly)
        cur.execute(f"DELETE FROM {database}.{schema}.{target_table} WHERE date='{date_to_fetch}'")

        # Load the newly extracted daily file
        populate_table_via_stage(cur, database, schema, target_table, file_path)

        cur.execute("COMMIT;")
    except Exception as e:
        cur.execute("ROLLBACK;")
        print(e)
        raise e


with DAG(
    dag_id="weather_ETL_incremental",     # required: _incremental suffix
    start_date=datetime(2026, 2, 28),     # required: 2026-02-28
    catchup=False,                        # required: False
    tags=["ETL"],
    schedule="30 3 * * *",
    max_active_runs=1,
) as dag:
    # Airflow Variables
    LATITUDE = float(Variable.get("LATITUDE"))
    LONGITUDE = float(Variable.get("LONGITUDE"))

    CITY = "Giraffe_City"              # edit if you want
    database = "DB_USER_GIRAFFE"       # from your Snowflake connection extras
    schema = "RAW"                     # from your Snowflake connection extras
    target_table = "WEATHER_DAILY"     # edit if needed

    file_path = extract(CITY, LATITUDE, LONGITUDE)
    load(file_path, database, schema, target_table)