from __future__ import annotations

import json
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

SNOWFLAKE_CONN_ID = "snowflake_default"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

SF_DATABASE = "USER_DB_LAB1_7"
SF_SCHEMA = "LAB1_7_WEATHER_SCHEMA"
SF_WAREHOUSE = "WH_LAB1_7"

# Keep schema minimal to match your existing WEATHER_HISTORY
CREATE_HISTORY_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS WEATHER_HISTORY (
  LOCATION_NAME   STRING NOT NULL,
  LATITUDE        FLOAT  NOT NULL,
  LONGITUDE       FLOAT  NOT NULL,
  DATE            DATE   NOT NULL,
  TEMP_MAX        FLOAT,
  TEMP_MIN        FLOAT,
  PRECIPITATION   FLOAT,
  WEATHER_CODE    NUMBER,
  CONSTRAINT PK_WEATHER_HISTORY PRIMARY KEY (LOCATION_NAME, DATE)
);
"""

CREATE_TMP_SQL = """
CREATE OR REPLACE TEMP TABLE TMP_WEATHER_HISTORY (
  LOCATION_NAME STRING,
  LATITUDE FLOAT,
  LONGITUDE FLOAT,
  DATE DATE,
  TEMP_MAX FLOAT,
  TEMP_MIN FLOAT,
  PRECIPITATION FLOAT,
  WEATHER_CODE NUMBER
);
"""

#  MERGE_SQL
MERGE_SQL = """
MERGE INTO WEATHER_HISTORY t
USING TMP_WEATHER_HISTORY s
  ON t.LOCATION_NAME = s.LOCATION_NAME AND t.DATE = s.DATE
WHEN MATCHED THEN UPDATE SET
  t.LATITUDE = s.LATITUDE,
  t.LONGITUDE = s.LONGITUDE,
  t.TEMP_MAX = s.TEMP_MAX,
  t.TEMP_MIN = s.TEMP_MIN,
  t.PRECIPITATION = s.PRECIPITATION,
  t.WEATHER_CODE = s.WEATHER_CODE
WHEN NOT MATCHED THEN INSERT (
  LOCATION_NAME, LATITUDE, LONGITUDE, DATE, TEMP_MAX, TEMP_MIN, PRECIPITATION, WEATHER_CODE
) VALUES (
  s.LOCATION_NAME, s.LATITUDE, s.LONGITUDE, s.DATE, s.TEMP_MAX, s.TEMP_MIN, s.PRECIPITATION, s.WEATHER_CODE
);
"""

def fetch_past_weather_for_city(city: dict, past_days: int) -> pd.DataFrame:
    params = {
        "latitude": city["lat"],
        "longitude": city["lon"],
        "past_days": past_days,
        "forecast_days": 0,
        "daily": [
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_sum",
            "weather_code",
        ],
        "timezone": city.get("tz", "UTC"),
    }

    r = requests.get(OPEN_METEO_URL, params=params, timeout=60)
    r.raise_for_status()
    data = r.json()
    daily = data.get("daily", {})

    df = pd.DataFrame({
        "location_name": city["name"],
        "latitude": city["lat"],
        "longitude": city["lon"],
        "date": daily.get("time", []),
        "temp_max": daily.get("temperature_2m_max"),
        "temp_min": daily.get("temperature_2m_min"),
        "precipitation": daily.get("precipitation_sum"),
        "weather_code": daily.get("weather_code"),
    })

    df["date"] = pd.to_datetime(df["date"], format="%Y-%m-%d", errors="raise").dt.date
    return df

def etl_open_meteo_to_snowflake():
    locations = json.loads(Variable.get("weather_locations"))
    past_days = int(Variable.get("weather_past_days", default_var="60"))

    df = pd.concat(
        [fetch_past_weather_for_city(city, past_days=past_days) for city in locations],
        ignore_index=True,
    )

    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
    conn = hook.get_conn()
    cur = conn.cursor()

    try:
        cur.execute(f"USE WAREHOUSE {SF_WAREHOUSE}")
        cur.execute(f"USE DATABASE {SF_DATABASE}")
        cur.execute(f"USE SCHEMA {SF_SCHEMA}")

        cur.execute("BEGIN")
        cur.execute(CREATE_HISTORY_TABLE_SQL)
        cur.execute(CREATE_TMP_SQL)

        rows = list(df[[
            "location_name", "latitude", "longitude", "date",
            "temp_max", "temp_min", "precipitation", "weather_code"
        ]].itertuples(index=False, name=None))

        cur.executemany(
            """
            INSERT INTO TMP_WEATHER_HISTORY
              (LOCATION_NAME, LATITUDE, LONGITUDE, DATE, TEMP_MAX, TEMP_MIN, PRECIPITATION, WEATHER_CODE)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            rows,
        )

        cur.execute(MERGE_SQL)
        cur.execute("COMMIT")

    except Exception:
        cur.execute("ROLLBACK")
        raise

    finally:
        cur.close()
        conn.close()

with DAG(
    dag_id="open_meteo_etl_daily",
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["weather", "etl"],
) as dag:

    PythonOperator(
        task_id="fetch_and_merge_weather_history",
        python_callable=etl_open_meteo_to_snowflake,
    )