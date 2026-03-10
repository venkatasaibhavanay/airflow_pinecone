from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import json
import requests


# ----- Configuration -----
DEFAULT_COUNTRIES_JSON = '["France", "Japan", "Brazil"]'
DEFAULT_TARGET = "USD"

SNOWFLAKE_CONN_ID = "snowflake_conn"  # Airflow Admin -> Connections
TARGET_TABLE = "RAW.COUNTRY_CURRENCY_RATES"  # CHANGE if your assignment requires a different table


with DAG(
    dag_id="currency_snowflake_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # manual trigger
    catchup=False,
    tags=["assignment"],
) as dag:

    @task
    def get_countries():
        """
        Airflow Variable `countries` should be a JSON list, e.g.:
        ["France","Japan","Brazil"]
        """
        countries_json = Variable.get("countries", default_var=DEFAULT_COUNTRIES_JSON)
        countries = json.loads(countries_json)
        if not isinstance(countries, list) or not countries:
            raise ValueError("Variable `countries` must be a non-empty JSON list.")
        return countries

    @task
    def get_target():
        """
        Airflow Variable `target_currency` should be a 3-letter code, e.g. USD.
        """
        target = Variable.get("target_currency", default_var=DEFAULT_TARGET)
        if not isinstance(target, str) or len(target.strip()) != 3:
            raise ValueError("Variable `target_currency` must be a 3-letter currency code like USD.")
        return target.strip().upper()

    @task
    def get_country_currency(country: str):
        """
        Uses restcountries.com to fetch the primary currency code for a country.
        """
        resp = requests.get(f"https://restcountries.com/v3.1/name/{country}", timeout=30)
        resp.raise_for_status()
        data = resp.json()[0]

        currencies = data.get("currencies")
        if not currencies or not isinstance(currencies, dict):
            raise ValueError(f"No currencies found for country={country}. API response: {data}")

        currency = list(currencies.keys())[0]
        return {"country": country, "currency": currency}

    @task
    def get_exchange_rate(data: dict, target: str):
        """
        Uses open.er-api.com (no API key required) to get rates for the base currency.
        """
        base = data["currency"]

        r = requests.get(f"https://open.er-api.com/v6/latest/{base}", timeout=30)
        r.raise_for_status()
        payload = r.json()

        rates = payload.get("rates", {})
        if not isinstance(rates, dict) or target not in rates:
            raise ValueError(f"No rate for {base}->{target}. API response: {payload}")

        return {
            "country": data["country"],
            "currency": base,
            "target": target,
            "rate": float(rates[target]),
        }

    @task
    def print_result(result: dict):
        """
        Prints the final per-country rate to logs (useful for screenshots).
        """
        print(f'{result["country"]} | {result["currency"]} -> {result["target"]}: {result["rate"]}')

    @task
    def full_refresh_to_snowflake(rows: list[dict]):
        """
        Full refresh using SQL transaction + SWAP for atomic replacement.

        Steps:
        - BEGIN
        - Create/replace NEW table
        - Insert all rows into NEW
        - Ensure target exists
        - SWAP target with NEW (atomic)
        - COMMIT
        - On error: ROLLBACK
        """
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        new_table = f"{TARGET_TABLE}__NEW"

        try:
            cur.execute("BEGIN;")

            # Build fresh snapshot in NEW table
            cur.execute(f"""
                CREATE OR REPLACE TABLE {new_table} (
                    COUNTRY STRING,
                    CURRENCY STRING,
                    TARGET STRING,
                    RATE FLOAT,
                    LOADED_AT TIMESTAMP_NTZ
                );
            """)

            insert_sql = f"""
                INSERT INTO {new_table} (COUNTRY, CURRENCY, TARGET, RATE, LOADED_AT)
                VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP());
            """
            for r in rows:
                cur.execute(insert_sql, (r["country"], r["currency"], r["target"], r["rate"]))

            # Ensure target exists (first run)
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
                    COUNTRY STRING,
                    CURRENCY STRING,
                    TARGET STRING,
                    RATE FLOAT,
                    LOADED_AT TIMESTAMP_NTZ
                );
            """)

            # Atomic full refresh
            cur.execute(f"ALTER TABLE {TARGET_TABLE} SWAP WITH {new_table};")

            cur.execute("COMMIT;")
            print(f"Full refresh complete. Rows loaded: {len(rows)} into {TARGET_TABLE}")

        except Exception:
            cur.execute("ROLLBACK;")
            raise
        finally:
            cur.close()
            conn.close()

    # --------- DAG wiring / dependencies ---------
    countries = get_countries()
    target = get_target()

    country_currency = get_country_currency.expand(country=countries)

    # Apply constant target to all mapped tasks correctly
    rates = get_exchange_rate.partial(target=target).expand(data=country_currency)

    # Print each mapped result (for UI log screenshots)
    print_result.expand(result=rates)

    # Full refresh once with the list of mapped results
    full_refresh_to_snowflake(rates)