from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from datetime import datetime
import json
import requests


DEFAULT_COUNTRIES_JSON = '["France", "Japan", "Brazil"]'
DEFAULT_TARGET = "USD"


with DAG(
    dag_id="currency_snowflake_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # manual run
    catchup=False,
    tags=["assignment"],
) as dag:

    @task
    def get_countries():
        countries_json = Variable.get("countries", default_var=DEFAULT_COUNTRIES_JSON)
        countries = json.loads(countries_json)
        if not isinstance(countries, list) or not countries:
            raise ValueError("Variable `countries` must be a non-empty JSON list.")
        return countries

    @task
    def get_target():
        target = Variable.get("target_currency", default_var=DEFAULT_TARGET)
        if not isinstance(target, str) or len(target) != 3:
            raise ValueError("Variable `target_currency` must be a 3-letter currency code, e.g., USD.")
        return target.upper()

    @task
    def get_country_currency(country: str):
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
            "rate": rates[target],
        }

    @task
    def print_result(result: dict):
        print(f'{result["country"]} | {result["currency"]} -> {result["target"]}: {result["rate"]}')

    # ---- DAG wiring ----
    countries = get_countries()
    target = get_target()

    country_currency = get_country_currency.expand(country=countries)

    # Fix: apply constant target with partial(), map only over data
    rates = get_exchange_rate.partial(target=target).expand(data=country_currency)

    print_result.expand(result=rates)