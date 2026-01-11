from airflow import DAG
from airflow.decorators import task
from datetime import datetime, timedelta
import requests
import pandas as pd

with DAG(
    dag_id="currency_rate_pipeline",
    description="Fetch daily USD->EUR rate and store locally",
    start_date=datetime.now() - timedelta(days=1),
    schedule="@daily",
    catchup=False,
    tags=["demo", "finance"],
) as dag:

    @task
    def extract_rates():
        url = "https://api.exchangerate.host/latest?base=USD"
        response = requests.get(url)
        data = response.json()
        return data

    @task
    def transform_rates(raw):
        eur_rate = raw["rates"]["EUR"]
        return {"USD_to_EUR": eur_rate}

    @task
    def save_rates(record):
        df = pd.DataFrame([record])
        df.to_csv("/opt/airflow/data/usd_eur_rate.csv", index=False)

    raw = extract_rates()
    processed = transform_rates(raw)
    save_rates(processed)
