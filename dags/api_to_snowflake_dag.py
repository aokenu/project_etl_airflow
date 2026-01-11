from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime


from etl_api_project.etl.extract import extract_transactions
from etl_api_project.etl.transform import transform_transactions
from etl_api_project.etl.load import load_to_snowflake
from etl_api_project.etl.config import API_URL



def extract_task(**context):
    transactions = extract_transactions(API_URL)
    context["ti"].xcom_push(key="raw_transactions", value=transactions)

def transform_task(**context):
    raw_transactions = context["ti"].xcom_pull(key="raw_transactions")
    df = transform_transactions(raw_transactions)
    context["ti"].xcom_push(key="transactions_df", value=df.to_json())

def load_task(**context):
    import pandas as pd
    transactions_json = context["ti"].xcom_pull(key="transactions_df")
    df = pd.read_json(transactions_json)
    load_to_snowflake(df, "TRANSACTIONS")

default_args = {
    "owner": "dataops",
    "retries": 1
}



# setting up the dag 

with DAG(
    dag_id="api_to_snowflake_etl",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False
) as dag:

    extract = PythonOperator(
        task_id="extract_api_data",
        python_callable=extract_task
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_task
    )

    load = PythonOperator(
        task_id="load_to_snowflake",
        python_callable=load_task
    )

    extract >> transform >> load