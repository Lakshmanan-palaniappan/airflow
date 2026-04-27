from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
import random
import os

default_args = {
    "owner": "lakshmanan",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def extract_data(ti=None):
    data = [{"id": i, "value": random.randint(1, 100)} for i in range(10)]
    ti.xcom_push(key="raw_data", value=data)


def transform_data(ti=None):
    data = ti.xcom_pull(key="raw_data", task_ids="extract_task")
    transformed = [{"id": x["id"], "double": x["value"] * 2} for x in data]
    ti.xcom_push(key="transformed_data", value=transformed)


def load_data(ti=None):
    data = ti.xcom_pull(key="transformed_data", task_ids="transform_task")
    path = os.path.expanduser("~/Diggibyte_Folder/Airflow/output.json")
    with open(path, "w") as f:
        json.dump(data, f)


with DAG(
    dag_id="advanced_etl_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args
) as dag:

    t1 = PythonOperator(
        task_id="extract_task",
        python_callable=extract_data
    )

    t2 = PythonOperator(
        task_id="transform_task",
        python_callable=transform_data
    )

    t3 = PythonOperator(
        task_id="load_task",
        python_callable=load_data
    )

    t1 >> t2 >> t3
