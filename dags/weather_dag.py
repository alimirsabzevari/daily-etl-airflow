import sys
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

path = "/home/alireza/my_stuff/de-projects/Daily-ETL-Pipeline-with-Airflow"
sys.path.append(path)
import extract
import load

with DAG(
    dag_id = "weather_daily",
    start_date = datetime(2026, 12, 9),
    schedule = "0 6 * * *",
    catchup = True,
    tags = ["weather"],
    description="Weather daily pipeline",
) as dag:
    extract_task = PythonOperator(
        task_id = "extract",
        python_callable = extract.run_extract,
        op_kwargs={"target_date": "{{ ds }}"},
    )
    load_task = PythonOperator(
        task_id = "load",
        python_callable = load.run_load,
        op_kwargs={"target_date": "{{ ds }}"},
    )
    refresh_task = PythonOperator(
        task_id = "refresh",
        python_callable = load.run_refresh,
    )
    extract_task >> load_task >> refresh_task