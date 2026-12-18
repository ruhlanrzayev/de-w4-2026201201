import datetime as dt
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

try:
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow import DAG
    from airflow.operators.python import PythonOperator

SID = int(os.environ.get("W4_SID", "2026201201"))


def run_extract(day):
    from extract import extract_day

    return extract_day(day)


def run_transform(day):
    from transform import transform_day

    return transform_day(day)


def run_load(day):
    from load import load_day

    return load_day(day)


default_args = {
    "owner": "ruhlan",
    "retries": 3,
    "retry_delay": dt.timedelta(seconds=15),
}

with DAG(
    dag_id=f"week4_{SID}",
    description="Etibarsiz API-den idempotent pipeline: extract, transform, load",
    start_date=dt.datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=2,
    default_args=default_args,
    tags=["week4"],
) as dag:
    # {{ ds }} her run ucun mentiqi tarixdir, bu sebebden eyni gun yeniden isledile biler
    extract = PythonOperator(task_id="extract", python_callable=run_extract, op_kwargs={"day": "{{ ds }}"})
    transform = PythonOperator(task_id="transform", python_callable=run_transform, op_kwargs={"day": "{{ ds }}"})
    load = PythonOperator(task_id="load", python_callable=run_load, op_kwargs={"day": "{{ ds }}"})

    extract >> transform >> load
