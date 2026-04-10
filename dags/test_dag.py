# ~/airflow/dags/test_dag.py
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from datetime import datetime

with DAG(
    dag_id="test_dag",
    start_date=datetime(2026, 2, 2),
    schedule="@daily",
    catchup=False
) as dag:
    EmptyOperator(task_id="start")