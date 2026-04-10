import sys
sys.path.append("/home/ctech/c_bot/crypto_technical_analysis_pipeline/src")

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime
from pipelines.bronze.main import run_bronze_pipeline

def run_bronze_pipeline_task():
    run_bronze_pipeline()

default_args = {
    "owner": "ctech",
    "start_date": datetime(2026, 2, 2),
}

with DAG(
    dag_id="bronze_pipeline_dag",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
) as dag:

    start = EmptyOperator(task_id="start")

    bronze_task = PythonOperator(
        task_id="run_bronze_pipeline",
        python_callable=run_bronze_pipeline_task,
    )

    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver_dag",
        trigger_dag_id="silver_pipeline_dag",
        wait_for_completion=False,  
    )

    end = EmptyOperator(task_id="end")

    start >> bronze_task >> trigger_silver >> end