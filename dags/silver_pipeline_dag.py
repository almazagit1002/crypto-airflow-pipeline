import sys
sys.path.append("/home/ctech/c_bot/crypto_technical_analysis_pipeline/src")

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime
from pipelines.silver.main import run_silver_pipeline

default_args = {
    "owner": "ctech",
    "start_date": datetime(2026, 2, 2),
}

def run_silver_task():
    run_silver_pipeline()

with DAG(
    dag_id="silver_pipeline_dag",
    default_args=default_args,
    schedule=None,   
    catchup=False,
) as dag:

    start = EmptyOperator(task_id="start")

    silver_task = PythonOperator(
        task_id="run_silver_pipeline",
        python_callable=run_silver_task,
    )

    TriggerDagRunOperator(
    task_id="trigger_gold_dag",
    trigger_dag_id="gold_pipeline_dag",
    wait_for_completion=False,  
)

    end = EmptyOperator(task_id="end")

    start >> silver_task >> end