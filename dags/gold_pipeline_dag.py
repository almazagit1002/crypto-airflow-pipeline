import sys
sys.path.append("/home/ctech/c_bot/crypto_technical_analysis_pipeline/src")

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from datetime import datetime
from pipelines.gold.main import run_gold_pipeline

default_args = {
    "owner": "ctech",
    "start_date": datetime(2026, 2, 2),
}

def run_gold_task():
    run_gold_pipeline()

with DAG(
    dag_id="gold_pipeline_dag",
    default_args=default_args,
    schedule=None,   
    catchup=False,
) as dag:

    start = EmptyOperator(task_id="start")

    gold_task = PythonOperator(
        task_id="run_gold_pipeline",
        python_callable=run_gold_task,
    )

   

    end = EmptyOperator(task_id="end")

    start >> gold_task >> end