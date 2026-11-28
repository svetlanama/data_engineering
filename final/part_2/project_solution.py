import os
from datetime import datetime

from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

MY_NAME = "svitlana_moiseyenko"
DAGS_DIR = os.path.dirname(os.path.abspath(__file__))
STAGES = ["landing_to_bronze", "bronze_to_silver", "silver_to_gold"]

with DAG(
    dag_id=f"{MY_NAME}_fp_datalake",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=[MY_NAME],
) as dag:
    # Етап 4: послідовний запуск трьох Spark job
    chain(
        *[
            SparkSubmitOperator(
                task_id=stage,
                application=os.path.join(DAGS_DIR, f"{stage}.py"),
                conn_id="spark_default",
            )
            for stage in STAGES
        ]
    )
