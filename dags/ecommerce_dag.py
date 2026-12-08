"""
Airflow DAG for the E-Commerce Sales Pipeline.
Place this file in your Airflow `dags/` folder.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
import sys
import os

# Make pipeline importable
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from data_pipeline import (  # noqa: E402
    DatabaseManager, ETLPipeline, DataQuality, Analytics,
)

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="ecommerce_sales_pipeline",
    description="End-to-end ETL + DQ pipeline for e-commerce sales",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["etl", "ecommerce", "example"],
) as dag:

    start = EmptyOperator(task_id="start")

    def _create_schema():
        DatabaseManager().create_schema()

    def _run_etl():
        db = DatabaseManager()
        ETLPipeline(db).run()

    def _run_dq():
        dq = DataQuality(DatabaseManager())
        results = dq.run_all()
        assert all(r["status"] == "PASS" for r in results), "DQ failure"

    def _run_analytics():
        Analytics(DatabaseManager()).top_categories()

    create_schema = PythonOperator(task_id="create_schema", python_callable=_create_schema)
    extract_transform_load = PythonOperator(task_id="etl", python_callable=_run_etl)
    data_quality = PythonOperator(task_id="data_quality", python_callable=_run_dq)
    analytics = PythonOperator(task_id="analytics", python_callable=_run_analytics)
    end = EmptyOperator(task_id="end")

    start >> create_schema >> extract_transform_load >> data_quality >> analytics >> end