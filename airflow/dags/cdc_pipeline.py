from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

from day28_common import call_step, changed

with DAG(
    dag_id="cdc_pipeline",
    description="CDC -> bronze -> silver -> contract -> gold -> publish",
    schedule="* * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    dagrun_timeout=timedelta(minutes=10),
    default_args={"retries": 2, "retry_delay": timedelta(seconds=15), "owner": "data"},
    tags=["day28"],
) as dag:
    cdc_to_bronze = ShortCircuitOperator(task_id="cdc_to_bronze", python_callable=changed,
                                         op_kwargs={"step": "bronze"}, ignore_downstream_trigger_rules=True)
    bronze_to_silver = PythonOperator(task_id="bronze_to_silver", python_callable=call_step,
                                      op_kwargs={"step": "silver"})
    contract_check = PythonOperator(task_id="contract_check", python_callable=call_step,
                                    op_kwargs={"step": "contract"})
    silver_to_gold = PythonOperator(task_id="silver_to_gold", python_callable=call_step,
                                    op_kwargs={"step": "gold"})
    publish = PythonOperator(task_id="publish", python_callable=call_step, op_kwargs={"step": "publish"})

    cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish
