from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

from day28_common import call_step, changed

with DAG(
    dag_id="docs_pipeline",
    description="tài liệu JSON -> bronze -> silver -> contract -> embed (LiteLLM embed) -> Qdrant docs",
    schedule="*/10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=20), "owner": "data"},
    tags=["day28"],
) as dag:
    docs_bronze = ShortCircuitOperator(task_id="docs_bronze", python_callable=changed,
                                       op_kwargs={"step": "docs_bronze"}, ignore_downstream_trigger_rules=True)
    docs_silver = PythonOperator(task_id="docs_silver", python_callable=call_step,
                                 op_kwargs={"step": "docs_silver"})
    docs_contract = PythonOperator(task_id="docs_contract", python_callable=call_step,
                                   op_kwargs={"step": "docs_contract"})
    docs_embed = PythonOperator(task_id="docs_embed", python_callable=call_step,
                                op_kwargs={"step": "docs_embed"})

    docs_bronze >> docs_silver >> docs_contract >> docs_embed
