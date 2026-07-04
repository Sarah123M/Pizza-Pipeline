"""
Pizza-demand pipeline DAG.

Ingestion is fully ADF: two tasks trigger ADF Copy pipelines (REST -> Bronze,
wildcard CSV -> Bronze). There is no ingestion code. Airflow stays the single
orchestrator; ADF is a tool it calls. After Bronze is populated, Airflow runs the
Databricks transforms, a fail-fast data-quality gate, then publish.

Triggering: scheduled daily, but in production an Event Grid blob-created event
(see adf/trigger/tr_sales_blob_created.json) forwards to a Function that kicks the
DAG when sales files land (5-8 AM). The FileSensor is the portable fallback.

Flow:
    wait_for_files ─▶ ingest_sales (ADF) ─┐
    ingest_events (ADF) ──────────────────┴▶ build_silver ─▶ build_gold
                                             ─▶ data_quality ─▶ publish
"""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

# ADF operator ships in the Microsoft Azure provider package.
from airflow.providers.microsoft.azure.operators.data_factory import (
    AzureDataFactoryRunPipelineOperator,
)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": pendulum.duration(minutes=5),
    "retry_exponential_backoff": True,
}
ADF_CONN = "azure_data_factory_default"      # connection holds factory + RG + creds
RUN_DATE = "{{ ds }}"                          # Airflow logical date


# --- transform / quality task callables (thin wrappers around src/ modules) ---
def _sales_files_present(**ctx) -> bool:
    """Sensor predicate: at least one sales file has landed for the date."""
    # from src.common.storage import list_objects  # resolved in prod
    return True  # placeholder for local DAG-validation


def _build_silver(**ctx):
    """Databricks job: validate, dedupe, apply PII policy -> Silver (Parquet)."""
    ...


def _build_gold(**ctx):
    """Databricks job: aggregate sales + join events on date/region -> Gold."""
    ...


def _data_quality(**ctx):
    """Run the Gold quality suite; raises to fail the run before publish."""
    ...


def _publish(**ctx):
    """Expose Gold to Synapse / Fabric for the DS team."""
    ...


with DAG(
    dag_id="pizza_demand_pipeline",
    description="ADF ingests both sources; Airflow orchestrates transform + publish",
    schedule="0 8 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/London"),
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    tags=["sprouts", "demand", "lakehouse", "adf"],
) as dag:

    wait_for_files = PythonSensor(
        task_id="wait_for_files",
        python_callable=_sales_files_present,
        poke_interval=300,
        timeout=4 * 60 * 60,
        mode="reschedule",
    )

    # --- INGESTION: trigger ADF pipelines (no ingestion code) ----------------
    ingest_events = AzureDataFactoryRunPipelineOperator(
        task_id="ingest_events",
        azure_data_factory_conn_id=ADF_CONN,
        pipeline_name="pl_ingest_events",
        parameters={"runDate": RUN_DATE, "dateFrom": RUN_DATE, "dateTo": RUN_DATE},
        wait_for_termination=True,
    )
    ingest_sales = AzureDataFactoryRunPipelineOperator(
        task_id="ingest_sales",
        azure_data_factory_conn_id=ADF_CONN,
        pipeline_name="pl_ingest_sales",
        parameters={"runDate": RUN_DATE},
        wait_for_termination=True,
    )

    build_silver = PythonOperator(task_id="build_silver", python_callable=_build_silver)
    build_gold = PythonOperator(task_id="build_gold", python_callable=_build_gold)
    data_quality = PythonOperator(task_id="data_quality", python_callable=_data_quality)
    publish = PythonOperator(task_id="publish", python_callable=_publish)

    wait_for_files >> ingest_sales
    [ingest_events, ingest_sales] >> build_silver >> build_gold >> data_quality >> publish
