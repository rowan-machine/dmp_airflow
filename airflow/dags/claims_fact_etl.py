from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

from src.db_bootstrap import ensure_fact_claims_table
from src.extract import extract
from src.transform.bronze import bronze
from src.transform.silver import silver_claims
from src.transform.gold import gold_dedup
from src.expectations import validate_claims_dataframe
from validate import (
    validate_dataset_count,
    YamlExpectedCountProvider,
)
from src.load import build_claim_rows, load_claims_postgres
from src.db import get_warehouse_conn
from src.atlas import AtlasClient
from src.atlas_payloads import build_claims_table_payload
from src.sla import sla_miss_callback


# =============================================================================
# Task functions
# =============================================================================

def extract_task():
    return extract(
        source_type="json",
        path="/opt/airflow/data/raw/claims.json",
    )


def bronze_task(ti):
    raw = ti.xcom_pull(task_ids="extract")
    return bronze(raw)


def silver_task(ti):
    df_bronze = ti.xcom_pull(task_ids="bronze")
    return silver_claims(df_bronze)


def gold_fact_claims_task(ti):
    df_silver = ti.xcom_pull(task_ids="silver")

    return gold_dedup(
        df_silver,
        dedupe_keys=["claim_id"],
    )


def expectations_task(ti):
    df = ti.xcom_pull(task_ids="gold_fact_claims")
    validate_claims_dataframe(df, fail_on_warning=False)


def validate_task(ti):
    df = ti.xcom_pull(task_ids="gold_fact_claims")
    provider = YamlExpectedCountProvider("/opt/airflow/config/validation.yml")

    validate_dataset_count(
        dataset="claims",
        actual_count=len(df),
        provider=provider,
    )


def bootstrap_task():
    conn = get_warehouse_conn()
    ensure_fact_claims_table(conn)
    conn.close()


def load_task(ti):
    df = ti.xcom_pull(task_ids="gold_fact_claims")
    rows = build_claim_rows(df)

    conn = get_warehouse_conn()
    load_claims_postgres(rows, conn)
    conn.close()


def publish_atlas_metadata():
    client = AtlasClient(
        base_url="http://atlas:21000",
        enabled=False,
    )

    payload = build_claims_table_payload()
    client.publish(payload)


# =============================================================================
# DAG definition
# =============================================================================

with DAG(
    dag_id="claims_fact_etl",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    sla_miss_callback=sla_miss_callback,
    default_args={
        "owner": "data_eng",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["etl", "claims", "fact", "medallion"],
) as dag:

    extract_op = PythonOperator(task_id="extract", python_callable=extract_task)
    bronze_op = PythonOperator(task_id="bronze", python_callable=bronze_task)
    silver_op = PythonOperator(task_id="silver", python_callable=silver_task)
    gold_fact_op = PythonOperator(
        task_id="gold_fact_claims",
        python_callable=gold_fact_claims_task,
    )
    expectations_op = PythonOperator(
        task_id="expectations",
        python_callable=expectations_task,
    )
    validate_op = PythonOperator(
        task_id="validate",
        python_callable=validate_task,
        sla=timedelta(minutes=10),
    )
    bootstrap_op = PythonOperator(
        task_id="bootstrap_tables",
        python_callable=bootstrap_task,
    )
    load_op = PythonOperator(task_id="load", python_callable=load_task)
    atlas_op = PythonOperator(
        task_id="publish_atlas_metadata",
        python_callable=publish_atlas_metadata,
    )

    (
        extract_op
        >> bronze_op
        >> silver_op
        >> gold_fact_op
        >> expectations_op
        >> validate_op
        >> bootstrap_op
        >> load_op
        >> atlas_op
    )
