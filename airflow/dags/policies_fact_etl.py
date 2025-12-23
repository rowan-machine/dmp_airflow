from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

from src.db_bootstrap import ensure_fact_policies_table
from src.extract import extract
from src.transform.bronze import bronze
from src.transform.silver import silver_policies
from src.transform.gold import gold_dedup
from src.expectations import validate_policies_dataframe

from validate import (
    validate_dataset_count,
    YamlExpectedCountProvider,
)

from src.load import build_policy_rows, load_policies_postgres
from src.db import get_warehouse_conn
from src.atlas import AtlasClient
from src.atlas_payloads import build_policies_table_payload
from src.sla import sla_miss_callback


# =============================================================================
# Task functions
# =============================================================================

def extract_task():
    return extract(
        source_type="json",
        path="/opt/airflow/data/raw/policies.json",
    )


def bronze_task(ti):
    return bronze(ti.xcom_pull(task_ids="extract"))


def silver_task(ti):
    return silver_policies(ti.xcom_pull(task_ids="bronze"))


def gold_fact_task(ti):
    df = ti.xcom_pull(task_ids="silver")
    return gold_dedup(df, dedupe_keys=["policy_id"])


def expectations_task(ti):
    df = ti.xcom_pull(task_ids="gold_fact")
    validate_policies_dataframe(df, fail_on_warning=False)


def validate_task(ti):
    df = ti.xcom_pull(task_ids="gold_fact")

    provider = YamlExpectedCountProvider(
        "/opt/airflow/config/validation.yml"
    )

    validate_dataset_count(
        dataset="policies",
        actual_count=len(df),
        provider=provider,
    )


def bootstrap_task():
    conn = get_warehouse_conn()
    ensure_fact_policies_table(conn)
    conn.close()


def load_task(ti):
    df = ti.xcom_pull(task_ids="gold_fact")
    rows = build_policy_rows(df)

    conn = get_warehouse_conn()
    load_policies_postgres(rows, conn)
    conn.close()


def publish_atlas_metadata():
    AtlasClient(
        base_url="http://atlas:21000",
        enabled=False,
    ).publish(build_policies_table_payload())


# =============================================================================
# DAG definition
# =============================================================================

with DAG(
    dag_id="policies_fact_etl",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    sla_miss_callback=sla_miss_callback,
    default_args={
        "owner": "data_eng",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["policies", "fact", "medallion"],
) as dag:

    extract_op = PythonOperator(
        task_id="extract",
        python_callable=extract_task,
    )

    bronze_op = PythonOperator(
        task_id="bronze",
        python_callable=bronze_task,
    )

    silver_op = PythonOperator(
        task_id="silver",
        python_callable=silver_task,
    )

    gold_fact_op = PythonOperator(
        task_id="gold_fact",
        python_callable=gold_fact_task,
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
        task_id="bootstrap",
        python_callable=bootstrap_task,
    )

    load_op = PythonOperator(
        task_id="load",
        python_callable=load_task,
    )

    atlas_op = PythonOperator(
        task_id="atlas",
        python_callable=publish_atlas_metadata,
    )

    (
        extract_op
        >> bronze_op
        >> silver_op
        >> gold_fact_op
        >> expectations_op      # 🧪 row/column DQ
        >> validate_op          # 📊 dataset contract
        >> bootstrap_op
        >> load_op
        >> atlas_op
    )
