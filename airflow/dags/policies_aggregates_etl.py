from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import datetime, timedelta

import pandas as pd

from src.db import get_warehouse_conn
from src.db_bootstrap import ensure_gold_claims_by_policy_table
from src.transform.gold import gold_aggregate
from src.atlas import AtlasClient
from src.atlas_payloads import build_claims_aggregates_payload
from src.sla import sla_miss_callback


# =============================================================================
# Task functions
# =============================================================================

def bootstrap_task():
    """
    Ensure gold claims aggregate table exists.
    """
    conn = get_warehouse_conn()
    ensure_gold_claims_by_policy_table(conn)
    conn.close()


def load_fact_claims():
    """
    Load fact claims from warehouse.
    """
    conn = get_warehouse_conn()
    df = pd.read_sql("SELECT * FROM fact_claims", conn)
    conn.close()
    return df


def aggregate_claims_by_policy(ti):
    """
    Aggregate claims by policy.
    """
    df_fact = ti.xcom_pull(task_ids="load_fact_claims")

    df_gold = gold_aggregate(
        df_fact,
        group_by=["policy_id"],
        aggregations={
            "claim_amount": "sum",
            "claim_id": "count",
        },
    )

    return df_gold.rename(columns={"claim_id": "claim_count"})


def load_aggregates(ti):
    """
    Load gold aggregate table.
    """
    df = ti.xcom_pull(task_ids="aggregate_claims_by_policy")

    conn = get_warehouse_conn()
    df.to_sql(
        "gold_claims_by_policy",
        conn,
        if_exists="replace",
        index=False,
    )
    conn.close()


def publish_atlas_metadata():
    """
    Publish lineage metadata to Atlas.
    """
    AtlasClient(
        base_url="http://atlas:21000",
        enabled=False,
    ).publish(build_claims_aggregates_payload())


# =============================================================================
# DAG definition
# =============================================================================

with DAG(
    dag_id="claims_aggregates_etl",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    sla_miss_callback=sla_miss_callback,
    default_args={
        "owner": "data_eng",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["claims", "aggregates", "gold"],
) as dag:

    wait_for_fact = ExternalTaskSensor(
        task_id="wait_for_claims_fact",
        external_dag_id="claims_fact_etl",
        external_task_id="load",
        allowed_states=["success"],
        mode="reschedule",
        poke_interval=300,
        timeout=60 * 60,
    )

    bootstrap_op = PythonOperator(
        task_id="bootstrap_tables",
        python_callable=bootstrap_task,
    )

    load_fact_op = PythonOperator(
        task_id="load_fact_claims",
        python_callable=load_fact_claims,
    )

    aggregate_op = PythonOperator(
        task_id="aggregate_claims_by_policy",
        python_callable=aggregate_claims_by_policy,
    )

    load_op = PythonOperator(
        task_id="load_aggregates",
        python_callable=load_aggregates,
    )

    atlas_op = PythonOperator(
        task_id="publish_atlas_metadata",
        python_callable=publish_atlas_metadata,
    )

    (
        wait_for_fact
        >> bootstrap_op
        >> load_fact_op
        >> aggregate_op
        >> load_op
        >> atlas_op
    )
