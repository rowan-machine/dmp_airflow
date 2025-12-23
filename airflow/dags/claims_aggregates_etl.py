from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import datetime, timedelta

import pandas as pd

from src.db import get_warehouse_conn
from src.db_bootstrap import ensure_gold_policies_by_customer_table
from src.transform.gold import gold_aggregate
from src.atlas import AtlasClient
from src.atlas_payloads import build_policies_aggregates_payload
from src.sla import sla_miss_callback


# =============================================================================
# Task functions
# =============================================================================

def bootstrap_task():
    """
    Ensure gold aggregate table exists before load.
    """
    conn = get_warehouse_conn()
    ensure_gold_policies_by_customer_table(conn)
    conn.close()


def load_fact_policies():
    """
    Load fact policies from warehouse.
    """
    conn = get_warehouse_conn()
    df = pd.read_sql("SELECT * FROM fact_policies", conn)
    conn.close()
    return df


def aggregate_task(ti):
    """
    Aggregate policies by customer.
    """
    df = ti.xcom_pull(task_ids="load_fact")

    return gold_aggregate(
        df,
        group_by=["customer"],
        aggregations={"premium_usd": "sum"},
    )


def load_aggregate_task(ti):
    """
    Load gold aggregate table.
    """
    df = ti.xcom_pull(task_ids="aggregate")

    conn = get_warehouse_conn()
    df.to_sql(
        "gold_policies_by_customer",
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
    ).publish(build_policies_aggregates_payload())


# =============================================================================
# DAG definition
# =============================================================================

with DAG(
    dag_id="policies_aggregates_etl",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    sla_miss_callback=sla_miss_callback,
    default_args={
        "owner": "data_eng",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["policies", "aggregates", "gold"],
) as dag:

    wait_for_fact = ExternalTaskSensor(
        task_id="wait_for_fact_policies",
        external_dag_id="policies_fact_etl",
        external_task_id="load",
        mode="reschedule",
        poke_interval=300,
        timeout=60 * 60,
    )

    bootstrap_op = PythonOperator(
        task_id="bootstrap_tables",
        python_callable=bootstrap_task,
    )

    load_fact_op = PythonOperator(
        task_id="load_fact",
        python_callable=load_fact_policies,
    )

    aggregate_op = PythonOperator(
        task_id="aggregate",
        python_callable=aggregate_task,
    )

    load_op = PythonOperator(
        task_id="load",
        python_callable=load_aggregate_task,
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
