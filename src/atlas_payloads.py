"""
Atlas payload builders for data lineage and governance.

These payloads describe:
- Databases
- Tables
- ETL processes
- Input / output lineage

They are intentionally static + declarative.
Runtime logic belongs in AtlasClient, not here.
"""

from typing import Dict, List


# =============================================================================
# Helpers
# =============================================================================

def hive_db_payload(db_name: str) -> Dict:
    return {
        "typeName": "hive_db",
        "attributes": {
            "qualifiedName": f"{db_name}@postgres",
            "name": db_name,
        },
    }


def hive_table_payload(
    *,
    db_name: str,
    table_name: str,
) -> Dict:
    return {
        "typeName": "hive_table",
        "attributes": {
            "qualifiedName": f"{db_name}.{table_name}@postgres",
            "name": table_name,
            "db": {
                "uniqueAttributes": {
                    "qualifiedName": f"{db_name}@postgres"
                }
            },
        },
    }


def process_payload(
    *,
    name: str,
    qualified_name: str,
    inputs: List[str],
    outputs: List[str],
) -> Dict:
    return {
        "typeName": "Process",
        "attributes": {
            "qualifiedName": qualified_name,
            "name": name,
            "inputs": [
                {"uniqueAttributes": {"qualifiedName": qn}}
                for qn in inputs
            ],
            "outputs": [
                {"uniqueAttributes": {"qualifiedName": qn}}
                for qn in outputs
            ],
        },
    }


# =============================================================================
# POLICIES — FACT TABLE
# =============================================================================

def build_policies_table_payload() -> Dict:
    db = "warehouse"

    return {
        "entities": [
            hive_db_payload(db),
            hive_table_payload(
                db_name=db,
                table_name="fact_policies",
            ),
            process_payload(
                name="policies_fact_etl",
                qualified_name="policies_fact_etl@airflow",
                inputs=[],  # raw JSON / upstream systems omitted for brevity
                outputs=[f"{db}.fact_policies@postgres"],
            ),
        ]
    }


# =============================================================================
# POLICIES — AGGREGATES
# =============================================================================

def build_policies_aggregates_payload() -> Dict:
    db = "warehouse"

    return {
        "entities": [
            hive_db_payload(db),
            hive_table_payload(
                db_name=db,
                table_name="gold_policies_by_customer",
            ),
            process_payload(
                name="policies_aggregates_etl",
                qualified_name="policies_aggregates_etl@airflow",
                inputs=[
                    f"{db}.fact_policies@postgres",
                ],
                outputs=[
                    f"{db}.gold_policies_by_customer@postgres",
                ],
            ),
        ]
    }


# =============================================================================
# CLAIMS — FACT TABLE
# =============================================================================

def build_claims_table_payload() -> Dict:
    db = "warehouse"

    return {
        "entities": [
            hive_db_payload(db),
            hive_table_payload(
                db_name=db,
                table_name="fact_claims",
            ),
            process_payload(
                name="claims_fact_etl",
                qualified_name="claims_fact_etl@airflow",
                inputs=[],
                outputs=[f"{db}.fact_claims@postgres"],
            ),
        ]
    }


# =============================================================================
# CLAIMS — AGGREGATES
# =============================================================================

def build_claims_aggregates_payload() -> Dict:
    db = "warehouse"

    return {
        "entities": [
            hive_db_payload(db),
            hive_table_payload(
                db_name=db,
                table_name="gold_claims_by_policy",
            ),
            process_payload(
                name="claims_aggregates_etl",
                qualified_name="claims_aggregates_etl@airflow",
                inputs=[
                    f"{db}.fact_claims@postgres",
                ],
                outputs=[
                    f"{db}.gold_claims_by_policy@postgres",
                ],
            ),
        ]
    }
