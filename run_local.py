from src.extract import extract

from src.transform.bronze import bronze
from src.transform.silver import silver_policies, silver_claims
from src.transform.gold import gold_dedup, gold_aggregate

from src.expectations import (
    validate_policies_dataframe,
    validate_claims_dataframe,
)

from src.load import (
    build_policy_rows,
    build_claim_rows,
    load_policies_sqlite,
    load_claims_sqlite,
)

import sqlite3


# =============================================================================
# POLICIES PIPELINE (FACT + AGGREGATE)
# =============================================================================

def run_policies_pipeline(conn):
    print("▶ Running POLICIES pipeline")

    # -------------------------
    # Extract
    # -------------------------
    raw = extract(
        source_type="json",
        path="data/raw/policies.json",
    )

    # -------------------------
    # Bronze
    # -------------------------
    df_bronze = bronze(raw)

    # -------------------------
    # Silver
    # -------------------------
    df_silver = silver_policies(df_bronze)

    # -------------------------
    # Gold FACT (row-level)
    # -------------------------
    df_fact = gold_dedup(
        df_silver,
        dedupe_keys=["policy_id"],
    )

    # -------------------------
    # Expectations (FACT only)
    # -------------------------
    validate_policies_dataframe(df_fact)

    # -------------------------
    # Load FACT table
    # -------------------------
    rows_fact = build_policy_rows(df_fact)

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS fact_policies (
            policy_id TEXT PRIMARY KEY,
            customer TEXT,
            line_of_business TEXT,
            effective_date TEXT,
            premium_usd REAL
        )
        """
    )

    load_policies_sqlite(rows_fact, conn)

    # -------------------------
    # Gold AGGREGATE (derived)
    # -------------------------
    df_agg = gold_aggregate(
        df_fact,
        group_by=["customer"],
        aggregations={"premium_usd": "sum"},
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_policies_by_customer (
            customer TEXT PRIMARY KEY,
            premium_usd REAL
        )
        """
    )

    conn.executemany(
        """
        INSERT OR REPLACE INTO gold_policies_by_customer
        VALUES (?, ?)
        """,
        df_agg.itertuples(index=False, name=None),
    )

    print("✔ POLICIES pipeline complete\n")


# =============================================================================
# CLAIMS PIPELINE (FACT + AGGREGATE)
# =============================================================================

def run_claims_pipeline(conn):
    print("▶ Running CLAIMS pipeline")

    # -------------------------
    # Extract
    # -------------------------
    raw = extract(
        source_type="json",
        path="data/raw/claims.json",
    )

    # -------------------------
    # Bronze
    # -------------------------
    df_bronze = bronze(raw)

    # -------------------------
    # Silver
    # -------------------------
    df_silver = silver_claims(df_bronze)

    # -------------------------
    # Gold FACT (row-level)
    # -------------------------
    df_fact = gold_dedup(
        df_silver,
        dedupe_keys=["claim_id"],
    )

    # -------------------------
    # Expectations (FACT only)
    # -------------------------
    validate_claims_dataframe(df_fact)

    # -------------------------
    # Load FACT table
    # -------------------------
    rows_fact = build_claim_rows(df_fact)

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS fact_claims (
            claim_id TEXT PRIMARY KEY,
            policy_id TEXT,
            claim_amount_usd REAL,
            status TEXT,
            claim_date TEXT
        )
        """
    )

    load_claims_sqlite(rows_fact, conn)

    # -------------------------
    # Gold AGGREGATE (derived)
    # -------------------------
    df_agg = (
        gold_aggregate(
            df_fact,
            group_by=["policy_id"],
            aggregations={
                "claim_amount_usd": "sum",
                "claim_id": "count",
            },
        )
        .rename(columns={"claim_id": "claim_count"})
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_claims_by_policy (
            policy_id TEXT PRIMARY KEY,
            claim_amount_usd REAL,
            claim_count INTEGER
        )
        """
    )

    conn.executemany(
        """
        INSERT OR REPLACE INTO gold_claims_by_policy
        VALUES (?, ?, ?)
        """,
        df_agg.itertuples(index=False, name=None),
    )

    print("✔ CLAIMS pipeline complete\n")


# =============================================================================
# Entry point
# =============================================================================

if __name__ == "__main__":
    conn = sqlite3.connect("warehouse.db")

    run_policies_pipeline(conn)
    run_claims_pipeline(conn)

    conn.close()

    print("✅ Local ETL + validation for POLICIES and CLAIMS complete")
