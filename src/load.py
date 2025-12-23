from typing import List, Tuple

import pandas as pd


# -----------------------------
# Row construction (DB-agnostic)
# -----------------------------
def build_policy_rows(df: pd.DataFrame) -> List[Tuple]:
    """
    Convert a transformed policies DataFrame into
    a list of tuples ready for DB insertion.
    """
    # Ensure correct dtypes (defensive)
    if "effective_date" in df.columns:
        df["effective_date"] = pd.to_datetime(df["effective_date"]).dt.date

    rows = [
        (
            r.policy_id,
            r.customer,
            r.line_of_business,
            r.effective_date,
            r.premium_usd,
        )
        for r in df.itertuples(index=False)
    ]

    return rows

def build_claim_rows(df: pd.DataFrame) -> List[Tuple]:
    """
    Convert a transformed claims DataFrame into
    a list of tuples ready for DB insertion.
    """
    # Defensive dtype handling
    if "claim_date" in df.columns:
        df["claim_date"] = pd.to_datetime(df["claim_date"]).dt.date

    rows = [
        (
            r.claim_id,
            r.policy_id,
            r.claim_date,
            r.claim_amount_usd,
            r.status,
        )
        for r in df.itertuples(index=False)
    ]

    return rows


# --------------------------------
# Postgres loader (Airflow / prod)
# --------------------------------
def load_policies_postgres(rows: List[Tuple], conn) -> None:
    """
    Load policy rows into Postgres using psycopg2.
    """
    from psycopg2.extras import execute_values

    cur = conn.cursor()

    execute_values(
        cur,
        """
        INSERT INTO fact_policies (
            policy_id,
            customer,
            line_of_business,
            effective_date,
            premium_usd
        )
        VALUES %s
        ON CONFLICT (policy_id) DO UPDATE
        SET
            premium_usd = EXCLUDED.premium_usd,
            effective_date = EXCLUDED.effective_date
        """,
        rows,
    )

    conn.commit()
    cur.close()

def load_claims_postgres(rows: List[Tuple], conn) -> None:
    """
    Load claim rows into Postgres using psycopg2.
    """
    from psycopg2.extras import execute_values

    cur = conn.cursor()

    execute_values(
        cur,
        """
        INSERT INTO fact_claims (
            claim_id,
            policy_id,
            claim_date,
            claim_amount_usd,
            status
        )
        VALUES %s
        ON CONFLICT (claim_id) DO UPDATE
        SET
            policy_id = EXCLUDED.policy_id,
            claim_date = EXCLUDED.claim_date,
            claim_amount_usd = EXCLUDED.claim_amount_usd,
            status = EXCLUDED.status
        """,
        rows,
    )

    conn.commit()
    cur.close()


# ------------------------------
# SQLite loader (local dev/test)
# ------------------------------
def load_policies_sqlite(rows: List[Tuple], conn) -> None:
    """
    Load policy rows into SQLite for local development/testing.
    """
    cur = conn.cursor()

    cur.executemany(
        """
        INSERT OR REPLACE INTO fact_policies (
            policy_id,
            customer,
            line_of_business,
            effective_date,
            premium_usd
        )
        VALUES (?, ?, ?, ?, ?)
        """,
        rows,
    )

    conn.commit()
    cur.close()

def build_claim_rows(df: pd.DataFrame) -> List[Tuple]:
    """
    Convert a transformed claims DataFrame into
    a list of tuples ready for DB insertion.
    """
    # Defensive dtype handling
    if "claim_date" in df.columns:
        df["claim_date"] = pd.to_datetime(df["claim_date"]).dt.date

    rows = [
        (
            r.claim_id,
            r.policy_id,
            r.claim_date,
            r.claim_amount_usd,
            r.status,
        )
        for r in df.itertuples(index=False)
    ]

    return rows

def load_claims_sqlite(rows: List[Tuple], conn) -> None:
    """
    Load claim rows into SQLite for local development/testing.
    """
    cur = conn.cursor()

    cur.executemany(
        """
        INSERT OR REPLACE INTO fact_claims (
            claim_id,
            policy_id,
            claim_date,
            claim_amount_usd,
            status
        )
        VALUES (?, ?, ?, ?, ?)
        """,
        rows,
    )

    conn.commit()
    cur.close()

def build_gold_policies_rows(df: pd.DataFrame):
    return [
        (
            r.customer,
            r.premium_usd,
        )
        for r in df.itertuples(index=False)
    ]

def build_gold_claims_rows(df: pd.DataFrame):
    return [
        (
            r.policy_id,
            r.claim_amount,
            r.claim_count,
        )
        for r in df.itertuples(index=False)
    ]

def load_gold_policies_postgres(rows, conn):
    from psycopg2.extras import execute_values

    cur = conn.cursor()
    execute_values(
        cur,
        """
        INSERT INTO gold_policies_by_customer (
            customer,
            premium_usd
        )
        VALUES %s
        ON CONFLICT (customer) DO UPDATE
        SET premium_usd = EXCLUDED.premium_usd
        """,
        rows,
    )
    conn.commit()
    cur.close()

def load_gold_claims_postgres(rows, conn):
    from psycopg2.extras import execute_values

    cur = conn.cursor()
    execute_values(
        cur,
        """
        INSERT INTO gold_claims_by_policy (
            policy_id,
            claim_amount,
            claim_count
        )
        VALUES %s
        ON CONFLICT (policy_id) DO UPDATE
        SET
            claim_amount = EXCLUDED.claim_amount,
            claim_count = EXCLUDED.claim_count
        """,
        rows,
    )
    conn.commit()
    cur.close()
