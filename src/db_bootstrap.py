import psycopg2


# =============================================================================
# FACT TABLES
# =============================================================================

def ensure_fact_policies_table(conn) -> None:
    """
    Ensure fact_policies table exists.

    Row-level, business-truth policies table.
    """
    cur = conn.cursor()

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS fact_policies (
            policy_id TEXT PRIMARY KEY,
            customer TEXT NOT NULL,
            line_of_business TEXT,
            effective_date DATE,
            premium_usd NUMERIC
        )
        """
    )

    conn.commit()
    cur.close()


def ensure_fact_claims_table(conn) -> None:
    """
    Ensure fact_claims table exists.

    Row-level, business-truth claims table.
    """
    cur = conn.cursor()

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS fact_claims (
            claim_id TEXT PRIMARY KEY,
            policy_id TEXT NOT NULL,
            claim_amount_usd NUMERIC,
            status TEXT,
            claim_date DATE
        )
        """
    )

    conn.commit()
    cur.close()


# =============================================================================
# GOLD AGGREGATE TABLES
# =============================================================================

def ensure_gold_policies_by_customer_table(conn) -> None:
    """
    Ensure gold_policies_by_customer aggregate table exists.
    """
    cur = conn.cursor()

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_policies_by_customer (
            customer TEXT PRIMARY KEY,
            premium_usd NUMERIC
        )
        """
    )

    conn.commit()
    cur.close()


def ensure_gold_claims_by_policy_table(conn) -> None:
    """
    Ensure gold_claims_by_policy aggregate table exists.
    """
    cur = conn.cursor()

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_claims_by_policy (
            policy_id TEXT PRIMARY KEY,
            claim_amount_usd NUMERIC,
            claim_count INTEGER
        )
        """
    )

    conn.commit()
    cur.close()
