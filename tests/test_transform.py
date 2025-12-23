from transform.bronze import bronze
from transform.silver import silver_policies
from transform.gold import gold_dedup, gold_aggregate


def test_transform_pipeline_basic():
    raw = [
        {
            "policy_id": "P1",
            "customer": "Acme",
            "line_of_business": "stop_loss",
            "effective_date": "2024-01-01",
            "premium_usd": "1000",
        }
    ]

    # 🟤 Bronze
    df_bronze = bronze(raw)

    # ⚪ Silver
    df_silver = silver_policies(df_bronze)

    # 🟡 Gold (dedupe + aggregate)
    df_deduped = gold_dedup(
        df_silver,
        dedupe_keys=["policy_id"],
    )

    df_gold = gold_aggregate(
        df_deduped,
        group_by=["customer"],
        aggregations={"premium_usd": "sum"},
    )

    # --------------------
    # Assertions
    # --------------------
    assert df_gold.shape[0] == 1
    assert df_gold.loc[0, "customer"] == "Acme"
    assert df_gold.loc[0, "premium_usd"] == 1000.0
