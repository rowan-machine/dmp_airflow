import pandas as pd
import pytest

from expectations import validate_policies_dataframe


def test_ge_validation_passes():
    df = pd.DataFrame(
        [
            {
                "policy_id": "P1",
                "customer": "Acme",
                "line_of_business": "stop_loss",
                "effective_date": "2024-01-01",
                "premium_usd": 1000.0,
            }
        ]
    )

    # should not raise
    validate_policies_dataframe(df)


def test_ge_validation_fails_on_nulls():
    df = pd.DataFrame(
        [
            {
                "policy_id": "P1",
                "customer": None,
                "line_of_business": "stop_loss",
                "effective_date": "2024-01-01",
                "premium_usd": 1000.0,
            }
        ]
    )

    with pytest.raises(ValueError):
        validate_policies_dataframe(df)
