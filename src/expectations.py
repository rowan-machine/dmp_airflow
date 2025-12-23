import great_expectations as ge
import pandas as pd
from typing import List, Tuple


class DataQualityError(ValueError):
    """Raised when critical data quality checks fail."""


class DataQualityWarning(Warning):
    """Raised when warning-level data quality checks fail."""


def _run_expectations(
    ge_df,
    expectations: List[Tuple[str, dict]],
    level: str,
):
    """
    Run a list of expectations and return failures.

    expectations: list of (expectation_name, kwargs)
    level: CRITICAL or WARNING
    """
    failures = []

    for expectation_name, kwargs in expectations:
        expectation_fn = getattr(ge_df, expectation_name)
        result = expectation_fn(**kwargs)

        if not result["success"]:
            failures.append(
                {
                    "level": level,
                    "expectation": expectation_name,
                    "kwargs": kwargs,
                    "result": result,
                }
            )

    return failures


def validate_policies_dataframe(
    df: pd.DataFrame,
    fail_on_warning: bool = False,
) -> None:
    """
    Validate policies DataFrame using Great Expectations.

    - CRITICAL failures raise DataQualityError
    - WARNING failures raise DataQualityError only if fail_on_warning=True
    """
    ge_df = ge.from_pandas(df)

    # -------------------------
    # CRITICAL expectations
    # -------------------------
    critical_expectations = [
    ("expect_table_row_count_to_be_between", {"min_value": 1}),
    ("expect_column_values_to_not_be_null", {"column": "policy_id"}),
    ("expect_column_values_to_not_be_null", {"column": "customer"}),
    ("expect_column_values_to_not_be_null", {"column": "premium_usd"}),
    ("expect_column_values_to_be_between", {"column": "premium_usd", "min_value": 0}),
    ]


    # -------------------------
    # WARNING expectations
    # -------------------------
    warning_expectations = [
        (
            "expect_column_values_to_be_between",
            {"column": "premium_usd", "min_value": 10},
        ),
    ]

    critical_failures = _run_expectations(
        ge_df, critical_expectations, level="CRITICAL"
    )
    warning_failures = _run_expectations(
        ge_df, warning_expectations, level="WARNING"
    )

    if critical_failures:
        raise DataQualityError(
            f"Critical data quality failures: {len(critical_failures)}"
        )

    if warning_failures and fail_on_warning:
        raise DataQualityError(
            f"Warning-level data quality failures: {len(warning_failures)}"
        )

def validate_claims_dataframe(
    df: pd.DataFrame,
    fail_on_warning: bool = False,
) -> None:
    """
    Validate claims DataFrame using Great Expectations.

    - CRITICAL failures raise DataQualityError
    - WARNING failures raise DataQualityError only if fail_on_warning=True
    """
    ge_df = ge.from_pandas(df)

    # -------------------------
    # CRITICAL expectations
    # -------------------------
    critical_expectations = [
        ("expect_table_row_count_to_be_between", {"min_value": 1}),
        ("expect_column_values_to_not_be_null", {"column": "claim_id"}),
        ("expect_column_values_to_not_be_null", {"column": "policy_id"}),
        ("expect_column_values_to_not_be_null", {"column": "claim_amount_usd"}),
        (
            "expect_column_values_to_be_between",
            {"column": "claim_amount_usd", "min_value": 0},
        ),
    ]

    # -------------------------
    # WARNING expectations
    # -------------------------
    warning_expectations = [
        (
            "expect_column_values_to_be_in_set",
            {"column": "status", "value_set": ["approved", "pending", "denied"]},
        ),
    ]

    critical_failures = _run_expectations(
        ge_df, critical_expectations, level="CRITICAL"
    )
    warning_failures = _run_expectations(
        ge_df, warning_expectations, level="WARNING"
    )

    if critical_failures:
        raise DataQualityError(
            f"Critical data quality failures: {len(critical_failures)}"
        )

    if warning_failures and fail_on_warning:
        raise DataQualityError(
            f"Warning-level data quality failures: {len(warning_failures)}"
        )
