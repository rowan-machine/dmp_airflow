import pandas as pd
from typing import List, Dict


def gold_dedup(df: pd.DataFrame, *, dedupe_keys: List[str]) -> pd.DataFrame:
    """
    Gold FACT table:
    - preserves row-level grain
    - idempotent
    """
    return df.drop_duplicates(subset=dedupe_keys).reset_index(drop=True)


def gold_aggregate(
    df: pd.DataFrame,
    *,
    group_by: List[str],
    aggregations: Dict[str, str],
) -> pd.DataFrame:
    """
    Gold AGGREGATE table:
    - derived metrics
    - different grain
    """
    return (
        df.groupby(group_by, as_index=False)
        .agg(aggregations)
    )
