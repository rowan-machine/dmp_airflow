from __future__ import annotations
import pandas as pd
from typing import List, Dict, Any


def bronze(raw: List[Dict[str, Any]]) -> pd.DataFrame:
    """
    Bronze layer:
    - minimal shaping
    - no validation
    - mirrors raw source exactly
    """
    if not raw:
        return pd.DataFrame()

    return pd.DataFrame(raw)
