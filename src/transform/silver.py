from __future__ import annotations
import pandas as pd
import yaml
from pathlib import Path
from typing import Dict, Any


TYPE_MAP = {
    "string": "string",
    "float": "float64",
    "int": "int64",
    "date": "datetime64[ns]",
}

SCHEMA_DIR = Path("/opt/airflow/schemas") if Path("/opt/airflow").exists() else Path("schemas")


def load_schema(dataset: str) -> Dict[str, Any]:
    with open(SCHEMA_DIR / f"{dataset}.yml", "r") as f:
        return yaml.safe_load(f)


def silver_policies(df: pd.DataFrame) -> pd.DataFrame:
    """
    Silver layer:
    - schema enforcement
    - type coercion
    - null & bounds checks
    """
    schema = load_schema("policies")

    for col, rules in schema["columns"].items():
        if col not in df.columns:
            raise ValueError(f"Missing required column: {col}")

        dtype = TYPE_MAP.get(rules["type"])
        if dtype:
            df[col] = df[col].astype(dtype, errors="ignore")

        if not rules.get("nullable", True):
            if df[col].isnull().any():
                raise ValueError(f"Nulls found in non-nullable column: {col}")

        if "min" in rules:
            if (df[col] < rules["min"]).any():
                raise ValueError(f"{col} below min value {rules['min']}")

    return df

def silver_claims(df: pd.DataFrame) -> pd.DataFrame:
    """
    Silver layer:
    - schema enforcement
    - type coercion
    - null & bounds checks
    """
    schema = load_schema("claims")

    for col, rules in schema["columns"].items():
        if col not in df.columns:
            raise ValueError(f"Missing required column: {col}")

        dtype = TYPE_MAP.get(rules["type"])
        if dtype:
            df[col] = df[col].astype(dtype, errors="ignore")

        if not rules.get("nullable", True):
            if df[col].isnull().any():
                raise ValueError(f"Nulls found in non-nullable column: {col}")

        if "min" in rules:
            if (df[col] < rules["min"]).any():
                raise ValueError(f"{col} below min value {rules['min']}")

    return df
