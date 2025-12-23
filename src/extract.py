from __future__ import annotations

from typing import Any, Dict, List, Iterable, Optional
from pathlib import Path
import json

import psycopg2
import requests


# =============================================================================
# File-based extractors
# =============================================================================

def extract_from_json_file(path: str) -> List[Dict[str, Any]]:
    """
    Extract records from a JSON file.

    Contract:
    - File must exist
    - Top-level JSON must be a list[dict]
    - No schema enforcement here (that is transform/validate responsibility)
    """
    p = Path(path)

    if not p.exists():
        raise FileNotFoundError(f"Input file not found: {p}")

    with p.open("r", encoding="utf-8") as f:
        data = json.load(f)

    if not isinstance(data, list):
        raise ValueError("Expected JSON top-level structure to be a list")

    for i, row in enumerate(data):
        if not isinstance(row, dict):
            raise ValueError(f"Item at index {i} is not a JSON object")

    return data


# =============================================================================
# Database-based extractors (SQL estate migration)
# =============================================================================

def extract_from_postgres(
    *,
    conn,
    query: str,
    params: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """
    Extract records from Postgres using a SQL query.

    Returns list[dict] where keys are column names.

    Notes:
    - No joins / transforms here
    - Safe to use for bronze-layer ingestion
    """
    params = params or {}

    with conn.cursor() as cur:
        cur.execute(query, params)
        columns = [col.name for col in cur.description]
        rows = cur.fetchall()

    return [dict(zip(columns, row)) for row in rows]


# =============================================================================
# API-based extractors
# =============================================================================

def extract_from_rest_api(
    *,
    url: str,
    headers: Optional[Dict[str, str]] = None,
    params: Optional[Dict[str, Any]] = None,
    timeout_seconds: int = 30,
) -> List[Dict[str, Any]]:
    """
    Extract records from a REST API endpoint.

    Assumptions:
    - GET request
    - Response JSON is list[dict]

    Any pagination / auth strategy should live here, not in the DAG.
    """
    response = requests.get(
        url,
        headers=headers,
        params=params,
        timeout=timeout_seconds,
    )

    response.raise_for_status()
    data = response.json()

    if not isinstance(data, list):
        raise ValueError("Expected API response to be a list")

    return data


# =============================================================================
# Dispatcher (optional, config-driven usage)
# =============================================================================

def extract(
    *,
    source_type: str,
    **kwargs,
) -> List[Dict[str, Any]]:
    """
    Generic extraction dispatcher.

    Example:
        extract(source_type="json", path="data.json")
        extract(source_type="postgres", conn=conn, query="SELECT ...")
        extract(source_type="api", url="https://...")
    """
    if source_type == "json":
        return extract_from_json_file(**kwargs)

    if source_type == "postgres":
        return extract_from_postgres(**kwargs)

    if source_type == "api":
        return extract_from_rest_api(**kwargs)

    raise ValueError(f"Unsupported source_type: {source_type}")
