import json
from typing import Any, Dict, Optional

def persist_validation_result(conn, result: Dict[str, Any]) -> None:
    """
    Persists validation results to dq_validation_results.
    `conn` is a psycopg2 connection (same pattern as your loader).
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO dq_validation_results
            (dag_id, run_id, task_id, dataset, row_count, critical_failures, warning_failures, details)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
            """,
            (
                result.get("dag_id"),
                result.get("run_id"),
                result.get("task_id"),
                result["dataset"],
                result.get("row_count"),
                result["critical_failures"],
                result["warning_failures"],
                json.dumps(result.get("details", {}), default=str),
            ),
        )
    conn.commit()
