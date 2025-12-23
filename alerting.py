import os
import json
from typing import Any, Dict

def alert_warning(message: str, context: Dict[str, Any] | None = None) -> None:
    """
    Placeholder alert.
    In prod you’d wire to Slack, Teams, PagerDuty, email, etc.
    """
    payload = {"message": message, "context": context or {}}

    # Minimal: print (shows in Airflow logs + local runs)
    print("[ALERT][WARNING]", json.dumps(payload, default=str))

    # Example future hook:
    # webhook = os.getenv("SLACK_WEBHOOK_URL")
    # if webhook: requests.post(webhook, json={"text": message})
