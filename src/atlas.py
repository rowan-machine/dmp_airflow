import requests
import logging

class AtlasClient:
    def __init__(self, base_url: str, enabled: bool = True):
        self.base_url = base_url
        self.enabled = enabled

    def publish(self, payload: dict):
        if not self.enabled:
            logging.info("Atlas disabled, skipping publish")
            return

        try:
            r = requests.post(
                f"{self.base_url}/api/atlas/v2/entity",
                json=payload,
                timeout=5,
            )
            r.raise_for_status()
            logging.info("Atlas metadata published")
        except Exception as e:
            logging.warning(f"Atlas publish failed: {e}")
