"""Client de l'API REST locale d'ActivityWatch (aw-server / aw-server-rust)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import dagster as dg
import requests


class ActivityWatchResource(dg.ConfigurableResource):
    """Accès en lecture à l'API ActivityWatch.

    Depuis WSL2, `localhost` n'atteint le serveur Windows qu'avec
    `networkingMode=mirrored` dans `%UserProfile%\\.wslconfig` (voir README).
    """

    base_url: str = "http://localhost:5600"
    timeout_s: float = 30.0

    def _get(self, path: str, **params: Any) -> Any:
        resp = requests.get(f"{self.base_url}/api/0{path}", params=params, timeout=self.timeout_s)
        resp.raise_for_status()
        return resp.json()

    def is_up(self) -> bool:
        try:
            self._get("/info")
            return True
        except requests.RequestException:
            return False

    def list_buckets(self) -> dict[str, dict[str, Any]]:
        return self._get("/buckets/")

    def get_events(self, bucket_id: str, start: datetime, end: datetime) -> list[dict[str, Any]]:
        """Événements chevauchant [start, end[. `limit=-1` = pas de limite."""
        return self._get(
            f"/buckets/{bucket_id}/events",
            start=start.isoformat(),
            end=end.isoformat(),
            limit=-1,
        )
