"""Client de l'API REST locale d'ActivityWatch (aw-server / aw-server-rust)."""

from __future__ import annotations

import socket
import struct
from datetime import datetime
from pathlib import Path
from typing import Any

import dagster as dg
import requests

AW_PORT = 5600


def wsl_windows_host_ip(route_file: Path = Path("/proc/net/route")) -> str:
    """IP de Windows vue depuis WSL2 en mode NAT = passerelle par défaut.

    Elle change à chaque redémarrage de WSL : on la relit à chaque appel plutôt que
    de la figer dans `.env`. Lecture de /proc/net/route (pas de dépendance à `ip`).
    """
    for line in route_file.read_text().splitlines()[1:]:
        fields = line.split()
        # Destination 00000000 = route par défaut ; la passerelle est en hexa little-endian.
        if len(fields) > 2 and fields[1] == "00000000":
            return socket.inet_ntoa(struct.pack("<L", int(fields[2], 16)))
    raise RuntimeError(f"Aucune route par défaut dans {route_file}")


def resolve_base_url(base_url: str) -> str:
    """`auto` → http://<IP Windows>:5600 ; toute autre valeur est utilisée telle quelle."""
    if base_url.strip().lower() == "auto":
        return f"http://{wsl_windows_host_ip()}:{AW_PORT}"
    return base_url.rstrip("/")


class ActivityWatchResource(dg.ConfigurableResource):
    """Accès en lecture à l'API ActivityWatch tournant sous Windows.

    `base_url="auto"` (défaut en production) retrouve l'IP de Windows depuis WSL2
    en mode NAT ; ActivityWatch doit alors écouter sur l'interface WSL
    (voir deploy/windows/ouvrir-activitywatch-a-wsl.ps1).
    """

    base_url: str = "auto"
    timeout_s: float = 30.0

    def url(self) -> str:
        return resolve_base_url(self.base_url)

    def _get(self, path: str, **params: Any) -> Any:
        resp = requests.get(f"{self.url()}/api/0{path}", params=params, timeout=self.timeout_s)
        resp.raise_for_status()
        return resp.json()

    def is_up(self) -> bool:
        try:
            self._get("/info")
            return True
        except (requests.RequestException, RuntimeError, OSError):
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
