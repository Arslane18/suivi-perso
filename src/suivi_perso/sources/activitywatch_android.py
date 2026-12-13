"""Lecture de la base ActivityWatch Android synchronisée sur le PC (Phone Link).

L'appli Android dépose dans le dossier de synchro une base SQLite qui contient tout
l'historique du téléphone (mêmes tables `buckets` et `events` qu'un aw-server) et la
réécrit en entier à chaque synchro. On n'ouvre jamais ce fichier directement : le
dossier est un montage Phone Link où SQLite est fragile (verrous, fichier en cours
d'écriture). On en fait d'abord une copie locale, ouverte en lecture seule.
"""

import json
import shutil
import sqlite3
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import dagster as dg

NS_PAR_S = 1_000_000_000
NS_PAR_US = 1_000
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _ns_vers_datetime(ns: int) -> datetime:
    """Nanosecondes depuis l'epoch → datetime UTC (sans passer par un float)."""
    return EPOCH + timedelta(microseconds=ns // NS_PAR_US)


def _datetime_vers_ns(moment: datetime) -> int:
    return (moment.astimezone(UTC) - EPOCH) // timedelta(microseconds=1) * NS_PAR_US


class LecteurAndroid:
    """Même interface que la ressource ActivityWatch du PC : `list_buckets`, `get_events`.

    L'identifiant d'un bucket est son nom (ex. `aw-watcher-android`).
    """

    def __init__(self, connexion: sqlite3.Connection) -> None:
        self._con = connexion

    def list_buckets(self) -> dict[str, dict[str, Any]]:
        lignes = self._con.execute("select name, type, client, hostname from buckets order by id")
        return {
            nom: {"type": type_bucket, "client": client, "hostname": hostname}
            for nom, type_bucket, client, hostname in lignes
        }

    def get_events(self, bucket_id: str, start: datetime, end: datetime) -> list[dict[str, Any]]:
        """Événements chevauchant [start, end[, au format de l'API REST d'ActivityWatch."""
        lignes = self._con.execute(
            """
            select e.id, e.starttime, e.endtime, e.data
            from events as e join buckets as b on b.id = e.bucketrow
            where b.name = ? and e.starttime < ? and e.endtime >= ?
            order by e.starttime, e.id
            """,
            (bucket_id, _datetime_vers_ns(end), _datetime_vers_ns(start)),
        )
        return [
            {
                "id": ligne_id,
                "timestamp": _ns_vers_datetime(debut).isoformat(),
                "duration": (fin - debut) / NS_PAR_S,
                "data": json.loads(data),
            }
            for ligne_id, debut, fin, data in lignes
        ]


class AndroidSyncResource(dg.ConfigurableResource):
    """Accès en lecture à la base de synchro d'ActivityWatch Android."""

    sync_dir: str = ""

    def chemin_base(self) -> Path | None:
        """Base la plus récente du dossier de synchro, ou None si rien n'a été synchronisé."""
        if not self.sync_dir:
            return None
        dossier = Path(self.sync_dir).expanduser()
        if not dossier.is_dir():
            return None
        bases = sorted(dossier.rglob("*.db"), key=lambda p: p.stat().st_mtime)
        return bases[-1] if bases else None

    def est_disponible(self) -> bool:
        try:
            return self.chemin_base() is not None
        except OSError:
            return False

    @contextmanager
    def lecture(self) -> Iterator[LecteurAndroid]:
        """Copie locale de la base, ouverte en lecture seule, supprimée à la sortie."""
        base = self.chemin_base()
        if base is None:
            raise FileNotFoundError(
                f"Aucune base ActivityWatch Android dans « {self.sync_dir} » : "
                "le téléphone n'a pas synchronisé (ou ANDROID_SYNC_DIR est vide)."
            )
        with tempfile.TemporaryDirectory(prefix="suivi-android-") as tmp:
            copie = Path(tmp) / base.name
            shutil.copyfile(base, copie)
            con = sqlite3.connect(f"file:{copie}?mode=ro", uri=True)
            try:
                yield LecteurAndroid(con)
            finally:
                con.close()
