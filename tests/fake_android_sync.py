"""Fausse base de synchro ActivityWatch Android (SQLite), pour les tests.

Même schéma que le datastore du vrai téléphone : tables `buckets` et `events`,
horodatages en nanosecondes UTC. Aucune donnée réelle.
"""

import json
import sqlite3
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

PARIS = ZoneInfo("Europe/Paris")
HOSTNAME = "telephone-test"
NOM_BASE = "test.db"

SCHEMA = """
CREATE TABLE buckets (
    id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE NOT NULL, type TEXT NOT NULL,
    client TEXT NOT NULL, hostname TEXT NOT NULL, created TEXT NOT NULL,
    data_deprecated TEXT DEFAULT '{}', data TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, bucketrow INTEGER NOT NULL,
    starttime INTEGER NOT NULL, endtime INTEGER NOT NULL, data TEXT NOT NULL
);
"""

BUCKETS = {
    "aw-watcher-android": ("currentwindow", 1),
    "aw-watcher-android-web": ("web.tab.current", 2),
    "aw-watcher-android-unlock": ("os.lockscreen.unlocks", 3),
    "aw-stopwatch": ("general.stopwatch", 4),
}


def _ns(moment: datetime) -> int:
    return int(moment.astimezone(UTC).timestamp()) * 1_000_000_000


def _evenement(debut: datetime, minutes: float, data: dict) -> tuple[int, int, str]:
    fin = debut + timedelta(minutes=minutes)
    return _ns(debut), _ns(fin), json.dumps(data)


def evenements_du_jour(jour: date) -> dict[str, list[tuple[int, int, str]]]:
    """Une journée type : Chrome (YouTube puis privé), Instagram, une soirée sur minuit."""

    def t(h: int, m: int = 0) -> datetime:
        return datetime(jour.year, jour.month, jour.day, h, m, tzinfo=PARIS)

    chrome = {"app": "Chrome", "package": "com.android.chrome", "classname": "Main"}
    onglet = {"browser": "com.android.chrome", "audible": False, "title": ""}
    return {
        "aw-watcher-android": [
            _evenement(t(10), 30, chrome),
            _evenement(t(10, 30), 15, {"app": "Instagram", "package": "com.instagram.android"}),
            # Écran allumé de 23:50 à 00:20 le lendemain : réparti entre deux journées.
            _evenement(t(23, 50), 30, {"app": "Discord", "package": "com.discord"}),
        ],
        "aw-watcher-android-web": [
            _evenement(t(10), 20, {**onglet, "url": "youtube.com/watch", "incognito": False}),
            _evenement(t(10, 20), 10, {**onglet, "url": "secret.example/x", "incognito": True}),
        ],
        "aw-watcher-android-unlock": [_evenement(t(10), 0, {})],
        "aw-stopwatch": [],
    }


def ecrire_base(dossier: Path, jours: list[date]) -> Path:
    """Crée `<dossier>/<uuid>/test.db` comme le fait la synchro du téléphone."""
    sous_dossier = dossier / "9a65baf4-b6a2-431a-9167-3f2ba757f023"
    sous_dossier.mkdir(parents=True, exist_ok=True)
    chemin = sous_dossier / NOM_BASE
    chemin.unlink(missing_ok=True)
    con = sqlite3.connect(chemin)
    con.executescript(SCHEMA)
    for nom, (type_bucket, ligne) in BUCKETS.items():
        con.execute(
            "insert into buckets (id, name, type, client, hostname, created) values (?,?,?,?,?,?)",
            (ligne, nom, type_bucket, "aw-android", HOSTNAME, "2026-11-01T00:00:00+00:00"),
        )
    for jour in jours:
        for nom, evenements in evenements_du_jour(jour).items():
            ligne = BUCKETS[nom][1]
            con.executemany(
                "insert into events (bucketrow, starttime, endtime, data) values (?,?,?,?)",
                [(ligne, debut, fin, data) for debut, fin, data in evenements],
            )
    con.commit()
    con.close()
    return chemin
