"""Configuration centralisée, pilotée par variables d'environnement.

Les données vivent HORS du dépôt git (par défaut ~/suivi-perso-data) :
le dépôt est public-compatible, les données personnelles ne le sont pas.
"""

from __future__ import annotations

import os
from pathlib import Path

TIMEZONE = os.getenv("SUIVI_TIMEZONE", "Europe/Paris")

DATA_DIR = Path(os.getenv("SUIVI_DATA_DIR", Path.home() / "suivi-perso-data")).expanduser()
LAKE_DIR = DATA_DIR / "lake"
WAREHOUSE_PATH = DATA_DIR / "warehouse" / "suivi.duckdb"

# Première journée à ingérer depuis ActivityWatch (AW garde tout l'historique en local).
START_DATE = os.getenv("SUIVI_START_DATE", "2026-11-01")

# "auto" = IP de Windows retrouvée depuis WSL (mode NAT) ; sinon une URL explicite.
AW_BASE_URL = os.getenv("AW_BASE_URL", "auto")

# ActivityWatch Android : dossier de synchro (Phone Link, vu depuis WSL sous /mnt/c/...).
# Vide = source désactivée : le sensor attend sans erreur.
ANDROID_SYNC_DIR = os.getenv("ANDROID_SYNC_DIR", "")

# Garmin : première journée à ingérer (l'historique Garmin peut remonter loin,
# mais chaque journée coûte 3 appels à l'API : rester raisonnable).
GARMIN_START_DATE = os.getenv("GARMIN_START_DATE", START_DATE)
# Tokens Garmin (contiennent un refresh token : accès durable au compte).
# Créés par `make garmin-login`, jamais dans le dépôt.
GARMIN_TOKENSTORE = Path(
    os.getenv("GARMIN_TOKENSTORE", DATA_DIR / "secrets" / "garmin")
).expanduser()

# IGDB : identifiant et secret de l'application Twitch, jamais dans le dépôt.
IGDB_SECRETS = Path(os.getenv("IGDB_SECRETS", DATA_DIR / "secrets" / "igdb.env")).expanduser()

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR = REPO_ROOT / "dbt"


def raw_dir(source: str) -> Path:
    """Dossier de la zone brute d'une source dans le lac local."""
    return LAKE_DIR / "raw" / source
