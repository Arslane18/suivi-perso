"""Fonctions utilitaires partagées par les assets d'ingestion."""

from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from suivi_perso import config


def parse_ts(value: str) -> datetime:
    """Horodatage ISO 8601 → datetime en UTC."""
    return datetime.fromisoformat(value).astimezone(UTC)


def chemin_partition(source: str, partition_key: str, nom_fichier: str) -> Path:
    """<lake>/raw/<source>/date=<partition_key>/<nom_fichier>."""
    return config.raw_dir(source) / f"date={partition_key}" / nom_fichier


def chemin_evenements(source: str, partition_key: str) -> Path:
    """Fichier brut d'une journée d'événements ActivityWatch (PC ou téléphone)."""
    return chemin_partition(source, partition_key, "events.parquet")


def ecrire_parquet_atomique(table: pa.Table, path: Path) -> None:
    """Écrit la table dans `path` (zstd), sans jamais laisser de fichier à moitié écrit."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(path)
