"""Ingestion Garmin Connect → zone brute du lac local, en Parquet.

DONNÉES DE SANTÉ : elles restent sur le PC. Les métadonnées Dagster ne
contiennent que des comptes, jamais de valeurs.

Une partition = une journée calendaire Garmin (Europe/Paris). Le sommeil d'une
journée est la nuit qui se TERMINE ce jour-là (convention Garmin). Un seul
fichier par partition, réécrit en entier : ingestion idempotente.

Layout : <lake>/raw/garmin/date=YYYY-MM-DD/garmin.parquet
"""

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dagster as dg
import pyarrow as pa
import pyarrow.parquet as pq

from suivi_perso import config
from suivi_perso.garmin_client import GarminNonConnecte, GarminResource, ReleveGarmin

garmin_partitions = dg.DailyPartitionsDefinition(
    start_date=config.GARMIN_START_DATE,
    timezone=config.TIMEZONE,
)

RAW_SCHEMA = pa.schema(
    [
        ("type_enregistrement", pa.string()),  # sommeil | resume_jour | activite
        ("date_calendrier", pa.date32()),
        ("identifiant", pa.string()),  # activityId, ou la date pour sommeil/résumé
        ("data", pa.string()),  # réponse JSON brute de l'API
        ("extracted_at", pa.timestamp("us", tz="UTC")),
    ]
)


def releve_vers_lignes(releve: ReleveGarmin) -> list[tuple[str, str, dict[str, Any]]]:
    """(type, identifiant, json) pour chaque enregistrement non vide du relevé."""
    lignes: list[tuple[str, str, dict[str, Any]]] = []
    if releve.sommeil:
        lignes.append(("sommeil", releve.jour, releve.sommeil))
    if releve.resume_jour:
        lignes.append(("resume_jour", releve.jour, releve.resume_jour))
    lignes.extend(("activite", str(a.get("activityId")), a) for a in releve.activites)
    return lignes


def partition_path(partition_key: str) -> Path:
    return config.raw_dir("garmin") / f"date={partition_key}" / "garmin.parquet"


def ecrire_partition(partition_key: str, releve: ReleveGarmin, extracted_at: datetime) -> int:
    lignes = releve_vers_lignes(releve)
    jour = date.fromisoformat(partition_key)
    table = pa.table(
        {
            "type_enregistrement": [t for t, _, _ in lignes],
            "date_calendrier": [jour] * len(lignes),
            "identifiant": [i for _, i, _ in lignes],
            "data": [json.dumps(d, ensure_ascii=False) for _, _, d in lignes],
            "extracted_at": [extracted_at] * len(lignes),
        },
        schema=RAW_SCHEMA,
    )
    path = partition_path(partition_key)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(path)  # écriture atomique
    return table.num_rows


@dg.asset(
    key="raw_garmin",
    partitions_def=garmin_partitions,
    group_name="ingestion",
    kinds={"python", "parquet"},
    tags={"source": "garmin", "sensible": "sante"},
    retry_policy=dg.RetryPolicy(max_retries=2, delay=300),  # 429 Garmin : patienter
    description="Sommeil, résumé quotidien et activités Garmin (brut, local uniquement).",
)
def raw_garmin(context: dg.AssetExecutionContext, garmin: GarminResource) -> dg.MaterializeResult:
    try:
        releve = garmin.releve_journee(context.partition_key)
    except GarminNonConnecte as err:
        # Inutile de retenter : il faut une action humaine.
        raise dg.Failure(description=str(err), allow_retries=False) from err

    nb = ecrire_partition(context.partition_key, releve, datetime.now(UTC))
    context.log.info(f"Garmin {context.partition_key} : {nb} enregistrement(s) écrit(s).")
    return dg.MaterializeResult(
        metadata={
            "nb_enregistrements": nb,
            "sommeil_present": releve.sommeil is not None,
            "nb_activites": len(releve.activites),
        }
    )
