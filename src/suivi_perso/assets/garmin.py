"""Ingestion Garmin Connect → zone brute du lac local, en Parquet.

DONNÉES DE SANTÉ : elles restent sur le PC. Les métadonnées Dagster ne
contiennent que des comptes, jamais de valeurs.

Une partition = une journée calendaire Garmin (Europe/Paris). Le sommeil d'une
journée est la nuit qui se TERMINE ce jour-là (convention Garmin). Un seul
fichier par partition, réécrit en entier : ingestion idempotente. Seule exception :
un sommeil ou un résumé déjà rempli n'est jamais remplacé par une réponse vide (pour
repartir de zéro, supprimer le fichier de la partition puis la rematérialiser).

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


def _est_rempli(type_enregistrement: str, data: dict[str, Any] | None) -> bool:
    """Vrai si un sommeil ou un résumé contient des mesures (mêmes critères que dbt)."""
    if not data:
        return False
    if type_enregistrement == "sommeil":
        return bool((data.get("dailySleepDTO") or {}).get("sleepTimeSeconds"))
    return data.get("totalSteps") is not None


def lignes_a_conserver(path: Path, releve: ReleveGarmin) -> list[dict[str, Any]]:
    """Lignes déjà écrites qu'une réingestion ne doit pas effacer.

    Concerne le sommeil et le résumé : s'ils étaient remplis et que l'API répond cette
    fois vide (404, 204, nuit vide), la version précédente est gardée. Les activités
    suivent toujours la dernière réponse, pour qu'une suppression se propage.
    """
    if not path.exists():
        return []
    nouveaux = {"sommeil": releve.sommeil, "resume_jour": releve.resume_jour}
    vides = {t for t, data in nouveaux.items() if not _est_rempli(t, data)}
    return [
        ligne
        for ligne in pq.ParquetFile(path).read().to_pylist()
        if ligne["type_enregistrement"] in vides
        and _est_rempli(ligne["type_enregistrement"], json.loads(ligne["data"]))
    ]


def ecrire_partition(
    partition_key: str, releve: ReleveGarmin, extracted_at: datetime
) -> tuple[int, list[str]]:
    """Réécrit la partition ; renvoie le nb de lignes et les types repris de l'ancienne."""
    path = partition_path(partition_key)
    conservees = lignes_a_conserver(path, releve)
    types_conserves = [ligne["type_enregistrement"] for ligne in conservees]
    jour = date.fromisoformat(partition_key)
    nouvelles = [
        {
            "type_enregistrement": type_enregistrement,
            "date_calendrier": jour,
            "identifiant": identifiant,
            "data": json.dumps(data, ensure_ascii=False),
            "extracted_at": extracted_at,
        }
        for type_enregistrement, identifiant, data in releve_vers_lignes(releve)
        if type_enregistrement not in types_conserves
    ]
    table = pa.Table.from_pylist(conservees + nouvelles, schema=RAW_SCHEMA)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(path)  # écriture atomique
    return table.num_rows, types_conserves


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

    nb, conserves = ecrire_partition(context.partition_key, releve, datetime.now(UTC))
    if conserves:
        context.log.warning(
            f"Garmin {context.partition_key} : réponse vide pour {', '.join(conserves)}, "
            "version précédente conservée."
        )
    context.log.info(f"Garmin {context.partition_key} : {nb} enregistrement(s) écrit(s).")
    return dg.MaterializeResult(
        metadata={
            "nb_enregistrements": nb,
            "nb_conserves": len(conserves),
            "sommeil_present": releve.sommeil is not None,
            "nb_activites": len(releve.activites),
        }
    )
