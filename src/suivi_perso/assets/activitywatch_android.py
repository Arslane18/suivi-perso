"""Ingestion ActivityWatch Android (téléphone) → zone brute du lac local, en Parquet.

Le téléphone dépose une seule base SQLite avec tout son historique
(voir `sources.activitywatch_android`).
Chaque partition en extrait sa journée civile Europe/Paris et réécrit son fichier en
entier : rejouable sans doublons, comme l'ingestion du PC (même schéma brut).

Layout : <lake>/raw/activitywatch_android/date=YYYY-MM-DD/events.parquet
"""

import dagster as dg

from suivi_perso.evenements_activitywatch import ecrire_partition_evenements
from suivi_perso.partitions import daily_partitions
from suivi_perso.sources.activitywatch_android import AndroidSyncResource

SOURCE = "activitywatch_android"


@dg.asset(
    key="raw_activitywatch_android_events",
    partitions_def=daily_partitions,
    group_name="ingestion",
    kinds={"python", "sqlite", "parquet"},
    tags={"source": SOURCE},
    retry_policy=dg.RetryPolicy(max_retries=2, delay=60),
    description="Événements bruts d'ActivityWatch Android (téléphone), un jour par partition.",
)
def raw_activitywatch_android_events(
    context: dg.AssetExecutionContext, android_sync: AndroidSyncResource
) -> dg.MaterializeResult:
    with android_sync.lecture() as lecteur:
        return ecrire_partition_evenements(context, SOURCE, lecteur)
