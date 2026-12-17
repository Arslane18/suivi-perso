"""Ingestion ActivityWatch (PC) → zone brute du lac local, en Parquet.

Une partition = une journée civile Europe/Paris, écrite dans un seul fichier réécrit en
entier à chaque exécution : l'ingestion est idempotente et peut être rejouée (backfill).

Layout : <lake>/raw/activitywatch/date=YYYY-MM-DD/events.parquet
"""

import dagster as dg

from suivi_perso.evenements_activitywatch import ecrire_partition_evenements
from suivi_perso.partitions import daily_partitions
from suivi_perso.sources.activitywatch import ActivityWatchResource

SOURCE = "activitywatch"


@dg.asset(
    key="raw_activitywatch_events",
    partitions_def=daily_partitions,
    group_name="ingestion",
    kinds={"python", "parquet"},
    tags={"source": SOURCE},
    retry_policy=dg.RetryPolicy(max_retries=2, delay=60),
    description="Événements bruts de tous les buckets ActivityWatch du PC, un jour par partition.",
)
def raw_activitywatch_events(
    context: dg.AssetExecutionContext, activitywatch: ActivityWatchResource
) -> dg.MaterializeResult:
    return ecrire_partition_evenements(context, SOURCE, activitywatch)
