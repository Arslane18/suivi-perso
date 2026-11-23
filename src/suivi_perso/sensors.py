"""Orchestration « quand c'est possible » avec rattrapage.

Pas de cron fixe : le PC n'est pas forcément allumé à heure fixe. À la place :

1. `rattrapage_activitywatch` regarde régulièrement quelles journées terminées
   n'ont pas encore été ingérées et lance une exécution par journée manquante
   (dont la veille, dès qu'elle est close). Il ne fait rien si ActivityWatch
   ne répond pas.
2. `dbt_apres_ingestion` relance `dbt build` une fois que de nouvelles données
   brutes sont arrivées et que plus aucune ingestion n'est en cours : un
   rattrapage de 10 jours ne déclenche qu'un seul `dbt build`.
"""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import dagster as dg

from suivi_perso import config
from suivi_perso.assets.activitywatch import daily_partitions, raw_activitywatch_events
from suivi_perso.assets.dbt import dbt_models
from suivi_perso.resources import ActivityWatchResource

RAW_AW_KEY = raw_activitywatch_events.key

# Laisse aux watchers le temps de finaliser les derniers heartbeats de la veille.
DELAI_APRES_MINUIT = timedelta(hours=1)
# Nombre max de journées demandées par passage (un premier lancement sur un long
# historique se fait alors en plusieurs passages, sans saturer la machine).
MAX_RUNS_PAR_TICK = 14

ingestion_aw_job = dg.define_asset_job(
    "ingestion_activitywatch",
    selection=dg.AssetSelection.assets(RAW_AW_KEY),
    tags={"source": "activitywatch"},
)

dbt_job = dg.define_asset_job(
    "transformation_dbt",
    selection=dg.AssetSelection.assets(dbt_models),
)

EN_COURS = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
]


@dg.sensor(
    job=ingestion_aw_job,
    minimum_interval_seconds=15 * 60,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def rattrapage_activitywatch(
    context: dg.SensorEvaluationContext, activitywatch: ActivityWatchResource
):
    now = datetime.now(tz=ZoneInfo(config.TIMEZONE))
    attendues = daily_partitions.get_partition_keys(current_time=now - DELAI_APRES_MINUIT)
    faites = context.instance.get_materialized_partitions(RAW_AW_KEY)
    manquantes = [p for p in attendues if p not in faites]
    if not manquantes:
        return dg.SkipReason("Toutes les journées terminées sont ingérées.")

    en_cours = {
        r.tags.get("dagster/partition")
        for r in context.instance.get_runs(
            filters=dg.RunsFilter(job_name=ingestion_aw_job.name, statuses=EN_COURS)
        )
    }
    a_lancer = [p for p in manquantes if p not in en_cours][:MAX_RUNS_PAR_TICK]
    if not a_lancer:
        return dg.SkipReason(f"{len(manquantes)} journée(s) manquante(s), déjà en cours.")
    if not activitywatch.is_up():
        return dg.SkipReason("ActivityWatch injoignable, nouvel essai au prochain passage.")

    # run_key daté : une journée en échec est retentée au plus une fois par jour.
    aujourd_hui = now.date().isoformat()
    return dg.SensorResult(
        run_requests=[
            dg.RunRequest(partition_key=p, run_key=f"{p}@{aujourd_hui}") for p in a_lancer
        ]
    )


@dg.sensor(
    job=dbt_job,
    minimum_interval_seconds=5 * 60,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def dbt_apres_ingestion(context: dg.SensorEvaluationContext):
    evt = context.instance.get_latest_materialization_event(RAW_AW_KEY)
    if evt is None:
        return dg.SkipReason("Aucune donnée brute pour l'instant.")
    dernier_id = str(evt.timestamp)
    if context.cursor == dernier_id:
        return dg.SkipReason("Pas de nouvelle donnée brute depuis le dernier dbt build.")
    if context.instance.get_runs(
        filters=dg.RunsFilter(job_name=ingestion_aw_job.name, statuses=EN_COURS),
        limit=1,
    ):
        return dg.SkipReason("Ingestion en cours, dbt attendra la fin.")

    context.update_cursor(dernier_id)
    return dg.RunRequest(run_key=f"dbt-{dernier_id}")
