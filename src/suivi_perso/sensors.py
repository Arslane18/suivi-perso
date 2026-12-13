"""Orchestration « quand c'est possible » avec rattrapage.

Pas de cron fixe : le PC n'est pas forcément allumé à heure fixe. À la place :

1. Un sensor de rattrapage par source regarde régulièrement quelles journées
   terminées n'ont pas encore été ingérées et lance une exécution par journée
   manquante (dont la veille, dès qu'elle est close). Il ne fait rien si la
   source n'est pas disponible.
   Garmin réingère en plus les derniers jours une fois par jour : la montre se
   synchronise parfois en retard (téléphone loin, Bluetooth coupé).
2. `dbt_apres_ingestion` relance `dbt build` une fois que de nouvelles données
   brutes sont arrivées et que plus aucune ingestion n'est en cours : un
   rattrapage de 10 jours ne déclenche qu'un seul `dbt build`.
"""

from datetime import datetime, timedelta
from itertools import islice
from zoneinfo import ZoneInfo

import dagster as dg

from suivi_perso import config
from suivi_perso.assets.activitywatch import raw_activitywatch_events
from suivi_perso.assets.activitywatch_android import raw_activitywatch_android_events
from suivi_perso.assets.dbt import dbt_models
from suivi_perso.assets.garmin import raw_garmin
from suivi_perso.assets.jeux import raw_igdb_jeux
from suivi_perso.partitions import daily_partitions, garmin_partitions
from suivi_perso.sources.activitywatch import ActivityWatchResource
from suivi_perso.sources.activitywatch_android import AndroidSyncResource
from suivi_perso.sources.garmin import GarminResource

RAW_AW_KEY = raw_activitywatch_events.key
RAW_GARMIN_KEY = raw_garmin.key
RAW_ANDROID_KEY = raw_activitywatch_android_events.key

# Laisse aux watchers le temps de finaliser les derniers heartbeats de la veille.
DELAI_APRES_MINUIT = timedelta(hours=1)
# Nombre max de journées demandées par passage (un premier lancement sur un long
# historique se fait alors en plusieurs passages, sans saturer la machine).
MAX_RUNS_PAR_TICK = 14
# Journées Garmin déjà ingérées mais réingérées une fois par jour (synchro tardive).
GARMIN_JOURS_REPRISE = 3
# Journées Android réingérées une fois par jour : le téléphone synchronise avec du retard.
ANDROID_JOURS_REPRISE = 2
# Tag posé par Dagster sur les runs lancés par un sensor.
TAG_RUN_KEY = "dagster/run_key"

ingestion_aw_job = dg.define_asset_job(
    "ingestion_activitywatch",
    selection=dg.AssetSelection.assets(RAW_AW_KEY),
    tags={"source": "activitywatch"},
)

ingestion_garmin_job = dg.define_asset_job(
    "ingestion_garmin",
    selection=dg.AssetSelection.assets(RAW_GARMIN_KEY),
    tags={"source": "garmin"},
)

ingestion_android_job = dg.define_asset_job(
    "ingestion_activitywatch_android",
    selection=dg.AssetSelection.assets(RAW_ANDROID_KEY),
    tags={"source": "activitywatch_android"},
)

dbt_job = dg.define_asset_job(
    "transformation_dbt",
    # Les nouveaux jeux sont reconnus juste avant la transformation.
    selection=dg.AssetSelection.assets(raw_igdb_jeux, dbt_models),
)

INGESTIONS = [
    (RAW_AW_KEY, ingestion_aw_job),
    (RAW_GARMIN_KEY, ingestion_garmin_job),
    (RAW_ANDROID_KEY, ingestion_android_job),
]

EN_COURS = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
]


def _maintenant() -> datetime:
    return datetime.now(tz=ZoneInfo(config.TIMEZONE))


def journees_a_lancer(
    context: dg.SensorEvaluationContext,
    asset_key: dg.AssetKey,
    job_name: str,
    partitions: dg.DailyPartitionsDefinition,
    now: datetime,
    jours_reprise: int = 0,
) -> tuple[list[str], int]:
    """Journées terminées à (ré)ingérer maintenant, et nb de manquantes.

    Les manquantes passent en premier ; viennent ensuite les `jours_reprise`
    dernières journées déjà faites. Sont écartées les journées en cours et celles
    déjà tentées aujourd'hui : Dagster ignorerait leur run_key, et elles prendraient
    les places des suivantes (une série d'échecs bloquerait tout le rattrapage).
    """
    attendues = partitions.get_partition_keys(current_time=now - DELAI_APRES_MINUIT)
    faites = context.instance.get_materialized_partitions(asset_key)
    manquantes = [p for p in attendues if p not in faites]
    reprises = [p for p in attendues[-jours_reprise:] if p in faites] if jours_reprise else []

    en_cours = {
        r.tags.get("dagster/partition")
        for r in context.instance.get_runs(
            filters=dg.RunsFilter(job_name=job_name, statuses=EN_COURS)
        )
    }
    candidates = (
        p
        for p in manquantes + reprises
        if p not in en_cours and not _deja_tentee(context, job_name, _cle_du_jour(p, now))
    )
    # islice : on n'interroge l'historique que jusqu'à remplir le passage.
    return list(islice(candidates, MAX_RUNS_PAR_TICK)), len(manquantes)


def _cle_du_jour(partition: str, now: datetime) -> str:
    # run_key daté : une journée (en échec ou en reprise) est relancée au plus une fois par jour.
    return f"{partition}@{now.date().isoformat()}"


def _deja_tentee(context: dg.SensorEvaluationContext, job_name: str, run_key: str) -> bool:
    filtres = dg.RunsFilter(job_name=job_name, tags={TAG_RUN_KEY: run_key})
    return bool(context.instance.get_runs(filters=filtres, limit=1))


def _demandes(partitions: list[str], now: datetime) -> dg.SensorResult:
    return dg.SensorResult(
        run_requests=[
            dg.RunRequest(partition_key=p, run_key=_cle_du_jour(p, now)) for p in partitions
        ]
    )


@dg.sensor(
    job=ingestion_aw_job,
    minimum_interval_seconds=15 * 60,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def rattrapage_activitywatch(
    context: dg.SensorEvaluationContext, activitywatch: ActivityWatchResource
):
    now = _maintenant()
    a_lancer, nb_manquantes = journees_a_lancer(
        context, RAW_AW_KEY, ingestion_aw_job.name, daily_partitions, now
    )
    if not nb_manquantes:
        return dg.SkipReason("Toutes les journées terminées sont ingérées.")
    if not a_lancer:
        return dg.SkipReason(
            f"{nb_manquantes} journée(s) manquante(s), en cours ou déjà tentée(s) aujourd'hui."
        )
    if not activitywatch.is_up():
        return dg.SkipReason("ActivityWatch injoignable, nouvel essai au prochain passage.")
    return _demandes(a_lancer, now)


@dg.sensor(
    job=ingestion_garmin_job,
    minimum_interval_seconds=15 * 60,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def rattrapage_garmin(context: dg.SensorEvaluationContext, garmin: GarminResource):
    if not garmin.tokens_presents():
        return dg.SkipReason("Pas de token Garmin : lancer `make garmin-login`.")
    now = _maintenant()
    a_lancer, _ = journees_a_lancer(
        context,
        RAW_GARMIN_KEY,
        ingestion_garmin_job.name,
        garmin_partitions,
        now,
        jours_reprise=GARMIN_JOURS_REPRISE,
    )
    if not a_lancer:
        return dg.SkipReason("Rien à ingérer pour l'instant.")
    return _demandes(a_lancer, now)


@dg.sensor(
    job=ingestion_android_job,
    minimum_interval_seconds=15 * 60,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def rattrapage_android(context: dg.SensorEvaluationContext, android_sync: AndroidSyncResource):
    if not android_sync.est_disponible():
        return dg.SkipReason(
            "Pas de base Android : téléphone pas synchronisé ou ANDROID_SYNC_DIR non renseigné."
        )
    now = _maintenant()
    a_lancer, _ = journees_a_lancer(
        context,
        RAW_ANDROID_KEY,
        ingestion_android_job.name,
        daily_partitions,
        now,
        jours_reprise=ANDROID_JOURS_REPRISE,
    )
    if not a_lancer:
        return dg.SkipReason("Rien à ingérer pour l'instant.")
    return _demandes(a_lancer, now)


@dg.sensor(
    job=dbt_job,
    minimum_interval_seconds=5 * 60,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def dbt_apres_ingestion(context: dg.SensorEvaluationContext):
    evts = [context.instance.get_latest_materialization_event(k) for k, _ in INGESTIONS]
    timestamps = [e.timestamp for e in evts if e is not None]
    if not timestamps:
        return dg.SkipReason("Aucune donnée brute pour l'instant.")
    dernier_id = str(max(timestamps))
    if context.cursor == dernier_id:
        return dg.SkipReason("Pas de nouvelle donnée brute depuis le dernier dbt build.")
    for _, job in INGESTIONS:
        if context.instance.get_runs(
            filters=dg.RunsFilter(job_name=job.name, statuses=EN_COURS), limit=1
        ):
            return dg.SkipReason(f"Ingestion en cours ({job.name}), dbt attendra la fin.")

    context.update_cursor(dernier_id)
    return dg.RunRequest(run_key=f"dbt-{dernier_id}")
