"""Point d'entrée Dagster : `dagster dev -m suivi_perso.definitions`."""

import dagster as dg
from dagster_dbt import DbtCliResource

from suivi_perso import config
from suivi_perso.assets.activitywatch import raw_activitywatch_events
from suivi_perso.assets.activitywatch_android import raw_activitywatch_android_events
from suivi_perso.assets.dbt import dbt_models, dbt_project
from suivi_perso.assets.garmin import raw_garmin
from suivi_perso.assets.jeux import raw_igdb_jeux
from suivi_perso.sensors import (
    dbt_apres_ingestion,
    dbt_job,
    ingestion_android_job,
    ingestion_aw_job,
    ingestion_garmin_job,
    rattrapage_activitywatch,
    rattrapage_android,
    rattrapage_garmin,
)
from suivi_perso.sources.activitywatch import ActivityWatchResource
from suivi_perso.sources.activitywatch_android import AndroidSyncResource
from suivi_perso.sources.garmin import GarminResource
from suivi_perso.sources.igdb import IgdbResource

defs = dg.Definitions(
    assets=[
        raw_activitywatch_events,
        raw_activitywatch_android_events,
        raw_garmin,
        raw_igdb_jeux,
        dbt_models,
    ],
    jobs=[ingestion_aw_job, ingestion_android_job, ingestion_garmin_job, dbt_job],
    sensors=[
        rattrapage_activitywatch,
        rattrapage_android,
        rattrapage_garmin,
        dbt_apres_ingestion,
    ],
    resources={
        "activitywatch": ActivityWatchResource(base_url=config.AW_BASE_URL),
        "android_sync": AndroidSyncResource(sync_dir=config.ANDROID_SYNC_DIR),
        "garmin": GarminResource(tokenstore=str(config.GARMIN_TOKENSTORE)),
        "igdb": IgdbResource(secrets_path=str(config.IGDB_SECRETS)),
        "dbt": DbtCliResource(project_dir=dbt_project),
    },
)
