"""Point d'entrée Dagster : `dagster dev -m suivi_perso.definitions`."""

import dagster as dg
from dagster_dbt import DbtCliResource

from suivi_perso import config
from suivi_perso.assets.activitywatch import raw_activitywatch_events
from suivi_perso.assets.dbt import dbt_models, dbt_project
from suivi_perso.resources import ActivityWatchResource
from suivi_perso.sensors import (
    dbt_apres_ingestion,
    dbt_job,
    ingestion_aw_job,
    rattrapage_activitywatch,
)

defs = dg.Definitions(
    assets=[raw_activitywatch_events, dbt_models],
    jobs=[ingestion_aw_job, dbt_job],
    sensors=[rattrapage_activitywatch, dbt_apres_ingestion],
    resources={
        "activitywatch": ActivityWatchResource(base_url=config.AW_BASE_URL),
        "dbt": DbtCliResource(project_dir=dbt_project),
    },
)
