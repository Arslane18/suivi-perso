"""Modèles dbt (DuckDB) exposés comme assets Dagster."""

import os
from collections.abc import Mapping
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from suivi_perso import config

# dbt lit ces variables dans profiles.yml / sources.yml.
os.environ.setdefault("SUIVI_DATA_DIR", str(config.DATA_DIR))
os.environ.setdefault("SUIVI_TIMEZONE", config.TIMEZONE)

dbt_project = DbtProject(
    project_dir=config.DBT_PROJECT_DIR,
    profiles_dir=config.DBT_PROJECT_DIR,
)
# Sous `dagster dev`, le manifest est (re)généré automatiquement.
# En service systemd, il est produit par `dbt parse` dans ExecStartPre.
dbt_project.prepare_if_dev()


class Translator(DagsterDbtTranslator):
    """Groupe Dagster = couche dbt (dossier du modèle) ; seeds = référentiels."""

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        if dbt_resource_props["resource_type"] == "seed":
            return "referentiels"
        fqn = dbt_resource_props.get("fqn", [])
        return fqn[1] if len(fqn) > 2 else "dbt"


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    dagster_dbt_translator=Translator(),
)
def dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    config.WAREHOUSE_PATH.parent.mkdir(parents=True, exist_ok=True)
    yield from dbt.cli(["build"], context=context).stream()
