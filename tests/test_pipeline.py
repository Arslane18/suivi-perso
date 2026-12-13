"""Test de bout en bout : faux ActivityWatch → Parquet → dbt build → DuckDB."""

from datetime import date

import dagster as dg
import duckdb
import pytest
from dagster_dbt import DbtCliResource

from suivi_perso import config
from suivi_perso.assets.activitywatch import SOURCE, raw_activitywatch_events
from suivi_perso.assets.dbt import dbt_models, dbt_project
from suivi_perso.definitions import defs
from suivi_perso.sources.activitywatch import ActivityWatchResource
from suivi_perso.utils import chemin_evenements
from tests.fake_activitywatch import serve

JOURS = [date(2026, 11, 10), date(2026, 11, 11), date(2026, 11, 12)]


@pytest.fixture(scope="module")
def entrepot():
    server, url = serve(JOURS)
    aw = ActivityWatchResource(base_url=url)
    for d in JOURS:
        res = dg.materialize(
            [raw_activitywatch_events],
            partition_key=d.isoformat(),
            resources={"activitywatch": aw},
        )
        assert res.success
    # Réingestion d'une journée : doit remplacer, pas dupliquer.
    assert dg.materialize(
        [raw_activitywatch_events],
        partition_key="2026-11-11",
        resources={"activitywatch": aw},
    ).success
    server.shutdown()

    res = dg.materialize([dbt_models], resources={"dbt": DbtCliResource(project_dir=dbt_project)})
    assert res.success
    con = duckdb.connect(str(config.WAREHOUSE_PATH), read_only=True)
    yield con
    con.close()


def test_definitions_chargent():
    defs.get_repository_def().get_all_jobs()  # lève si incohérent
    assert {s.name for s in defs.sensors} == {
        "rattrapage_activitywatch",
        "rattrapage_garmin",
        "dbt_apres_ingestion",
    }


def test_fichier_par_partition(entrepot):
    assert chemin_evenements(SOURCE, "2026-11-11").exists()


def test_journee_complete(entrepot):
    # Journée du 11 : dev 120, navigateur 50 (11:00-11:50 présent),
    # jeu 90 (00:00-00:30 de la soirée du 10, puis 23:00-minuit)
    row = entrepot.execute(
        "select minutes_actives, minutes_dev, minutes_navigateur, minutes_youtube "
        "from marts.fct_journee_pc where journee = '2026-11-11'"
    ).fetchone()
    assert row == (260.0, 120.0, 50.0, 40.0)


def test_jeu_a_cheval_sur_minuit_est_reparti_entre_les_deux_journees(entrepot):
    bornes = entrepot.execute(
        "select strftime(premiere_activite, '%Y-%m-%d %H:%M'), "
        "strftime(derniere_activite, '%Y-%m-%d %H:%M') "
        "from marts.fct_journee_pc where journee = '2026-11-11'"
    ).fetchone()
    assert bornes == ("2026-11-11 00:00", "2026-11-12 00:00")


def test_onglet_en_arriere_plan_ignore(entrepot):
    # L'onglet YouTube de 23h tourne derrière le jeu : seuls les 40 min du matin comptent.
    minutes = entrepot.execute(
        "select sum(minutes_actives) from marts.fct_temps_web_domaine_jour "
        "where journee = '2026-11-11' and domaine = 'youtube.com'"
    ).fetchone()[0]
    assert minutes == 40.0


def test_application_inconnue_en_autre(entrepot):
    cat = entrepot.execute(
        "select categorie from marts.fct_temps_ecran_app_jour "
        "where application = 'EldenRing.exe' limit 1"
    ).fetchone()[0]
    assert cat == "autre"


def test_calendrier_sans_trou_ni_doublon(entrepot):
    nb, distincts, attendus = entrepot.execute(
        "select count(*), count(distinct journee), "
        "date_diff('day', min(journee), max(journee)) + 1 from marts.dim_calendrier"
    ).fetchone()
    assert nb == distincts == attendus


def test_calendrier_attributs_d_une_journee(entrepot):
    row = entrepot.execute(
        "select nom_jour, jour_semaine, est_weekend, nom_mois, annee_iso, semaine_iso "
        "from marts.dim_calendrier where journee = '2027-01-01'"
    ).fetchone()
    # Le 1er janvier 2027 appartient encore à la semaine ISO 53 de 2026.
    assert row == ("vendredi", 5, False, "janvier", 2026, 53)


def test_calendrier_jours_feries_francais(entrepot):
    feries = dict(
        entrepot.execute(
            "select strftime(journee, '%m-%d'), nom_jour_ferie from marts.dim_calendrier "
            "where annee = 2026 and est_jour_ferie"
        ).fetchall()
    )
    assert len(feries) == 11
    assert feries["04-06"] == "Lundi de Pâques"
    assert feries["05-14"] == "Ascension"
    assert feries["05-25"] == "Lundi de Pentecôte"
    assert feries["11-11"] == "Armistice 1918"
