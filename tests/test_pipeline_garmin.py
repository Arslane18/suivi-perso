"""Bout en bout Garmin : faux relevés → Parquet → dbt build → marts."""

from datetime import UTC, date, datetime

import dagster as dg
import duckdb
import pytest
from dagster_dbt import DbtCliResource

from suivi_perso import config
from suivi_perso.assets.activitywatch import raw_activitywatch_events
from suivi_perso.assets.dbt import dbt_models, dbt_project
from suivi_perso.assets.garmin import ecrire_partition, raw_garmin
from suivi_perso.sources.activitywatch import ActivityWatchResource
from tests.fake_activitywatch import serve
from tests.fake_garmin import JOURS, NUIT_HEURE_HIVER, FauxGarmin, releve_synthetique


@pytest.fixture(scope="module")
def entrepot():
    # dbt build lit aussi la source ActivityWatch : une journée suffit (hors des
    # journées vérifiées par test_pipeline.py), pour ne pas dépendre de l'ordre des tests.
    server, url = serve([date(2026, 11, 20)])
    assert dg.materialize(
        [raw_activitywatch_events],
        partition_key="2026-11-20",
        resources={"activitywatch": ActivityWatchResource(base_url=url)},
    ).success
    server.shutdown()

    for jour in [*JOURS, JOURS[0]]:  # le 10 deux fois : remplacer, pas dupliquer
        assert dg.materialize(
            [raw_garmin], partition_key=jour.isoformat(), resources={"garmin": FauxGarmin()}
        ).success
    ecrire_partition(NUIT_HEURE_HIVER, releve_synthetique(NUIT_HEURE_HIVER), datetime.now(UTC))

    res = dg.materialize([dbt_models], resources={"dbt": DbtCliResource(project_dir=dbt_project)})
    assert res.success
    con = duckdb.connect(str(config.WAREHOUSE_PATH), read_only=True)
    yield con
    con.close()


def test_nuit_rattachee_au_jour_du_reveil_apres_un_coucher_tardif(entrepot):
    row = entrepot.execute(
        "select journee, strftime(heure_coucher, '%Y-%m-%d %H:%M'), minutes_sommeil "
        "from marts.fct_sommeil_nuit where journee = '2026-11-11'"
    ).fetchone()
    assert row == (date(2026, 11, 11), "2026-11-11 01:30", 400.0)


def test_nuit_classique(entrepot):
    row = entrepot.execute(
        "select journee, strftime(heure_coucher, '%H:%M'), strftime(heure_lever, '%H:%M'), "
        "minutes_sommeil, score_sommeil "
        "from marts.fct_sommeil_nuit where journee = '2026-11-10'"
    ).fetchone()
    assert row == (date(2026, 11, 10), "23:30", "07:00", 420.0, 80)


def test_nuit_du_passage_a_l_heure_d_hiver_dure_une_heure_de_plus(entrepot):
    row = entrepot.execute(
        "select strftime(heure_coucher, '%H:%M'), strftime(heure_lever, '%H:%M'), "
        "minutes_nuit, minutes_sommeil "
        f"from marts.fct_sommeil_nuit where journee = '{NUIT_HEURE_HIVER}'"
    ).fetchone()
    assert row == ("23:30", "07:30", 540.0, 520.0)


def test_montre_pas_portee_absente_des_marts(entrepot):
    for table in ["fct_sommeil_nuit", "fct_sante_jour"]:
        n = entrepot.execute(
            f"select count(*) from marts.{table} where journee = '2026-11-12'"
        ).fetchone()[0]
        assert n == 0, table


def test_activite_en_heure_locale_sans_doublon(entrepot):
    rows = entrepot.execute(
        "select f.journee, strftime(f.debut_local, '%H:%M'), a.nom_type_activite, "
        "s.nom_type_seance, f.minutes, f.distance_km "
        "from marts.fct_activite_sportive f "
        "join marts.dim_type_activite a using (type_activite_id) "
        "left join marts.dim_type_seance s using (type_seance_id) "
        "order by f.journee"
    ).fetchall()
    assert rows == [
        (date(2026, 11, 10), "18:00", "course", "Tempo", 45.0, 7.5),
        # Code Garmin gardé tel quel s'il n'est pas traduit ; pas de type de séance.
        (date(2026, 11, 11), "12:00", "bouldering", None, 30.0, None),
    ]


def test_resume_jour_stress_inconnu_en_null(entrepot):
    row = entrepot.execute(
        "select pas, calories_actives, calories_repos, stress_moyen "
        "from marts.fct_sante_jour where journee = '2026-11-11'"
    ).fetchone()
    assert row == (10000, 500, 1700, None)


def test_fc_repos_seulement_dans_la_sante_du_jour(entrepot):
    tables = entrepot.execute(
        "select table_name from information_schema.columns "
        "where table_schema = 'marts' and column_name = 'fc_repos'"
    ).fetchall()
    assert tables == [("fct_sante_jour",)]


def test_nuit_porte_les_moments_agites_sans_les_phases(entrepot):
    row = entrepot.execute(
        "select minutes_nuit, nb_moments_agites from marts.fct_sommeil_nuit "
        "where journee = '2026-11-10'"
    ).fetchone()
    assert row == (450.0, 25)
    colonnes = {
        r[0]
        for r in entrepot.execute(
            "select column_name from information_schema.columns "
            "where table_schema = 'marts' and table_name = 'fct_sommeil_nuit'"
        ).fetchall()
    }
    assert not colonnes & {"minutes_profond", "minutes_leger", "minutes_paradoxal", "minutes_eveil"}


def test_une_ligne_par_nuit_et_par_phase(entrepot):
    phases = dict(
        entrepot.execute(
            "select d.nom_phase, f.minutes from marts.fct_sommeil_phase f "
            "join marts.dim_phase_sommeil d using (phase_id) where f.journee = '2026-11-10'"
        ).fetchall()
    )
    assert phases == {"profond": 90.0, "léger": 210.0, "paradoxal": 120.0, "éveil": 30.0}


def test_sante_du_jour_limitee_aux_colonnes_du_modele(entrepot):
    colonnes = [
        r[0]
        for r in entrepot.execute(
            "select column_name from information_schema.columns "
            "where table_schema = 'marts' and table_name = 'fct_sante_jour' "
            "order by ordinal_position"
        ).fetchall()
    ]
    assert colonnes == [
        "journee",
        "pas",
        "fc_repos",
        "etages_montes",
        "calories_actives",
        "calories_repos",
        "stress_moyen",
    ]
