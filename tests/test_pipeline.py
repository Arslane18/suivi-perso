"""Test de bout en bout : faux ActivityWatch → Parquet → dbt build → DuckDB."""

from datetime import date

import dagster as dg
import duckdb
import pytest
from dagster_dbt import DbtCliResource

from suivi_perso import config
from suivi_perso.assets.activitywatch import SOURCE, raw_activitywatch_events
from suivi_perso.assets.activitywatch_android import raw_activitywatch_android_events
from suivi_perso.assets.dbt import dbt_models, dbt_project
from suivi_perso.definitions import defs
from suivi_perso.sources.activitywatch import ActivityWatchResource
from suivi_perso.sources.activitywatch_android import AndroidSyncResource
from suivi_perso.utils import chemin_evenements
from tests.fake_activitywatch import serve
from tests.fake_android_sync import HOSTNAME as HOSTNAME_TELEPHONE
from tests.fake_android_sync import ecrire_base

JOURS = [date(2026, 11, 10), date(2026, 11, 11), date(2026, 11, 12)]


@pytest.fixture(scope="module")
def entrepot(tmp_path_factory):
    sync_dir = tmp_path_factory.mktemp("android-sync")
    ecrire_base(sync_dir, JOURS)
    android = AndroidSyncResource(sync_dir=str(sync_dir))
    for d in JOURS:
        assert dg.materialize(
            [raw_activitywatch_android_events],
            partition_key=d.isoformat(),
            resources={"android_sync": android},
        ).success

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
        "rattrapage_android",
        "rattrapage_garmin",
        "dbt_apres_ingestion",
    }


def test_fichier_par_partition(entrepot):
    assert chemin_evenements(SOURCE, "2026-11-11").exists()


APPLICATIONS = (
    "marts.fct_activitywatch_application f "
    "join marts.dim_application a using (application_id) "
    "join marts.dim_categorie c using (categorie_id) "
    "join marts.dim_appareil p using (appareil_id)"
)
WEB = (
    "marts.fct_activitywatch_web f "
    "join marts.dim_domaine d using (domaine_id) "
    "join marts.dim_appareil p using (appareil_id)"
)


def test_journee_complete(entrepot):
    # Journée du 11 : dev 120, navigateur 50 (11:00-11:50 présent),
    # jeu inconnu 90 (00:00-00:30 de la soirée du 10, puis 23:00-minuit)
    minutes = dict(
        entrepot.execute(
            f"select c.nom_categorie, sum(f.minutes_actives) from {APPLICATIONS} "
            "where f.journee = '2026-11-11' and p.hostname = 'pc-test' group by 1"
        ).fetchall()
    )
    assert minutes == {"dev": 120.0, "navigateur": 50.0, "autre": 90.0}


def test_jeu_a_cheval_sur_minuit_est_reparti_entre_les_deux_journees(entrepot):
    bornes = entrepot.execute(
        "select strftime(min(debut_local), '%Y-%m-%d %H:%M'), "
        "strftime(max(fin_local), '%Y-%m-%d %H:%M') "
        "from intermediate.int_activitywatch__fenetres_actives "
        "where journee = '2026-11-11' and hostname = 'pc-test'"
    ).fetchone()
    assert bornes == ("2026-11-11 00:00", "2026-11-12 00:00")


def test_onglet_en_arriere_plan_ignore(entrepot):
    # L'onglet YouTube de 23h tourne derrière le jeu : seuls les 40 min du matin comptent.
    minutes = entrepot.execute(
        f"select sum(f.minutes_actives) from {WEB} "
        "where f.journee = '2026-11-11' and d.domaine = 'youtube.com' and p.hostname = 'pc-test'"
    ).fetchone()[0]
    assert minutes == 40.0


def test_application_inconnue_en_autre(entrepot):
    cat = entrepot.execute(
        f"select c.nom_categorie from {APPLICATIONS} "
        "where a.nom_application = 'EldenRing.exe' limit 1"
    ).fetchone()[0]
    assert cat == "autre"


def test_chaque_evenement_a_un_appareil(entrepot):
    appareils = {
        r[0]
        for r in entrepot.execute(
            "select distinct appareil from staging.stg_activitywatch__events"
        ).fetchall()
    }
    assert appareils == {"pc", "telephone"}


def test_temps_d_ecran_par_appareil(entrepot):
    # 11/11 téléphone : Chrome 30 + Instagram 15 + Discord 10 (soir) + 20 (reste de la veille).
    par_appareil = dict(
        entrepot.execute(
            f"select p.hostname, sum(f.minutes_actives) from {APPLICATIONS} "
            "where f.journee = '2026-11-11' group by 1"
        ).fetchall()
    )
    assert par_appareil == {"pc-test": 260.0, HOSTNAME_TELEPHONE: 75.0}


def test_applications_du_telephone_sont_categorisees(entrepot):
    categories = dict(
        entrepot.execute(
            f"select a.nom_application, c.nom_categorie from {APPLICATIONS} "
            "where p.hostname = ? group by all",
            [HOSTNAME_TELEPHONE],
        ).fetchall()
    )
    assert categories == {
        "Chrome": "navigateur",
        "Instagram": "reseaux_sociaux",
        "Discord": "reseaux_sociaux",
    }


def test_web_du_telephone_url_sans_schema_et_hors_prive(entrepot):
    # « youtube.com/watch » (sans https://) donne bien le domaine ; l'onglet privé est exclu.
    lignes = entrepot.execute(
        f"select d.domaine, f.minutes_actives from {WEB} "
        "where p.hostname = ? and f.journee = '2026-11-11'",
        [HOSTNAME_TELEPHONE],
    ).fetchall()
    assert lignes == [("youtube.com", 20.0)]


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


def test_dim_appareil_une_ligne_par_hostname(entrepot):
    hostnames = [
        r[0]
        for r in entrepot.execute(
            "select hostname from marts.dim_appareil order by hostname"
        ).fetchall()
    ]
    assert hostnames == ["pc-test", HOSTNAME_TELEPHONE]


def test_dim_application_porte_la_categorie(entrepot):
    categories = dict(
        entrepot.execute(
            "select a.application_cle, c.nom_categorie from marts.dim_application a "
            "join marts.dim_categorie c using (categorie_id) "
            "where a.application_cle in ('code.exe', 'brave.exe', 'eldenring.exe', 'instagram')"
        ).fetchall()
    )
    assert categories == {
        "code.exe": "dev",
        "brave.exe": "navigateur",
        "eldenring.exe": "autre",
        "instagram": "reseaux_sociaux",
    }


def test_dim_domaine_porte_la_categorie_et_ignore_le_prive(entrepot):
    categories = dict(
        entrepot.execute(
            "select d.domaine, c.nom_categorie from marts.dim_domaine d "
            "join marts.dim_categorie c using (categorie_id)"
        ).fetchall()
    )
    assert categories["youtube.com"] == "video"
    assert categories["github.com"] == "dev"
    assert "secret.example" not in categories


def test_fct_application_temps_par_appareil_et_application(entrepot):
    minutes = dict(
        entrepot.execute(
            "select a.application_cle, f.minutes_actives "
            "from marts.fct_activitywatch_application f "
            "join marts.dim_application a using (application_id) "
            "join marts.dim_appareil p using (appareil_id) "
            "where f.journee = '2026-11-11' and p.hostname = 'pc-test'"
        ).fetchall()
    )
    assert minutes == {"code.exe": 120.0, "brave.exe": 50.0, "eldenring.exe": 90.0}
