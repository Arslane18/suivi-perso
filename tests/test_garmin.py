"""Garmin : client (sans réseau), écriture brute, sensor de rattrapage."""

import json
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import dagster as dg
import pyarrow.parquet as pq
import pytest
from dagster._core.storage.tags import RUN_KEY_TAG
from garminconnect import Garmin, GarminConnectConnectionError, GarminConnectNotFoundError

from suivi_perso import config
from suivi_perso.assets.garmin import (
    NOM_FICHIER,
    SOURCE,
    ecrire_partition,
    raw_garmin,
    releve_vers_lignes,
)
from suivi_perso.definitions import defs
from suivi_perso.partitions import garmin_partitions
from suivi_perso.sensors import (
    RAW_GARMIN_KEY,
    _demandes,
    dbt_apres_ingestion,
    ingestion_aw_job,
    ingestion_garmin_job,
    journees_a_lancer,
    rattrapage_garmin,
)
from suivi_perso.sources.garmin import GarminNonConnecte, GarminResource, ReleveGarmin
from suivi_perso.utils import chemin_partition
from tests.fake_garmin import FauxGarmin, releve_synthetique

PARIS = ZoneInfo("Europe/Paris")


class _ClientBouchon:
    """Imite garminconnect.Garmin : une activité de la veille revient dans la réponse."""

    def get_activities_by_date(self, debut, fin):
        return [
            {"activityId": 1, "startTimeLocal": "2026-11-10 08:00:00"},
            {"activityId": 2, "startTimeLocal": "2026-11-09 23:50:00"},
        ]

    def get_sleep_data(self, jour):
        raise GarminConnectNotFoundError("pas de nuit")

    def get_user_summary(self, jour):
        return {"totalSteps": 1}


def test_releve_garde_les_activites_du_jour_et_tolere_l_absence(monkeypatch):
    monkeypatch.setattr(GarminResource, "_client", lambda self: _ClientBouchon())
    releve = GarminResource(tokenstore="/x").releve_journee("2026-11-10")
    assert [a["activityId"] for a in releve.activites] == [1]
    assert releve.sommeil is None
    assert releve.resume_jour == {"totalSteps": 1}


def _brancher_vrai_client(monkeypatch, connectapi) -> None:
    """Vraie classe `Garmin`, sans réseau : seule la couche HTTP est remplacée."""
    client = Garmin()
    client.display_name = "synthetique"
    monkeypatch.setattr(client, "connectapi", connectapi)
    monkeypatch.setattr(GarminResource, "_client", lambda self: client)


def test_resume_vide_n_est_pas_un_echec(monkeypatch):
    # Réponse vide (ou 204) : la lib lève une erreur « de connexion » pour le résumé.
    _brancher_vrai_client(monkeypatch, lambda path, **_: [] if "activitylist" in path else {})
    releve = GarminResource(tokenstore="/x").releve_journee("2026-11-10")
    assert releve.resume_jour is None
    assert releve.activites == []


def test_une_vraie_erreur_sur_le_resume_remonte(monkeypatch):
    def connectapi(path, **_):
        if "usersummary" in path:
            raise GarminConnectConnectionError("API Error 503")
        return [] if "activitylist" in path else {}

    _brancher_vrai_client(monkeypatch, connectapi)
    with pytest.raises(GarminConnectConnectionError, match="503"):
        GarminResource(tokenstore="/x").releve_journee("2026-11-10")


def test_une_erreur_sur_les_activites_remonte(monkeypatch):
    # « Aucune activité » est une liste vide : un 404 ne doit pas passer pour ça,
    # sinon une reprise effacerait les activités déjà ingérées.
    def connectapi(path, **_):
        if "activitylist" in path:
            raise GarminConnectNotFoundError("404")
        return {"totalSteps": 1}

    _brancher_vrai_client(monkeypatch, connectapi)
    with pytest.raises(GarminConnectNotFoundError):
        GarminResource(tokenstore="/x").releve_journee("2026-11-10")


@pytest.fixture
def lac_isole(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "LAKE_DIR", tmp_path)


def _lignes_ecrites(jour: str) -> dict[str, dict]:
    lignes = pq.ParquetFile(chemin_partition(SOURCE, jour, NOM_FICHIER)).read().to_pylist()
    return {ligne["type_enregistrement"]: ligne for ligne in lignes}


@pytest.mark.parametrize(
    "sommeil_vide",
    [None, {}, releve_synthetique("2026-11-12").sommeil],
    ids=["absent", "reponse_vide", "nuit_vide"],
)
def test_une_reprise_vide_conserve_sommeil_et_resume(lac_isole, sommeil_vide):
    jour = "2026-11-10"
    avant = datetime(2026, 11, 11, 8, tzinfo=PARIS)
    apres = avant + timedelta(days=1)
    complet = releve_synthetique(jour)
    ecrire_partition(jour, complet, avant)

    reprise = ReleveGarmin(jour, sommeil_vide, None, complet.activites)
    nb, conserves = ecrire_partition(jour, reprise, apres)

    assert nb == 3
    assert sorted(conserves) == ["resume_jour", "sommeil"]
    lignes = _lignes_ecrites(jour)
    assert json.loads(lignes["sommeil"]["data"]) == complet.sommeil
    assert lignes["sommeil"]["extracted_at"] == avant
    assert lignes["activite"]["extracted_at"] == apres


def test_une_reprise_remplie_remplace_et_propage_les_suppressions(lac_isole):
    jour = "2026-11-10"
    complet = releve_synthetique(jour)
    ecrire_partition(jour, complet, datetime(2026, 11, 11, 8, tzinfo=PARIS))

    resume = {**complet.resume_jour, "totalSteps": 12000}
    reprise = ReleveGarmin(jour, complet.sommeil, resume, activites=[])
    nb, conserves = ecrire_partition(jour, reprise, datetime(2026, 11, 12, 8, tzinfo=PARIS))

    assert (nb, conserves) == (2, [])
    lignes = _lignes_ecrites(jour)
    assert "activite" not in lignes
    assert json.loads(lignes["resume_jour"]["data"])["totalSteps"] == 12000


def test_premiere_ingestion_entierement_vide(lac_isole):
    jour = "2026-11-12"
    releve = ReleveGarmin(jour, None, None)
    assert ecrire_partition(jour, releve, datetime(2026, 11, 13, tzinfo=PARIS)) == (0, [])
    assert _lignes_ecrites(jour) == {}


def test_sans_token_erreur_explicite(tmp_path):
    ressource = GarminResource(tokenstore=str(tmp_path / "absent"))
    assert not ressource.tokens_presents()
    with pytest.raises(GarminNonConnecte, match="garmin-login"):
        ressource.releve_journee("2026-11-10")


def test_releve_vers_lignes_ignore_le_vide():
    types = [t for t, _, _ in releve_vers_lignes(releve_synthetique("2026-11-10"))]
    assert types == ["sommeil", "resume_jour", "activite"]
    # Journée sans montre : seul le dailySleepDTO vide est conservé (filtré en staging).
    assert [t for t, _, _ in releve_vers_lignes(releve_synthetique("2026-11-12"))] == ["sommeil"]


def test_asset_ecrit_une_partition_idempotente():
    for _ in range(2):
        assert dg.materialize(
            [raw_garmin], partition_key="2026-11-10", resources={"garmin": FauxGarmin()}
        ).success
    table = pq.read_table(chemin_partition(SOURCE, "2026-11-10", NOM_FICHIER))
    assert table.num_rows == 3


def test_asset_sans_token_echoue_sans_retenter(tmp_path):
    res = dg.materialize(
        [raw_garmin],
        partition_key="2026-11-10",
        resources={"garmin": GarminResource(tokenstore=str(tmp_path))},
        raise_on_error=False,
    )
    assert not res.success
    echecs = [e for e in res.all_events if e.event_type_value == "STEP_FAILURE"]
    assert "garmin-login" in echecs[0].event_specific_data.error.message
    assert not [e for e in res.all_events if e.event_type_value == "STEP_UP_FOR_RETRY"]


def test_rattrapage_saute_sans_token(tmp_path):
    with dg.instance_for_test() as instance:
        ctx = dg.build_sensor_context(
            instance=instance, resources={"garmin": GarminResource(tokenstore=str(tmp_path))}
        )
        result = rattrapage_garmin(ctx)
        assert isinstance(result, dg.SkipReason)
        assert "garmin-login" in result.skip_message


def test_manquantes_d_abord_puis_reprise_des_derniers_jours():
    with dg.instance_for_test() as instance:
        for p in ["2026-11-01", "2026-11-02"]:
            dg.materialize(
                [raw_garmin],
                partition_key=p,
                resources={"garmin": FauxGarmin()},
                instance=instance,
            )
        ctx = dg.build_sensor_context(instance=instance)
        # Le 05/11 à midi, les journées closes sont 01 → 04.
        now = datetime(2026, 11, 5, 12, tzinfo=PARIS)
        a_lancer, nb_manquantes = journees_a_lancer(
            ctx, RAW_GARMIN_KEY, ingestion_garmin_job.name, garmin_partitions, now, jours_reprise=3
        )
        assert nb_manquantes == 2
        assert a_lancer == ["2026-11-03", "2026-11-04", "2026-11-02"]


def _simuler_echecs(instance, job_name: str, demandes) -> None:
    """Comme le daemon : un run (ici en échec) par demande, marqué de son run_key."""
    job = defs.resolve_job_def(job_name)
    for demande in demandes:
        instance.create_run_for_job(
            job,
            status=dg.DagsterRunStatus.FAILURE,
            tags={RUN_KEY_TAG: demande.run_key, "dagster/partition": demande.partition_key},
        )


def test_des_journees_en_echec_ne_bloquent_pas_les_suivantes():
    with dg.instance_for_test() as instance:
        dg.materialize(
            [raw_garmin],
            partition_key="2026-11-24",
            resources={"garmin": FauxGarmin()},
            instance=instance,
        )
        ctx = dg.build_sensor_context(instance=instance)
        midi = datetime(2026, 11, 25, 12, tzinfo=PARIS)

        def a_lancer(now: datetime) -> list[str]:
            return journees_a_lancer(
                ctx,
                RAW_GARMIN_KEY,
                ingestion_garmin_job.name,
                garmin_partitions,
                now,
                jours_reprise=3,
            )[0]

        premieres = a_lancer(midi)
        assert premieres == [f"2026-11-{j:02d}" for j in range(1, 15)]

        # Les run_keys de l'autre source ont la même forme : ils ne comptent pas.
        demandes = _demandes(premieres, midi).run_requests
        _simuler_echecs(instance, ingestion_aw_job.name, demandes)
        assert a_lancer(midi) == premieres

        # 15 → 23 manquantes, puis la reprise du 24 : tout le monde a son tour.
        _simuler_echecs(instance, ingestion_garmin_job.name, demandes)
        suivantes = a_lancer(midi)
        assert suivantes == [f"2026-11-{j:02d}" for j in range(15, 25)]

        _simuler_echecs(
            instance, ingestion_garmin_job.name, _demandes(suivantes, midi).run_requests
        )
        assert a_lancer(midi) == []
        # Le lendemain, les échecs sont retentés.
        assert a_lancer(midi + timedelta(days=1)) == premieres


def test_dbt_se_declenche_aussi_apres_garmin():
    with dg.instance_for_test() as instance:
        dg.materialize(
            [raw_garmin],
            partition_key="2026-11-10",
            resources={"garmin": FauxGarmin()},
            instance=instance,
        )
        ctx = dg.build_sensor_context(instance=instance)
        assert isinstance(dbt_apres_ingestion(ctx), dg.RunRequest)
