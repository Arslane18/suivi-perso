"""Garmin : client (sans réseau), écriture brute, sensor de rattrapage."""

from datetime import datetime
from zoneinfo import ZoneInfo

import dagster as dg
import pyarrow.parquet as pq
import pytest
from garminconnect import GarminConnectNotFoundError

from suivi_perso.assets.garmin import (
    garmin_partitions,
    partition_path,
    raw_garmin,
    releve_vers_lignes,
)
from suivi_perso.garmin_client import GarminNonConnecte, GarminResource
from suivi_perso.sensors import (
    RAW_GARMIN_KEY,
    dbt_apres_ingestion,
    ingestion_garmin_job,
    journees_a_lancer,
    rattrapage_garmin,
)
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
    table = pq.read_table(partition_path("2026-11-10"))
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
