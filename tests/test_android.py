"""Ingestion ActivityWatch Android : base SQLite synchronisée → Parquet, et sensor de rattrapage."""

from datetime import date

import dagster as dg
import duckdb
import pyarrow.parquet as pq
import pytest

from suivi_perso.assets.activitywatch_android import SOURCE, raw_activitywatch_android_events
from suivi_perso.evenements_activitywatch import RAW_SCHEMA
from suivi_perso.sensors import rattrapage_android
from suivi_perso.sources.activitywatch_android import AndroidSyncResource
from suivi_perso.utils import chemin_evenements
from tests.fake_android_sync import HOSTNAME, ecrire_base

JOURS = [date(2026, 11, 10), date(2026, 11, 11)]


@pytest.fixture
def sync_dir(tmp_path):
    ecrire_base(tmp_path, JOURS)
    return tmp_path


def _materialiser(sync_dir, jour: str, instance=None, **kwargs):
    return dg.materialize(
        [raw_activitywatch_android_events],
        partition_key=jour,
        resources={"android_sync": AndroidSyncResource(sync_dir=str(sync_dir))},
        instance=instance,
        **kwargs,
    )


def _lignes(jour: str) -> list[dict]:
    return pq.read_table(chemin_evenements(SOURCE, jour)).to_pylist()


def test_ecrit_un_parquet_au_schema_brut(sync_dir):
    assert _materialiser(sync_dir, "2026-11-10").success
    table = pq.read_table(chemin_evenements(SOURCE, "2026-11-10"))
    assert table.schema.equals(RAW_SCHEMA)
    assert {r["hostname"] for r in table.to_pylist()} == {HOSTNAME}


def test_tous_les_buckets_utiles_sont_ingeres(sync_dir):
    _materialiser(sync_dir, "2026-11-10")
    types = {r["bucket_type"] for r in _lignes("2026-11-10")}
    assert types == {"currentwindow", "web.tab.current", "os.lockscreen.unlocks"}


def test_evenement_a_cheval_sur_minuit_est_decoupe(sync_dir):
    _materialiser(sync_dir, "2026-11-10")
    _materialiser(sync_dir, "2026-11-11")
    soir = [r for r in _lignes("2026-11-10") if '"Discord"' in r["data"]]
    # 23:50 → minuit le 10 ; le 11, la fin de la veille (00:00 → 00:20) + le Discord de 23:50.
    lendemain = [r for r in _lignes("2026-11-11") if '"Discord"' in r["data"]]
    assert [r["duration_s"] for r in soir] == [600.0]
    assert sorted(r["duration_s"] for r in lendemain) == [600.0, 1200.0]


def test_reingestion_remplace_au_lieu_d_ajouter(sync_dir):
    _materialiser(sync_dir, "2026-11-10")
    avant = len(_lignes("2026-11-10"))
    _materialiser(sync_dir, "2026-11-10")
    assert len(_lignes("2026-11-10")) == avant


def test_identifiants_d_evenement_uniques_par_bucket(sync_dir):
    _materialiser(sync_dir, "2026-11-10")
    cles = [(r["bucket_id"], r["event_id"]) for r in _lignes("2026-11-10")]
    assert len(cles) == len(set(cles))


def test_jour_sans_evenement_ecrit_un_fichier_vide(sync_dir):
    _materialiser(sync_dir, "2026-11-20")
    assert pq.read_table(chemin_evenements(SOURCE, "2026-11-20")).num_rows == 0


def test_ressource_indisponible_sans_base(tmp_path):
    assert not AndroidSyncResource(sync_dir=str(tmp_path)).est_disponible()
    assert not AndroidSyncResource(sync_dir=str(tmp_path / "absent")).est_disponible()
    assert not AndroidSyncResource(sync_dir="").est_disponible()


def test_ressource_disponible_avec_base(sync_dir):
    assert AndroidSyncResource(sync_dir=str(sync_dir)).est_disponible()


def test_lecture_echoue_clairement_sans_base(tmp_path):
    # L'asset ne le teste pas directement : sa politique de retry attendrait 2 fois 60 s.
    with pytest.raises(FileNotFoundError, match="pas synchronisé"):
        with AndroidSyncResource(sync_dir=str(tmp_path)).lecture():
            pass


def test_la_base_du_dossier_de_synchro_n_est_pas_modifiee(sync_dir):
    base = next(sync_dir.rglob("test.db"))
    avant = base.read_bytes()
    _materialiser(sync_dir, "2026-11-10")
    assert base.read_bytes() == avant


def test_parquet_lisible_par_duckdb(sync_dir):
    _materialiser(sync_dir, "2026-11-10")
    fichier = chemin_evenements(SOURCE, "2026-11-10")
    nb = duckdb.execute("select count(*) from read_parquet(?)", [str(fichier)])
    assert nb.fetchone()[0] > 0


def _requetes(resultat) -> list[str]:
    assert isinstance(resultat, dg.SensorResult), resultat
    return [r.partition_key for r in resultat.run_requests]


def test_sensor_attend_si_telephone_pas_synchronise(tmp_path):
    with dg.instance_for_test() as instance:
        ctx = dg.build_sensor_context(
            instance=instance,
            resources={"android_sync": AndroidSyncResource(sync_dir=str(tmp_path))},
        )
        resultat = rattrapage_android(ctx)
        assert isinstance(resultat, dg.SkipReason)
        assert "synchro" in resultat.skip_message.lower()


def test_sensor_demande_d_abord_les_journees_manquantes(sync_dir):
    ressource = AndroidSyncResource(sync_dir=str(sync_dir))
    with dg.instance_for_test() as instance:
        _materialiser(sync_dir, "2026-11-01", instance=instance)
        ctx = dg.build_sensor_context(instance=instance, resources={"android_sync": ressource})
        cles = _requetes(rattrapage_android(ctx))
        assert cles[0] == "2026-11-02"
        assert "2026-11-01" not in cles[:1]
