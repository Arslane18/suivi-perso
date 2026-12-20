"""Reconnaissance des jeux : ActivityWatch → IGDB (faux) → Parquet → dbt."""

import csv
import json
from datetime import UTC, date, datetime

import dagster as dg
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from dagster_dbt import DbtCliResource

from suivi_perso import config
from suivi_perso.assets.activitywatch import SOURCE, raw_activitywatch_events
from suivi_perso.assets.dbt import dbt_models, dbt_project
from suivi_perso.assets.jeux import (
    SCHEMA_JEUX,
    _ligne,
    candidats_jeux,
    chemin_jeux,
    choisir_jeu,
    normaliser,
    raw_igdb_jeux,
)
from suivi_perso.evenements_activitywatch import RAW_SCHEMA
from suivi_perso.sources.activitywatch import ActivityWatchResource
from suivi_perso.sources.igdb import IgdbResource, lire_identifiants
from suivi_perso.utils import chemin_evenements
from tests.fake_activitywatch import serve


def _jeu(jeu_id: int, nom: str, genres: list[str], autres_noms=(), votes: int = 0) -> dict:
    return {
        "id": jeu_id,
        "name": nom,
        "genres": [{"name": g} for g in genres],
        "alternative_names": [{"name": n} for n in autres_noms],
        "total_rating_count": votes,
    }


CATALOGUE = {
    "ELDEN RING": [_jeu(1, "Elden Ring", ["Role-playing (RPG)", "Adventure"])],
    "AION 2": [_jeu(2, "Aion 2", ["Role-playing (RPG)"])],
}


class FauxIgdb(IgdbResource):
    """Catalogue en mémoire ; note les recherches reçues."""

    secrets_path: str = "/inexistant"
    en_panne: bool = False

    def identifiants_presents(self) -> bool:
        return True

    def chercher(self, nom: str) -> list[dict]:
        if self.en_panne:
            raise requests.ConnectionError("IGDB injoignable")
        RECHERCHES.append(nom)
        return CATALOGUE.get(nom, [])


RECHERCHES: list[str] = []


@pytest.fixture
def lac(tmp_path, monkeypatch):
    """Lac isolé : les autres tests ne doivent pas voir ces fichiers."""
    monkeypatch.setattr(config, "LAKE_DIR", tmp_path)
    RECHERCHES.clear()
    return tmp_path


def _ecrire_fenetres(fenetres: list[tuple[str, str, float]]) -> None:
    """(application, titre, minutes) → une partition brute ActivityWatch synthétique."""
    lignes = [
        {
            "bucket_id": "w",
            "bucket_type": "currentwindow",
            "bucket_client": "aw-watcher-window",
            "hostname": "pc-test",
            "event_id": i,
            "event_ts": datetime(2026, 11, 2, 10, tzinfo=UTC),
            "duration_s": minutes * 60,
            "data": json.dumps({"app": app, "title": titre}),
            "extracted_at": datetime(2026, 11, 3, tzinfo=UTC),
        }
        for i, (app, titre, minutes) in enumerate(fenetres)
    ]
    chemin = chemin_evenements(SOURCE, "2026-11-02")
    chemin.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(lignes, schema=RAW_SCHEMA), chemin)


def _lancer(igdb: IgdbResource) -> None:
    assert dg.materialize([raw_igdb_jeux], resources={"igdb": igdb}).success


def _cache() -> dict[str, dict]:
    return {r["application_cle"]: r for r in pq.read_table(chemin_jeux()).to_pylist()}


@pytest.mark.parametrize(
    ("titre", "attendu"),
    [
        ("AION2  ", "aion2"),
        ("Aion 2", "aion2"),
        ("League of Legends (TM) Client", "leagueoflegends"),
        ("VALORANT™", "valorant"),
        ("Pokémon", "pokemon"),
    ],
)
def test_normaliser(titre, attendu):
    assert normaliser(titre) == attendu


def test_choisir_prefere_le_nom_exact_puis_le_plus_note():
    resultats = [
        _jeu(1, "Autre", [], autres_noms=["TFT"], votes=999),
        _jeu(2, "TFT", [], votes=1),
        _jeu(3, "TFT", [], votes=50),
    ]
    assert choisir_jeu(resultats, "TFT")["id"] == 3


def test_choisir_refuse_un_nom_seulement_proche():
    assert choisir_jeu([_jeu(1, "Elden Ring Nightreign", [])], "Elden Ring") is None


def test_candidats_ecartent_ce_qui_ne_doit_pas_sortir_du_pc(lac):
    _ecrire_fenetres(
        [
            ("EldenRing.exe", "ELDEN RING", 60),
            ("code.exe", "secret.py", 60),  # catégorie connue non-jeu
            ("steam.exe", "Steam", 60),  # lanceur
            ("lecteur.exe", "contrat.pdf", 60),  # ressemble à un fichier
            ("editeur.exe", r"C:\Users\moi\notes", 60),  # ressemble à un chemin
            *[("bloc.exe", f"note {i}", 30) for i in range(5)],  # titres changeants
            ("bref.exe", "Aperçu", 2),  # trop court
        ]
    )
    assert candidats_jeux() == {"eldenring.exe": "ELDEN RING"}


def test_correction_remplace_le_titre(lac):
    _ecrire_fenetres([("TFTClient-Win64-Shipping.exe", "TFT", 60)])
    assert candidats_jeux() == {"tftclient-win64-shipping.exe": "Teamfight Tactics"}


def test_ingestion_trouve_et_garde_a_verifier(lac):
    _ecrire_fenetres([("EldenRing.exe", "ELDEN RING", 60), ("x.exe", "Inconnu", 60)])
    _lancer(FauxIgdb())
    cache = _cache()
    assert cache["eldenring.exe"]["statut"] == "trouve"
    assert cache["eldenring.exe"]["genres"] == ["Role-playing (RPG)", "Adventure"]
    assert cache["x.exe"]["statut"] == "a_verifier"
    assert cache["x.exe"]["jeu_id"] is None


def test_chiffre_colle_au_nom(lac):
    _ecrire_fenetres([("aion2.exe", "AION2", 60)])
    _lancer(FauxIgdb())
    assert _cache()["aion2.exe"]["jeu_id"] == 2


def test_chaque_executable_n_est_cherche_qu_une_fois(lac):
    _ecrire_fenetres([("EldenRing.exe", "ELDEN RING", 60)])
    _lancer(FauxIgdb())
    _lancer(FauxIgdb())
    assert RECHERCHES == ["ELDEN RING"]


def test_igdb_en_panne_ne_fait_pas_echouer_le_run(lac):
    _ecrire_fenetres([("EldenRing.exe", "ELDEN RING", 60)])
    _lancer(FauxIgdb(en_panne=True))
    assert not chemin_jeux().exists()


def test_sans_identifiants_rien_n_est_envoye(lac):
    _ecrire_fenetres([("EldenRing.exe", "ELDEN RING", 60)])
    _lancer(IgdbResource(secrets_path=str(lac / "absent.env")))
    assert not chemin_jeux().exists()


def test_lecture_des_identifiants(tmp_path):
    fichier = tmp_path / "igdb.env"
    fichier.write_text('# commentaire\nIGDB_CLIENT_ID=abc\nIGDB_CLIENT_SECRET="def"\n')
    assert lire_identifiants(fichier) == ("abc", "def")


def test_les_lanceurs_ne_sont_pas_du_temps_de_jeu():
    with (config.DBT_PROJECT_DIR / "seeds" / "categories_applications.csv").open() as f:
        categories = {r["application_cle"]: r["categorie"] for r in csv.DictReader(f)}
    assert categories["steam.exe"] == categories["riot client.exe"] == "lanceur"
    assert categories["leagueclientux.exe"] == "gaming"
    assert categories["tftclient-win64-shipping.exe"] == "gaming"


def _ajouter_au_cache(application: str, jeu: dict) -> None:
    ligne = _ligne(application, jeu["name"], jeu, datetime(2026, 11, 22, tzinfo=UTC))
    lignes = [*pq.read_table(chemin_jeux()).to_pylist(), ligne]
    pq.write_table(pa.Table.from_pylist(lignes, schema=SCHEMA_JEUX), chemin_jeux())


@pytest.fixture(scope="module")
def entrepot():
    server, url = serve([date(2026, 11, 21)])
    assert dg.materialize(
        [raw_activitywatch_events],
        partition_key="2026-11-21",
        resources={"activitywatch": ActivityWatchResource(base_url=url)},
    ).success
    server.shutdown()
    _lancer(FauxIgdb())
    _ajouter_au_cache("valorant.exe", _jeu(3, "Valorant", ["Shooter", "Tactical"]))
    assert dg.materialize(
        [dbt_models], resources={"dbt": DbtCliResource(project_dir=dbt_project)}
    ).success
    con = duckdb.connect(str(config.WAREHOUSE_PATH), read_only=True)
    yield con
    con.close()
    chemin_jeux().unlink()  # test_pipeline attend EldenRing.exe inconnu


def _genre_du_referentiel(nom_jeu: str) -> str:
    """Lu dans le vrai référentiel, que l'utilisateur modifie librement."""
    with (config.DBT_PROJECT_DIR / "seeds" / "genres_jeux.csv").open(encoding="utf-8") as f:
        genres = {r["nom_jeu"]: r["genre"] for r in csv.DictReader(f)}
    return genres.get(nom_jeu) or "à classer"


def test_genre_choisi_dans_le_referentiel(entrepot):
    genres = entrepot.execute(
        "select * exclude (jeu_id) from marts.dim_jeu order by nom_jeu"
    ).fetchall()
    assert genres == [
        ("Elden Ring", "à classer"),
        ("Valorant", _genre_du_referentiel("Valorant")),
    ]


def test_un_seul_genre_par_jeu_donc_le_temps_n_est_pas_repete(entrepot):
    rows = entrepot.execute(
        "select j.genre, sum(f.minutes_actives) from marts.fct_activitywatch_application f "
        "join marts.dim_application a using (application_id) "
        "join marts.dim_jeu j using (jeu_id) where f.journee = '2026-11-21' group by 1"
    ).fetchall()
    assert rows == [("à classer", 60.0)]


def test_jeu_reconnu_compte_dans_le_temps_de_jeu(entrepot):
    minutes = entrepot.execute(
        "select sum(f.minutes_actives) from marts.fct_activitywatch_application f "
        "join marts.dim_application a using (application_id) "
        "join marts.dim_categorie c using (categorie_id) "
        "where f.journee = '2026-11-21' and c.nom_categorie = 'gaming'"
    ).fetchone()[0]
    assert minutes == 60.0


def test_identifiants_enregistres_depuis_windows(tmp_path):
    fichier = tmp_path / "igdb.env"
    fichier.write_bytes(b"\xef\xbb\xbfIGDB_CLIENT_ID=abc\r\nIGDB_CLIENT_SECRET=def\r\n")
    assert lire_identifiants(fichier) == ("abc", "def")
