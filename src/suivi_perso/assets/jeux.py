"""Reconnaissance des jeux : titres de fenêtre ActivityWatch → IGDB.

Chaque exécutable n'est cherché qu'une fois (ou de nouveau si le nom cherché change,
par exemple après une correction). Résultat : <lake>/raw/igdb/jeux.parquet.

Vie privée : seul un titre qui peut raisonnablement être un nom de jeu part vers IGDB
(voir `candidats_jeux`).

Une panne d'IGDB ne fait pas échouer le run : `dbt build` doit passer quand même.
"""

import csv
import json
import re
import time
import unicodedata
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import dagster as dg
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import requests

from suivi_perso import config
from suivi_perso.assets.activitywatch import raw_activitywatch_events
from suivi_perso.sources.igdb import IgdbResource
from suivi_perso.utils import ecrire_parquet_atomique

SCHEMA_JEUX = pa.schema(
    [
        ("application_cle", pa.string()),
        ("titre_recherche", pa.string()),
        ("statut", pa.string()),  # trouve | a_verifier
        ("jeu_id", pa.int64()),
        ("nom_jeu", pa.string()),
        ("genres", pa.list_(pa.string())),
        ("data", pa.string()),  # fiche IGDB brute (thèmes, modes...)
        ("extracted_at", pa.timestamp("us", tz="UTC")),
    ]
)

MINUTES_MIN = 10
# Un jeu garde le même titre ; un éditeur ou un lecteur en change avec chaque document.
TITRES_MAX = 3
LONGUEUR_MAX_TITRE = 60
# Chemin ou nom de fichier : jamais envoyé.
RESSEMBLE_A_UN_FICHIER = re.compile(r"[\\/]|\.[a-z0-9]{2,5}\b", re.IGNORECASE)
MARQUES = re.compile(r"\((tm|r)\)|[™®©]|\s+client\s*$", re.IGNORECASE)
PAUSE_ENTRE_RECHERCHES_S = 0.3  # IGDB : 4 requêtes par seconde au maximum


def chemin_jeux() -> Path:
    return config.raw_dir("igdb") / "jeux.parquet"


def nettoyer(titre: str) -> str:
    """Titre sans marques déposées ni suffixe « Client »."""
    return " ".join(MARQUES.sub(" ", titre).split())


def normaliser(titre: str) -> str:
    """Forme de comparaison : sans accents, casse, espaces ni ponctuation."""
    decompose = unicodedata.normalize("NFKD", nettoyer(titre))
    return "".join(c for c in decompose.casefold() if c.isalnum())


def _lire_seed(nom: str) -> list[dict[str, str]]:
    with (config.DBT_PROJECT_DIR / "seeds" / nom).open(encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _titres_par_application() -> list[tuple[str, int, float, str]]:
    """(application, nb de titres, minutes, titre principal) depuis le brut ActivityWatch."""
    motif = config.raw_dir("activitywatch") / "*" / "*.parquet"
    with duckdb.connect() as con:
        if not con.execute("select count(*) from glob(?)", [str(motif)]).fetchone()[0]:
            return []
        return con.execute(
            """
            with titres as (
                select
                    lower(cast(data as json) ->> 'app')      as application_cle,
                    trim(cast(data as json) ->> 'title')     as titre,
                    sum(duration_s) / 60                     as minutes
                from read_parquet(?)
                where bucket_type = 'currentwindow'
                group by all
            )
            select application_cle, count(*), sum(minutes), arg_max(titre, minutes)
            from titres
            where application_cle is not null and titre <> ''
            group by application_cle
            order by application_cle
            """,
            [str(motif)],
        ).fetchall()


def candidats_jeux() -> dict[str, str]:
    """application → nom à chercher dans IGDB."""
    categories = {
        r["application_cle"]: r["categorie"] for r in _lire_seed("categories_applications.csv")
    }
    corrections = {r["application_cle"]: r["nom_jeu"] for r in _lire_seed("corrections_jeux.csv")}

    candidats = {}
    for application, nb_titres, minutes, titre in _titres_par_application():
        categorie = categories.get(application)
        if categorie not in (None, "gaming") or minutes < MINUTES_MIN:
            continue
        if application in corrections:
            candidats[application] = corrections[application]
            continue
        if categorie is None and (
            nb_titres > TITRES_MAX
            or len(titre) > LONGUEUR_MAX_TITRE
            or RESSEMBLE_A_UN_FICHIER.search(titre)
        ):
            continue
        candidats[application] = nettoyer(titre)
    return candidats


def choisir_jeu(resultats: list[dict[str, Any]], nom: str) -> dict[str, Any] | None:
    """Le résultat qui porte exactement ce nom (à défaut un nom alternatif), sinon rien."""
    cible = normaliser(nom)
    exacts = [r for r in resultats if normaliser(r["name"]) == cible]
    alternatifs = [
        r
        for r in resultats
        if any(normaliser(a["name"]) == cible for a in r.get("alternative_names", []))
    ]
    correspondances = exacts or alternatifs
    if not correspondances:
        return None
    return max(correspondances, key=lambda r: r.get("total_rating_count", 0))


def chercher_jeu(igdb: IgdbResource, nom: str) -> dict[str, Any] | None:
    jeu = choisir_jeu(igdb.chercher(nom), nom)
    # « AION2 » ne remonte pas toujours « Aion 2 » : second essai avec l'espace.
    espace = re.sub(r"(?<=[^\W\d_])(?=\d)", " ", nom)
    if jeu is None and espace != nom:
        jeu = choisir_jeu(igdb.chercher(espace), nom)
    return jeu


def _ligne(application: str, nom: str, jeu: dict | None, extracted_at: datetime) -> dict:
    return {
        "application_cle": application,
        "titre_recherche": nom,
        "statut": "trouve" if jeu else "a_verifier",
        "jeu_id": jeu["id"] if jeu else None,
        "nom_jeu": jeu["name"] if jeu else None,
        "genres": [g["name"] for g in jeu.get("genres", [])] if jeu else [],
        "data": json.dumps(jeu, ensure_ascii=False) if jeu else None,
        "extracted_at": extracted_at,
    }


def _lire_cache() -> dict[str, dict]:
    if not chemin_jeux().exists():
        return {}
    return {r["application_cle"]: r for r in pq.read_table(chemin_jeux()).to_pylist()}


@dg.asset(
    key="raw_igdb_jeux",
    deps=[raw_activitywatch_events],
    group_name="ingestion",
    kinds={"python", "parquet"},
    tags={"source": "igdb"},
    description="Jeux reconnus dans IGDB à partir des titres de fenêtre (un par exécutable).",
)
def raw_igdb_jeux(context: dg.AssetExecutionContext, igdb: IgdbResource) -> dg.MaterializeResult:
    if not igdb.identifiants_presents():
        context.log.warning("Pas d'identifiants IGDB : reconnaissance des jeux ignorée.")
        return dg.MaterializeResult(metadata={"nb_recherches": 0})

    cache = _lire_cache()
    a_chercher = {
        application: nom
        for application, nom in candidats_jeux().items()
        if cache.get(application, {}).get("titre_recherche") != nom
    }
    nouveaux: dict[str, dict] = {}
    try:
        for application, nom in a_chercher.items():
            jeu = chercher_jeu(igdb, nom)
            nouveaux[application] = _ligne(application, nom, jeu, datetime.now(UTC))
            time.sleep(PAUSE_ENTRE_RECHERCHES_S)
    except (requests.RequestException, ValueError) as erreur:
        context.log.warning(f"IGDB indisponible, nouvel essai au prochain run : {erreur}")

    lignes = {**cache, **nouveaux}
    if nouveaux:
        table = pa.Table.from_pylist(list(lignes.values()), schema=SCHEMA_JEUX)
        ecrire_parquet_atomique(table, chemin_jeux())

    a_verifier = sorted(a for a, r in lignes.items() if r["statut"] == "a_verifier")
    return dg.MaterializeResult(
        metadata={
            "nb_recherches": len(nouveaux),
            "nb_jeux": len(lignes) - len(a_verifier),
            "a_verifier": dg.MetadataValue.json(a_verifier),
        }
    )
