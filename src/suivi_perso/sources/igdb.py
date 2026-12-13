"""Client de l'API IGDB (base de jeux de Twitch), authentifiée par identifiant + secret."""

from pathlib import Path
from typing import Any

import dagster as dg
import requests
from pydantic import PrivateAttr

URL_TOKEN = "https://id.twitch.tv/oauth2/token"
URL_JEUX = "https://api.igdb.com/v4/games"
CHAMPS = "name,genres.name,themes.name,game_modes.name,alternative_names.name,total_rating_count"
MAX_RESULTATS = 20


def lire_identifiants(fichier: Path) -> tuple[str, str]:
    """Fichier `CLE=valeur` → (client_id, client_secret)."""
    valeurs = {}
    # utf-8-sig : ignore la marque d'ordre des octets ajoutée par certains éditeurs Windows.
    for ligne in fichier.read_text(encoding="utf-8-sig").splitlines():
        cle, separateur, valeur = ligne.partition("=")
        if separateur and not ligne.lstrip().startswith("#"):
            valeurs[cle.strip()] = valeur.strip().strip("\"'")
    client_id = valeurs.get("IGDB_CLIENT_ID")
    client_secret = valeurs.get("IGDB_CLIENT_SECRET")
    if not client_id or not client_secret:
        # Ne jamais recopier le contenu du fichier dans le message.
        raise ValueError(f"IGDB_CLIENT_ID ou IGDB_CLIENT_SECRET manquant dans {fichier}")
    return client_id, client_secret


class IgdbResource(dg.ConfigurableResource):
    """Recherche de jeux par nom. Seul le nom cherché est envoyé à IGDB."""

    secrets_path: str
    timeout_s: float = 30.0

    _entetes: dict[str, str] | None = PrivateAttr(default=None)

    def identifiants_presents(self) -> bool:
        return Path(self.secrets_path).is_file()

    def _authentifier(self) -> dict[str, str]:
        if self._entetes is None:
            client_id, client_secret = lire_identifiants(Path(self.secrets_path))
            reponse = requests.post(
                URL_TOKEN,
                data={
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "grant_type": "client_credentials",
                },
                timeout=self.timeout_s,
            )
            reponse.raise_for_status()
            jeton = reponse.json()["access_token"]
            self._entetes = {"Client-ID": client_id, "Authorization": f"Bearer {jeton}"}
        return self._entetes

    def chercher(self, nom: str) -> list[dict[str, Any]]:
        texte = nom.replace("\\", " ").replace('"', " ")
        reponse = requests.post(
            URL_JEUX,
            headers=self._authentifier(),
            data=f'search "{texte}"; fields {CHAMPS}; limit {MAX_RESULTATS};'.encode(),
            timeout=self.timeout_s,
        )
        reponse.raise_for_status()
        return reponse.json()
