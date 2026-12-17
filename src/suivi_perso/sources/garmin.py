"""Accès à Garmin Connect via `python-garminconnect`, en lecture seule.

L'authentification se fait UNE fois, de façon interactive (`make garmin-login`,
mot de passe + MFA) ; la lib enregistre alors des tokens dans
`config.GARMIN_TOKENSTORE` et les rafraîchit seule ensuite. Dagster ne voit
jamais le mot de passe : il ne fait que recharger ces tokens.

Les réponses brutes sont des données de santé : ce module ne les journalise pas.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import dagster as dg
from garminconnect import (
    Garmin,
    GarminConnectAuthenticationError,
    GarminConnectConnectionError,
    GarminConnectNotFoundError,
)
from garminconnect.client.tokens import token_file_path

# Message de la lib quand le résumé revient vide (204 compris). Elle le signale comme une
# erreur de connexion ; un test contre la vraie classe `Garmin` vérifie ce contrat.
_RESUME_VIDE = "No data received from server"


@dataclass(frozen=True)
class ReleveGarmin:
    """Tout ce que Garmin sait d'une journée calendaire."""

    jour: str
    sommeil: dict[str, Any] | None
    resume_jour: dict[str, Any] | None
    activites: list[dict[str, Any]] = field(default_factory=list)


class GarminNonConnecte(RuntimeError):
    """Tokens absents ou refusés : relancer `make garmin-login`."""


def _ou_none(appel: Any, *args: Any) -> Any:
    """Une journée sans donnée (montre non portée) ne doit pas faire échouer le run."""
    try:
        return appel(*args)
    except GarminConnectNotFoundError:
        return None


def _resume_ou_none(client: Garmin, jour: str) -> dict[str, Any] | None:
    """Résumé du jour, ou None s'il n'y en a pas. Les vraies erreurs remontent."""
    try:
        return _ou_none(client.get_user_summary, jour)
    except GarminConnectConnectionError as err:
        if str(err) != _RESUME_VIDE:
            raise
        return None


class GarminResource(dg.ConfigurableResource):
    """Client Garmin Connect authentifié par les tokens enregistrés localement."""

    tokenstore: str

    def tokens_presents(self) -> bool:
        try:
            return token_file_path(str(Path(self.tokenstore))).is_file()
        except ValueError:  # chemin refusé par la lib (lien symbolique...)
            return False

    def _client(self) -> Garmin:
        if not self.tokens_presents():
            raise GarminNonConnecte(
                f"Aucun token Garmin dans {self.tokenstore} : lancer `make garmin-login`."
            )
        client = Garmin()
        try:
            client.login(self.tokenstore)
        except GarminConnectAuthenticationError as err:
            raise GarminNonConnecte(
                "Tokens Garmin refusés ou expirés : relancer `make garmin-login`."
            ) from err
        return client

    def releve_journee(self, jour: str) -> ReleveGarmin:
        client = self._client()
        # Pas de _ou_none ici : « aucune activité » est une liste vide. Une erreur (404
        # compris) fait échouer le run au lieu d'effacer des activités déjà ingérées.
        activites = client.get_activities_by_date(jour, jour) or []
        return ReleveGarmin(
            jour=jour,
            sommeil=_ou_none(client.get_sleep_data, jour),
            resume_jour=_resume_ou_none(client, jour),
            # L'API filtre sur la date de début locale : on revérifie pour ne garder
            # que les activités commencées ce jour-là (pas de doublon entre partitions).
            activites=[a for a in activites if str(a.get("startTimeLocal", "")).startswith(jour)],
        )
