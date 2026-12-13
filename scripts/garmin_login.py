"""Connexion initiale à Garmin Connect (interactive, une seule fois) : `make garmin-login`.

Demande l'email (ou GARMIN_EMAIL), le mot de passe (jamais affiché ni enregistré)
et le code MFA si Garmin en envoie un. Les tokens obtenus sont écrits en 0600
dans GARMIN_TOKENSTORE ; Dagster les réutilise ensuite et la lib les rafraîchit.
À relancer seulement si le sensor `rattrapage_garmin` / un run signale des tokens refusés.
"""

import getpass
import os
import sys

from garminconnect import (
    Garmin,
    GarminConnectAuthenticationError,
    GarminConnectConnectionError,
    GarminConnectTooManyRequestsError,
)

from suivi_perso import config
from suivi_perso.sources.garmin import GarminResource


def main() -> int:
    tokenstore = str(config.GARMIN_TOKENSTORE)
    if GarminResource(tokenstore=tokenstore).tokens_presents():
        try:
            Garmin().login(tokenstore)
            print(f"✔ Tokens Garmin valides dans {tokenstore}, rien à faire.")
            return 0
        except GarminConnectAuthenticationError:
            print("! Tokens existants refusés : nouvelle connexion.")

    email = os.getenv("GARMIN_EMAIL") or input("Email Garmin : ").strip()
    mot_de_passe = getpass.getpass("Mot de passe Garmin : ")
    client = Garmin(
        email=email,
        password=mot_de_passe,
        prompt_mfa=lambda: input("Code MFA reçu par Garmin : ").strip(),
    )
    try:
        client.login(tokenstore)
    except GarminConnectTooManyRequestsError:
        print("✘ Garmin limite les connexions (429) : réessayer dans une heure.")
        return 1
    except (GarminConnectAuthenticationError, GarminConnectConnectionError) as err:
        print(f"✘ Connexion refusée : {err}")
        return 1

    if not GarminResource(tokenstore=tokenstore).tokens_presents():
        print(f"✘ Connecté, mais aucun token écrit dans {tokenstore}.")
        return 1
    print(f"✔ Connecté. Tokens enregistrés dans {tokenstore} (0600).")
    print("  Le sensor rattrapage_garmin prendra le relais au prochain passage (≤ 15 min).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
