"""Faux Garmin Connect : relevés SYNTHÉTIQUES à la forme des réponses de l'API.

Aucune vraie donnée de santé ici (règle n°1 du CLAUDE.md). Scénario :
- 10/11 : nuit 23:30 (le 9) → 07:00, course de 45 min à 18:00, montre portée ;
- 11/11 : coucher à 01:30 APRÈS minuit (compte pour la journée du 10), stress inconnu (-1) ;
- 12/11 : montre pas portée (sommeil vide, pas de résumé, pas d'activité).
- 31/10/2027 : nuit du passage à l'heure d'hiver (9 h au lit, 8 h à l'horloge). Date
  hors des partitions Dagster : le test de bout en bout l'écrit directement dans le lac.
"""

from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from suivi_perso.sources.garmin import GarminResource, ReleveGarmin

PARIS = ZoneInfo("Europe/Paris")
JOURS = [date(2026, 11, 10), date(2026, 11, 11), date(2026, 11, 12)]
NUIT_HEURE_HIVER = "2027-10-31"


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _sommeil(jour: str, coucher: datetime, lever: datetime, phases: dict[str, int]) -> dict:
    return {
        "dailySleepDTO": {
            "id": 1,
            "calendarDate": jour,
            "sleepTimeSeconds": sum(v for k, v in phases.items() if k != "awake"),
            "sleepStartTimestampGMT": _ms(coucher),
            "sleepEndTimestampGMT": _ms(lever),
            "deepSleepSeconds": phases["deep"],
            "lightSleepSeconds": phases["light"],
            "remSleepSeconds": phases["rem"],
            "awakeSleepSeconds": phases["awake"],
            "sleepScores": {"overall": {"value": 80, "qualifierKey": "GOOD"}},
        },
        "sleepLevels": [],
        "restlessMomentsCount": 25,
        "restingHeartRate": 50,
        "avgOvernightHrv": 60.0,
    }


def _resume(jour: str, stress: int) -> dict:
    return {
        "calendarDate": jour,
        "totalSteps": 10000,
        "restingHeartRate": 50,
        "moderateIntensityMinutes": 20,
        "vigorousIntensityMinutes": 15,
        "activeKilocalories": 500.4,
        "bmrKilocalories": 1700.0,
        "totalDistanceMeters": 8000,
        "floorsAscended": 5.0,
        "bodyBatteryHighestValue": 90,
        "bodyBatteryLowestValue": 20,
        "averageStressLevel": stress,
    }


def releve_synthetique(jour: str) -> ReleveGarmin:
    def t(d: int, h: int, m: int = 0) -> datetime:
        return datetime(2026, 11, d, h, m, tzinfo=PARIS)

    if jour == "2026-11-10":
        course: dict[str, Any] = {
            "activityId": 1001,
            "activityName": "Course synthétique",
            "activityType": {"typeKey": "running"},
            "startTimeLocal": "2026-11-10 18:00:00",
            "startTimeGMT": "2026-11-10 17:00:00",
            "duration": 2700.0,
            "movingDuration": 2600.0,
            "distance": 7500.0,
            "calories": 450.0,
            "averageHR": 150.0,
            "maxHR": 175.0,
            "trainingEffectLabel": "TEMPO",
        }
        phases = {"deep": 5400, "light": 12600, "rem": 7200, "awake": 1800}
        return ReleveGarmin(
            jour=jour,
            sommeil=_sommeil(jour, t(9, 23, 30), t(10, 7), phases),
            resume_jour=_resume(jour, stress=30),
            activites=[course],
        )
    if jour == "2026-11-11":
        phases = {"deep": 3600, "light": 14400, "rem": 6000, "awake": 1200}
        return ReleveGarmin(
            jour=jour,
            sommeil=_sommeil(jour, t(11, 1, 30), t(11, 8, 30), phases),
            resume_jour=_resume(jour, stress=-1),
            # Sport absent du référentiel, sans libellé d'entraînement.
            activites=[
                {
                    "activityId": 1002,
                    "activityType": {"typeKey": "bouldering"},
                    "startTimeLocal": "2026-11-11 12:00:00",
                    "startTimeGMT": "2026-11-11 11:00:00",
                    "duration": 1800.0,
                }
            ],
        )
    if jour == NUIT_HEURE_HIVER:
        coucher = datetime(2027, 10, 30, 23, 30, tzinfo=PARIS)
        lever = datetime(2027, 10, 31, 7, 30, tzinfo=PARIS)
        phases = {"deep": 6000, "light": 17400, "rem": 7800, "awake": 1200}
        return ReleveGarmin(
            jour=jour, sommeil=_sommeil(jour, coucher, lever, phases), resume_jour=None
        )
    # Montre pas portée : Garmin renvoie quand même un dailySleepDTO vide.
    vide = {"dailySleepDTO": {"id": None, "calendarDate": jour, "sleepTimeSeconds": None}}
    return ReleveGarmin(jour=jour, sommeil=vide, resume_jour=None)


class FauxGarmin(GarminResource):
    """Ressource Garmin de test : aucun appel réseau, tokens « présents »."""

    tokenstore: str = "/inexistant"

    def tokens_presents(self) -> bool:
        return True

    def releve_journee(self, jour: str) -> ReleveGarmin:
        return releve_synthetique(jour)
