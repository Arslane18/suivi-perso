from datetime import datetime
from zoneinfo import ZoneInfo

from suivi_perso.evenements_activitywatch import clip_events

P = ZoneInfo("Europe/Paris")
DAY_START = datetime(2026, 11, 10, tzinfo=P)
DAY_END = datetime(2026, 11, 11, tzinfo=P)


def ev(start: datetime, minutes: float) -> dict:
    return {
        "id": 1,
        "timestamp": start.isoformat(),
        "duration": minutes * 60,
        "data": {},
    }


def test_evenement_interne_inchange():
    [(ts, dur, _)] = clip_events([ev(datetime(2026, 11, 10, 10, tzinfo=P), 30)], DAY_START, DAY_END)
    assert dur == 1800 and ts == datetime(2026, 11, 10, 10, tzinfo=P)


def test_evenement_a_cheval_sur_minuit_coupe_des_deux_cotes():
    e = ev(datetime(2026, 11, 10, 23, 30, tzinfo=P), 60)
    [(_, dur_j, _)] = clip_events([e], DAY_START, DAY_END)
    [(ts_j1, dur_j1, _)] = clip_events([e], DAY_END, datetime(2026, 11, 12, tzinfo=P))
    assert dur_j == 1800 and dur_j1 == 1800
    assert ts_j1 == DAY_END


def test_evenement_hors_fenetre_ignore():
    assert clip_events([ev(datetime(2026, 11, 9, 10, tzinfo=P), 30)], DAY_START, DAY_END) == []


def test_evenement_instantane():
    [(_, dur, _)] = clip_events([ev(datetime(2026, 11, 10, 8, tzinfo=P), 0)], DAY_START, DAY_END)
    assert dur == 0
