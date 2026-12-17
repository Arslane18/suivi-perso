from datetime import date

import dagster as dg

from suivi_perso.assets.activitywatch import raw_activitywatch_events
from suivi_perso.sensors import (
    MAX_RUNS_PAR_TICK,
    dbt_apres_ingestion,
    rattrapage_activitywatch,
)
from suivi_perso.sources.activitywatch import ActivityWatchResource
from tests.fake_activitywatch import serve


def _requests(result):
    assert isinstance(result, dg.SensorResult), result
    return result.run_requests


def test_rattrapage_demande_les_journees_manquantes():
    server, url = serve([date(2026, 11, 1)])
    aw = ActivityWatchResource(base_url=url)
    with dg.instance_for_test() as instance:
        dg.materialize(
            [raw_activitywatch_events],
            partition_key="2026-11-01",
            resources={"activitywatch": aw},
            instance=instance,
        )
        ctx = dg.build_sensor_context(instance=instance, resources={"activitywatch": aw})
        reqs = _requests(rattrapage_activitywatch(ctx))
        keys = [r.partition_key for r in reqs]
        assert keys and "2026-11-01" not in keys
        assert keys[0] == "2026-11-02"
        assert len(keys) <= MAX_RUNS_PAR_TICK
    server.shutdown()


def test_rattrapage_attend_si_activitywatch_eteint():
    aw = ActivityWatchResource(base_url="http://127.0.0.1:9", timeout_s=1)
    with dg.instance_for_test() as instance:
        ctx = dg.build_sensor_context(instance=instance, resources={"activitywatch": aw})
        result = rattrapage_activitywatch(ctx)
        assert isinstance(result, dg.SkipReason)
        assert "injoignable" in result.skip_message


def test_dbt_declenche_une_seule_fois_par_lot():
    server, url = serve([date(2026, 11, 1)])
    aw = ActivityWatchResource(base_url=url)
    with dg.instance_for_test() as instance:
        ctx = dg.build_sensor_context(instance=instance)
        assert isinstance(dbt_apres_ingestion(ctx), dg.SkipReason)

        dg.materialize(
            [raw_activitywatch_events],
            partition_key="2026-11-01",
            resources={"activitywatch": aw},
            instance=instance,
        )
        assert isinstance(dbt_apres_ingestion(ctx), dg.RunRequest)
        # Même curseur → pas de second dbt build
        assert isinstance(dbt_apres_ingestion(ctx), dg.SkipReason)
    server.shutdown()
