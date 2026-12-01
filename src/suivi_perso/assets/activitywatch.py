"""Ingestion ActivityWatch (PC) → zone brute du lac local, en Parquet.

Une partition = une journée civile Europe/Paris. Chaque partition est écrite
dans un seul fichier, réécrit en entier à chaque exécution : l'ingestion est
idempotente et peut être rejouée (backfill) sans doublons.

Layout : <lake>/raw/activitywatch/date=YYYY-MM-DD/events.parquet
"""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import dagster as dg
import pyarrow as pa

from suivi_perso import config
from suivi_perso.resources import ActivityWatchResource
from suivi_perso.utils import chemin_partition, ecrire_parquet_atomique, parse_ts

daily_partitions = dg.DailyPartitionsDefinition(
    start_date=config.START_DATE,
    timezone=config.TIMEZONE,
)

RAW_SCHEMA = pa.schema(
    [
        ("bucket_id", pa.string()),
        ("bucket_type", pa.string()),
        ("bucket_client", pa.string()),
        ("hostname", pa.string()),
        ("event_id", pa.int64()),
        ("event_ts", pa.timestamp("us", tz="UTC")),
        ("duration_s", pa.float64()),
        ("data", pa.string()),  # JSON brut : le schéma varie selon le type de bucket
        ("extracted_at", pa.timestamp("us", tz="UTC")),
    ]
)


def clip_events(
    events: list[dict[str, Any]], start: datetime, end: datetime
) -> list[tuple[datetime, float, dict[str, Any]]]:
    """Découpe les événements aux bornes [start, end[ de la partition.

    Un événement à cheval sur minuit est ainsi réparti entre les deux journées
    sans double comptage, quel que soit le comportement du serveur.
    """
    start_utc, end_utc = start.astimezone(UTC), end.astimezone(UTC)
    clipped = []
    for ev in events:
        ev_start = parse_ts(ev["timestamp"])
        ev_end = ev_start + timedelta(seconds=float(ev.get("duration") or 0))
        overlaps = ev_start < end_utc and ev_end > start_utc
        instant_inside = ev_start == ev_end and start_utc <= ev_start < end_utc
        if overlaps or instant_inside:
            new_start, new_end = max(ev_start, start_utc), min(ev_end, end_utc)
            clipped.append((new_start, (new_end - new_start).total_seconds(), ev))
    return clipped


def partition_path(partition_key: str) -> Path:
    return chemin_partition("activitywatch", partition_key, "events.parquet")


def collecter_lignes_buckets(
    activitywatch: ActivityWatchResource, start: datetime, end: datetime, extracted_at: datetime
) -> tuple[dict[str, list], dict[str, int]]:
    """Lignes brutes (colonnes de RAW_SCHEMA) de tous les buckets + nb d'événements par bucket."""
    rows: dict[str, list] = {name: [] for name in RAW_SCHEMA.names}
    per_bucket: dict[str, int] = {}
    for bucket_id, bucket in activitywatch.list_buckets().items():
        events = activitywatch.get_events(bucket_id, start, end)
        clipped = clip_events(events, start, end)
        per_bucket[bucket_id] = len(clipped)
        for ts, duration, ev in clipped:
            rows["bucket_id"].append(bucket_id)
            rows["bucket_type"].append(bucket.get("type"))
            rows["bucket_client"].append(bucket.get("client"))
            rows["hostname"].append(bucket.get("hostname"))
            rows["event_id"].append(ev.get("id"))
            rows["event_ts"].append(ts)
            rows["duration_s"].append(duration)
            rows["data"].append(json.dumps(ev.get("data", {}), ensure_ascii=False))
            rows["extracted_at"].append(extracted_at)
    return rows, per_bucket


@dg.asset(
    key="raw_activitywatch_events",
    partitions_def=daily_partitions,
    group_name="ingestion",
    kinds={"python", "parquet"},
    tags={"source": "activitywatch"},
    retry_policy=dg.RetryPolicy(max_retries=2, delay=60),
    description="Événements bruts de tous les buckets ActivityWatch du PC, un jour par partition.",
)
def raw_activitywatch_events(
    context: dg.AssetExecutionContext, activitywatch: ActivityWatchResource
) -> dg.MaterializeResult:
    window = context.partition_time_window
    rows, per_bucket = collecter_lignes_buckets(
        activitywatch, window.start, window.end, datetime.now(UTC)
    )
    table = pa.table(rows, schema=RAW_SCHEMA)
    path = partition_path(context.partition_key)
    ecrire_parquet_atomique(table, path)

    context.log.info(f"{table.num_rows} événements écrits dans {path}")
    return dg.MaterializeResult(
        metadata={
            "nb_evenements": table.num_rows,
            "par_bucket": dg.MetadataValue.json(per_bucket),
            "chemin": dg.MetadataValue.path(str(path)),
        }
    )
