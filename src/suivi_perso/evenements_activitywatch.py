"""Extraction des événements ActivityWatch vers le Parquet brut, commune aux sources ActivityWatch.

Chaque partition réécrit son fichier en entier : rejouable sans doublons (voir `clip_events`
pour le découpage aux bornes de la journée).

Layout : <lake>/raw/<source>/date=YYYY-MM-DD/events.parquet
"""

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import dagster as dg
import pyarrow as pa

from suivi_perso.sources.activitywatch import ActivityWatchResource
from suivi_perso.utils import chemin_evenements, ecrire_parquet_atomique, parse_ts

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


def ecrire_partition_evenements(
    context: dg.AssetExecutionContext, source: str, lecteur: ActivityWatchResource
) -> dg.MaterializeResult:
    """Extrait la journée de la partition et réécrit son Parquet brut en entier.

    `lecteur` fournit les événements, `source` donne le dossier de destination.
    """
    window = context.partition_time_window
    rows, per_bucket = collecter_lignes_buckets(
        lecteur, window.start, window.end, datetime.now(UTC)
    )
    table = pa.table(rows, schema=RAW_SCHEMA)
    path = chemin_evenements(source, context.partition_key)
    ecrire_parquet_atomique(table, path)

    context.log.info(f"{table.num_rows} événements écrits dans {path}")
    return dg.MaterializeResult(
        metadata={
            "nb_evenements": table.num_rows,
            "par_bucket": dg.MetadataValue.json(per_bucket),
            "chemin": dg.MetadataValue.path(str(path)),
        }
    )
