"""`dbt build` avant toute synchro Android : aucun Parquet téléphone, le PC doit suffire."""

import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow as pa

from suivi_perso.evenements_activitywatch import RAW_SCHEMA
from suivi_perso.utils import ecrire_parquet_atomique

DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"
JOUR = "2026-11-10"


def _ecrire_evenement_pc(data_dir: Path) -> None:
    debut = datetime(2026, 11, 10, 8, 0, tzinfo=UTC)
    table = pa.table(
        {
            "bucket_id": ["aw-watcher-window_pc-test"],
            "bucket_type": ["currentwindow"],
            "bucket_client": ["aw-watcher-window"],
            "hostname": ["pc-test"],
            "event_id": [1],
            "event_ts": [debut],
            "duration_s": [1800.0],
            "data": ['{"app": "Code.exe", "title": "suivi-perso"}'],
            "extracted_at": [debut],
        },
        schema=RAW_SCHEMA,
    )
    chemin = data_dir / "lake" / "raw" / "activitywatch" / f"date={JOUR}" / "events.parquet"
    ecrire_parquet_atomique(table, chemin)


def test_dbt_build_sans_aucun_fichier_android(tmp_path):
    _ecrire_evenement_pc(tmp_path)
    (tmp_path / "warehouse").mkdir()  # créé par scripts/installer.sh en vrai
    assert not (tmp_path / "lake" / "raw" / "activitywatch_android").exists()

    resultat = subprocess.run(
        [
            Path(sys.executable).parent / "dbt",
            "build",
            "--project-dir",
            DBT_DIR,
            "--profiles-dir",
            DBT_DIR,
            # Isolé : ne touche ni au manifest ni aux logs de dbt/target utilisés par Dagster.
            "--target-path",
            tmp_path / "target",
            "--log-path",
            tmp_path / "logs",
        ],
        env={**os.environ, "SUIVI_DATA_DIR": str(tmp_path)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert resultat.returncode == 0, resultat.stdout[-2000:]

    con = duckdb.connect(str(tmp_path / "warehouse" / "suivi.duckdb"), read_only=True)
    try:
        appareils = con.execute(
            "select distinct appareil from staging.stg_activitywatch__events"
        ).fetchall()
    finally:
        con.close()
    assert appareils == [("pc",)]
