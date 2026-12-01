from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.parquet as pq

from suivi_perso.utils import chemin_partition, ecrire_parquet_atomique, parse_ts


def test_parse_ts_convertit_en_utc():
    assert parse_ts("2026-11-10T10:00:00+01:00") == datetime(2026, 11, 10, 9, tzinfo=UTC)


def test_chemin_partition_suit_le_layout_du_lac():
    chemin = chemin_partition("garmin", "2026-11-10", "garmin.parquet")
    assert chemin.parts[-3:] == ("garmin", "date=2026-11-10", "garmin.parquet")


def test_ecriture_atomique_remplace_sans_laisser_de_tmp(tmp_path):
    path = tmp_path / "date=2026-11-10" / "x.parquet"
    ecrire_parquet_atomique(pa.table({"a": [1]}), path)
    ecrire_parquet_atomique(pa.table({"a": [1, 2]}), path)
    assert pq.read_table(path).num_rows == 2
    assert [p.name for p in path.parent.iterdir()] == ["x.parquet"]
