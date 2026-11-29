import os
import subprocess
import sys
import tempfile
from pathlib import Path

# Doit précéder tout import de suivi_perso : la config lit l'environnement à l'import.
_TMP = tempfile.mkdtemp(prefix="suivi-test-")
os.environ["SUIVI_DATA_DIR"] = _TMP
os.environ["SUIVI_START_DATE"] = "2026-11-01"
os.environ["SUIVI_TIMEZONE"] = "Europe/Paris"

# Dans un clone neuf, le manifest dbt n'existe pas encore : les assets dbt ne
# peuvent pas être définis sans lui. On le génère une fois avant la collecte.
_DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"
if not (_DBT_DIR / "target" / "manifest.json").exists():
    subprocess.run(
        [
            Path(sys.executable).parent / "dbt",
            "parse",
            "--quiet",
            "--project-dir",
            _DBT_DIR,
            "--profiles-dir",
            _DBT_DIR,
        ],
        check=True,
    )
