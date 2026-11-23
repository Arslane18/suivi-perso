import os
import tempfile

# Doit précéder tout import de suivi_perso : la config lit l'environnement à l'import.
_TMP = tempfile.mkdtemp(prefix="suivi-test-")
os.environ["SUIVI_DATA_DIR"] = _TMP
os.environ["SUIVI_START_DATE"] = "2026-11-01"
os.environ["SUIVI_TIMEZONE"] = "Europe/Paris"
