#!/usr/bin/env bash
# Installation du socle local dans WSL2 (Ubuntu + systemd).
# Idempotent : peut être relancé après un `git pull`.
set -euo pipefail

REPO="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO"

ok()   { printf '\033[32m✔\033[0m %s\n' "$*"; }
warn() { printf '\033[33m!\033[0m %s\n' "$*"; }
die()  { printf '\033[31m✘\033[0m %s\n' "$*"; exit 1; }

# 1. Prérequis --------------------------------------------------------------
[ "$(ps -p 1 -o comm=)" = "systemd" ] || die "systemd n'est pas actif. Ajoute
  [boot]
  systemd=true
dans /etc/wsl.conf, puis 'wsl --shutdown' depuis PowerShell, et relance."
UV="$(command -v uv)" || die "uv introuvable : curl -LsSf https://astral.sh/uv/install.sh | sh"
ok "systemd actif, uv : $UV"

case "$REPO" in
  /mnt/*) warn "Le dépôt est sur le disque Windows ($REPO) : clone-le plutôt dans ~ (beaucoup plus rapide).";;
esac

# 2. Configuration ----------------------------------------------------------
if [ ! -f .env ]; then
  sed "s#__HOME__#$HOME#g" .env.example > .env
  ok ".env créé (à relire : SUIVI_START_DATE)"
else
  ok ".env existant conservé"
fi
set -a; . ./.env; set +a

mkdir -p "$SUIVI_DATA_DIR"/{lake,warehouse} "$DAGSTER_HOME"
cp deploy/dagster.yaml "$DAGSTER_HOME/dagster.yaml"
ok "Données dans $SUIVI_DATA_DIR, instance Dagster dans $DAGSTER_HOME"

# 3. Dépendances + manifest dbt ---------------------------------------------
"$UV" sync --frozen
"$UV" run dbt parse --project-dir "$REPO/dbt" --profiles-dir "$REPO/dbt" --quiet
ok "Environnement Python et manifest dbt prêts"

# 4. Services systemd (utilisateur) -----------------------------------------
UNIT_DIR="$HOME/.config/systemd/user"
mkdir -p "$UNIT_DIR"
for unit in deploy/systemd/*.service; do
  sed -e "s#@REPO@#$REPO#g" -e "s#@UV@#$UV#g" "$unit" > "$UNIT_DIR/$(basename "$unit")"
done
systemctl --user daemon-reload
systemctl --user enable --now suivi-dagster-daemon.service suivi-dagster-webserver.service
# Les services utilisateur tournent même sans terminal ouvert.
loginctl enable-linger "$USER" 2>/dev/null || sudo loginctl enable-linger "$USER"
ok "Services démarrés : systemctl --user status 'suivi-*'"

# 5. Vérification ActivityWatch ---------------------------------------------
case "$AW_BASE_URL" in
  *localhost*|*127.0.0.1:5600*)
    warn "AW_BASE_URL=$AW_BASE_URL : en réseau NAT, mets AW_BASE_URL=auto dans .env puis 'make restart'.";;
esac
AW_URL="$("$UV" run --frozen python -c 'from suivi_perso.sources.activitywatch import resolve_base_url; import os; print(resolve_base_url(os.environ["AW_BASE_URL"]))')"
if curl -fsS --max-time 3 "$AW_URL/api/0/info" >/dev/null; then
  ok "ActivityWatch joignable sur $AW_URL"
else
  warn "ActivityWatch injoignable sur $AW_URL. Côté Windows : lancer
  deploy/windows/ouvrir-activitywatch-a-wsl.ps1 en administrateur, puis redémarrer ActivityWatch (voir README)."
fi

echo
ok "Interface Dagster : http://localhost:3000"
