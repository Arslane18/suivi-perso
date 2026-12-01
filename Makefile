.PHONY: install dev test lint fmt dbt-build fake-aw garmin-login logs restart

install:      ## Installe le socle (deps, .env, services systemd)
	bash scripts/installer.sh

dev:          ## Lance Dagster en mode dev (sans systemd) sur http://localhost:3000
	set -a; . ./.env; set +a; uv run dagster dev

test:         ## Tests (faux ActivityWatch, pipeline complet, sensors)
	uv run pytest -q

lint:
	uv run ruff check src tests scripts && uv run ruff format --check src tests scripts

fmt:
	uv run ruff check --fix src tests scripts && uv run ruff format src tests scripts

dbt-build:    ## dbt build manuel, hors Dagster
	set -a; . ./.env; set +a; uv run dbt build --project-dir $(CURDIR)/dbt --profiles-dir $(CURDIR)/dbt

fake-aw:      ## Faux ActivityWatch sur :5666 pour tester sans vraies données
	uv run python tests/fake_activitywatch.py 5666

garmin-login: ## Connexion Garmin interactive (mot de passe + MFA), une seule fois
	set -a; . ./.env; set +a; uv run python scripts/garmin_login.py

logs:         ## Journaux des services
	journalctl --user -u 'suivi-*' -f

restart:      ## À faire après un git pull
	systemctl --user restart suivi-dagster-daemon suivi-dagster-webserver
