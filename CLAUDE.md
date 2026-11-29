# CLAUDE.md — suivi-perso

Plateforme de données personnelle : suivi de mes habitudes (écran, jeu, YouTube, sommeil,
sport, lecture, musique) à partir de mes appareils, montée comme un vrai projet de
Data Engineering pour mon CV. Le cadrage complet (objectifs, sources, budget, feuille de
route) est dans [`docs/cadrage.md`](docs/cadrage.md) : le lire avant toute nouvelle source ou
décision d'architecture.

Langue : **français** (code commenté, docs, messages de commit). Identifiants SQL en français
(`journee`, `minutes_actives`), identifiants Python en anglais ou français selon le module existant.

## Règle n°1 : données de santé

Les données **brutes** Garmin (sommeil, FC, activités) ne quittent jamais le PC, ni vers le
cloud, ni dans un prompt. Concrètement pour toi :
- ne lis pas et n'affiche pas le contenu de `~/suivi-perso-data/lake/raw/garmin/` ni des tables
  `staging.stg_garmin__*` (le `deny` de `.claude/settings.json` couvre la lecture de fichiers,
  mais une requête `duckdb` via Bash le contournerait) ;
- pour déboguer, travaille sur des **comptes, schémas, agrégats** ou sur des fixtures synthétiques
  dans `tests/` ;
- tout ce qui part vers AWS/Notion/mail = agrégats uniquement.
Les données ActivityWatch et GitHub ne sont pas sensibles.

## Architecture (phase 1, en place)

```
Windows : ActivityWatch (:5600, écoute 0.0.0.0, pare-feu limité à vEthernet WSL)
   │ REST, IP de la passerelle WSL (AW_BASE_URL=auto)
WSL2 Ubuntu (systemd) : Dagster daemon + webserver (services systemd --user)
   raw_activitywatch_events  → ~/suivi-perso-data/lake/raw/activitywatch/date=YYYY-MM-DD/events.parquet
   dbt build (DuckDB)        → ~/suivi-perso-data/warehouse/suivi.duckdb
       staging → intermediate → marts   (+ seeds = référentiels)
```

- `src/suivi_perso/` : `config.py` (tout vient de variables d'env), `resources.py` (client AW),
  `assets/` (une source = un module), `sensors.py` (orchestration), `definitions.py` (point d'entrée).
- `dbt/` : projet dbt, `profiles.yml` versionné (chemin via `SUIVI_DATA_DIR`), schémas sans
  préfixe grâce à `macros/generate_schema_name.sql`.
- `deploy/` : unités systemd, `dagster.yaml`, scripts Windows. `scripts/installer.sh` est idempotent.

## Conventions (à respecter pour chaque nouvelle source)

- **Données hors du dépôt**, toujours sous `SUIVI_DATA_DIR`. Rien sous le dépôt (le `.gitignore`
  bloque `*.parquet`, `*.duckdb`, `*.fit`).
- **Ingestion idempotente** : asset partitionné par jour (`DailyPartitionsDefinition`,
  Europe/Paris), un fichier Parquet par partition réécrit en entier, écriture atomique
  (`.tmp` puis `replace`). Colonne `data` en JSON brut quand le schéma source varie.
- **Pas de cron** : un sensor de rattrapage par source (voir `rattrapage_activitywatch`), qui
  saute si la source est injoignable, et `run_key` daté pour retenter une fois par jour.
- **dbt** : `stg_<source>__<entité>` (vues), `int_<source>__<...>` (vues), `fct_*`/`dim_*`
  (tables) dans `marts`. Sources Parquet via `meta.external_location` + `meta.dagster.asset_key`
  vers l'asset d'ingestion. Pas de `hive_types` avec accolades dans `external_location`
  (conflit avec le `format_map` de dbt-duckdb) : caster dans le staging.
- **Journée d'habitudes = 05:00 → 05:00** (`var('heure_bascule_journee')`).
- **Temps actif** = intervalle ∩ présence (not-afk) ; web = onglet ∩ navigateur au premier plan
  ∩ présence. Navigation privée exclue des marts.
- Tests : chaque comportement métier a un test dans `tests/` avec données synthétiques
  (voir `tests/fake_activitywatch.py`) ; tests dbt dans les `.yml` et `dbt/tests/`.

## Commandes

```bash
make test        # pytest : clip, résolution d'URL, pipeline complet (faux AW → dbt), sensors
make lint        # ruff check + format --check   (make fmt pour corriger)
make dev         # dagster dev sur :3000 (sans systemd)
make dbt-build   # dbt seul, avec .env chargé
make fake-aw     # faux ActivityWatch sur :5666 (AW_BASE_URL=http://127.0.0.1:5666 pour l'utiliser)
make restart     # après un changement de code, pour les services systemd
make logs        # journalctl des services
duckdb -readonly ~/suivi-perso-data/warehouse/suivi.duckdb -ui   # exploration (lecture seule !)
```

Avant de proposer un commit : `make lint && make test` doivent passer. Les tests génèrent
eux-mêmes le manifest dbt si `dbt/target/` est absent.

## Pièges connus

- **DuckDB 2.0** : `con.sql(...)` renvoie une relation sans `fetchone()` → utiliser `con.execute(...)`.
  Un seul écrivain : ne pas garder l'entrepôt ouvert en écriture pendant que dbt tourne.
- **Dagster** : pas de `from __future__ import annotations` dans les modules d'assets/sensors
  (Dagster introspecte les annotations de `context`). Un sensor qui `yield` ne peut pas
  `return SkipReason` : renvoyer un `SensorResult`.
- **Réseau WSL** : le mode `mirrored` est écarté (bug microsoft/WSL#40343 : TCP WSL → 127.0.0.1
  Windows en timeout sur WSL 2.6.3). On reste en NAT ; l'IP de Windows change à chaque boot,
  d'où `AW_BASE_URL=auto` (lecture de `/proc/net/route`).
- **Fichiers `*:Zone.Identifier`** : apparaissent quand on copie depuis l'explorateur Windows
  vers WSL ; un dans `.git/refs` casse git. `find . -name '*:Zone.Identifier' -delete`.
- Les adresses `172.17/18.x` dans `ip addr` sont les bridges Docker, pas l'IP de WSL.

## État au 29/11/2026

Phase 1 codée, testée (17 tests), poussée sur GitHub. **Reste à valider sur la vraie machine** :
1. `.wslconfig` repassé en NAT (`[wsl2]` + `vmIdleTimeout=-1` seulement), `wsl --shutdown`.
2. `deploy/windows/ouvrir-activitywatch-a-wsl.ps1` en admin — **jamais exécuté**, à surveiller :
   détection aw-server-rust vs aw-server Python, écriture du TOML, règle pare-feu sur
   `vEthernet (WSL*)`. Puis redémarrer ActivityWatch (pas en admin) et vérifier
   `netstat -ano | findstr :5600` → `0.0.0.0:5600`. Si le serveur Python ignore `host`,
   basculer sur aw-server-rust via `aw-qt.toml` (`autostart_modules`).
3. `.env` : `AW_BASE_URL=auto`, `SUIVI_START_DATE` = date d'installation d'ActivityWatch.
4. `make install`, puis vérifier dans l'UI Dagster que le rattrapage ingère et que `dbt build`
   suit ; `deploy/windows/demarrer-wsl-au-login.ps1` (démarrage auto, jamais testé non plus).
5. Compléter `dbt/seeds/categories_applications.csv` (exécutables des jeux) et
   `categories_domaines.csv` (domaine de Novel-keepers).

## Prochaines étapes (phase 2, voir docs/cadrage.md)

Garmin (`python-garminconnect`, repli export RGPD/FIT ; données brutes locales uniquement),
ActivityWatch Android (rapatriement vers le PC), parsing des chapitres lus (URL/titres),
saisie manuelle de la lecture (Notion ou formulaire), outil d'exploration (Evidence / Jupyter).
