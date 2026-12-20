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
- tout ce qui part vers AWS/Notion/mail = agrégats uniquement ;
- ne lis jamais `~/suivi-perso-data/secrets/` (tokens Garmin = accès durable au compte) et ne
  lance pas `make garmin-login` toi-même (interactif : mot de passe + MFA, c'est à l'utilisateur).
Les données ActivityWatch et GitHub ne sont pas sensibles.

## Architecture (phase 1, en place)

```
Windows : ActivityWatch (:5600, écoute 0.0.0.0, pare-feu limité à vEthernet WSL)
   │ REST, IP de la passerelle WSL (AW_BASE_URL=auto)
WSL2 Ubuntu (systemd) : Dagster daemon + webserver (services systemd --user)
   raw_activitywatch_events  → ~/suivi-perso-data/lake/raw/activitywatch/date=YYYY-MM-DD/events.parquet
   raw_garmin (phase 2)      → ~/suivi-perso-data/lake/raw/garmin/date=YYYY-MM-DD/garmin.parquet
       (python-garminconnect, tokens dans ~/suivi-perso-data/secrets/garmin via make garmin-login)
   raw_activitywatch_android_events → ~/suivi-perso-data/lake/raw/activitywatch_android/date=YYYY-MM-DD/events.parquet
       (base SQLite déposée par ActivityWatch Android via Phone Link, dossier = ANDROID_SYNC_DIR)
   dbt build (DuckDB)        → ~/suivi-perso-data/warehouse/suivi.duckdb
       staging → intermediate → marts   (+ seeds = référentiels)
```

- Jeux : `assets/jeux.py` cherche dans IGDB les titres des jeux probables (`raw_igdb_jeux`,
  secrets dans `~/suivi-perso-data/secrets/igdb.env`, à ne jamais lire) → `dim_jeu`
  (rattachée à `dim_application`). Genre : un seul par jeu, écrit par l'utilisateur dans `genres_jeux.csv`. Les lanceurs (`lanceur`) ne sont pas du temps de jeu.
- `src/suivi_perso/` : `config.py` (tout vient de variables d'env), `utils.py` (parse_ts, chemin de partition, écriture Parquet atomique), `sources/` (un module par accès à une source : `activitywatch`, `activitywatch_android`,
  `garmin` (tokens uniquement), `igdb`), `partitions.py` (partitions quotidiennes),
  `evenements_activitywatch.py` (extraction brute commune PC/téléphone),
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
  saute si la source est injoignable, et `run_key` daté pour retenter une fois par jour. Les
  journées déjà tentées sont écartées avant la limite par passage (sinon les échecs bloquent
  les suivantes) : réutiliser `journees_a_lancer`.
- **dbt** : `stg_<source>__<entité>` (vues), `int_<source>__<...>` (vues), `fct_*`/`dim_*`
  (tables) dans `marts`. Sources Parquet via `meta.external_location` + `meta.dagster.asset_key`
  vers l'asset d'ingestion. Pas de `hive_types` avec accolades dans `external_location`
  (conflit avec le `format_map` de dbt-duckdb) : caster dans le staging.
- **Journée = minuit → minuit** (Europe/Paris), pour toutes les sources. Dans les marts, la date
  s'appelle toujours `journee` et se joint à `dim_calendrier`.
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
make garmin-login  # connexion Garmin interactive (une fois ; à relancer si tokens refusés)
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
- **dbt : `--project-dir` toujours absolu.** Un `dbt parse --project-dir dbt` (relatif) inscrit
  `root_path: dbt` dans le manifest, que le partial parsing conserve ; Dagster lance dbt depuis
  `dbt/` et les seeds avec `column_types` (chargés par `read_csv`) cherchent alors
  `dbt/seeds/...` → « No files found ». En cas de doute : supprimer
  `dbt/target/partial_parse.msgpack` et reparser.
- **Source pas encore alimentée** : un `read_parquet` sur un glob vide casse tout le `dbt build`.
  Le staging Garmin passe par la macro `fichiers_presents()` (staging vide sinon) ; pas de
  tests dbt directement sur une telle source.
- **Garmin** : partition = jour calendaire, et le sommeil d'un jour est la nuit qui se TERMINE ce
  jour-là (convention Garmin). La nuit de D-1 → D n'arrive donc qu'avec la partition D (ingérée
  le lendemain). `fct_sommeil_nuit.journee` est donc le jour du réveil.
- **Garmin, réingestion** : un sommeil ou un résumé déjà rempli n'est jamais remplacé par une
  réponse vide (404, 204, nuit vide) ; les activités suivent toujours la dernière réponse.
- **ActivityWatch Android** : la synchro dépose UNE base SQLite avec tout l'historique, réécrite à
  chaque fois ; l'asset en copie d'abord le fichier en local (montage Phone Link fragile pour
  SQLite) puis extrait la journée de la partition. Pas de bucket AFK : écran allumé = actif, donc le
  téléphone saute la jointure de présence (`int_activitywatch__fenetres_actives`). Les URL
  Android n'ont pas de `https://` (domaine extrait avec schéma facultatif). `appareil` = `pc` |
  `telephone` en staging et intermédiaire ; les marts distinguent les machines par
  `hostname` (`dim_appareil`). Sans fichier Android, le staging n'a que le PC
  (`fichiers_presents`). Les tests d'asset évitent de matérialiser un échec : le retry attend 2 × 60 s.
- **Changement d'heure** : ne jamais calculer une durée avec des heures locales sans fuseau
  (fausse d'une heure deux nuits par an) ; partir des horodatages GMT (`minutes_au_lit`).

## État au 29/11/2026

Phase 1 **validée sur la vraie machine** : WSL en NAT, ActivityWatch (aw-server Python v0.14.3,
`host = "0.0.0.0"` respecté) joint depuis WSL, services systemd actifs (linger), rattrapage
22/11 → 28/11 ingéré, `dbt build` 27/27. Extension aw-watcher-web installée dans Brave le 29/11
(bucket `aw-watcher-web-brave_ARSLANE` ; un bucket orphelin `aw-watcher-web-brave` d'1 événement
vide, sans effet). Seeds complétés (jeux, Novel-keepers).

Démarrage auto (`deploy/windows/demarrer-wsl-au-login.ps1`) validé : l'ingestion se lance à
chaque allumage du PC, l'IP `auto` et l'écoute 0.0.0.0 tiennent après un reboot.

## Phase 2 : Garmin en place (release v0.1.0, 01/12/2026)

Garmin (sommeil, résumé quotidien, activités → `fct_sommeil_nuit`, `fct_activite_sportive`,
`fct_sante_jour`) est mergé sur `main` et validé contre la vraie API (comptes des marts vérifiés
le 30/11). Activation : `make garmin-login`, `make install`, `make restart`. Repli si l'API
casse : export RGPD / fichiers FIT. Versions : tag `vX.Y.Z` + release GitHub, et monter
`version` dans `pyproject.toml` avant de tagger. **À chaque release, mettre à jour
`docs/cadrage.md`** (date, feuille de route, décisions, points ouverts), puis reporter les
changements dans le projet claude.ai « Suivi personel ». Release v0.2.0 (17/12) : ActivityWatch Android,
validé sur la vraie base du téléphone (colonne `appareil` : `pc` | `telephone`).

## Points mineurs mis de côté (relecture du 30/11/2026)

À traiter plus tard, non bloquants (`feat/garmin` est mergée) :

- **Cas « aucun fichier Garmin » non testé** : dans la suite complète, `test_garmin.py` écrit des
  Parquet avant `test_pipeline.py`, la branche vide de `stg_garmin__donnees` n'est donc pas
  exercée. Ajouter un test avec un `SUIVI_DATA_DIR` sans Garmin, et neutraliser
  `GARMIN_START_DATE` / `GARMIN_TOKENSTORE` dans `tests/conftest.py`.
- **dbt retardé** : `dbt_apres_ingestion` attend qu'aucune ingestion ne soit en file ; un
  rattrapage Garmin avec relances peut retarder la transformation d'ActivityWatch de plusieurs
  heures.
- **Métadonnée `sommeil_present`** : vraie même sans montre portée (DTO vide). Réutiliser
  `_est_rempli` dans `assets/garmin.py`.
- **Coût API** : 5 à 6 appels par journée (connexion comprise), pas 3. Corriger `.env.example`,
  `config.py` et `docs/cadrage.md`.
- **`make garmin-login`** : trace Python sur un 429 ou une coupure réseau pendant la
  vérification des tokens existants (`scripts/garmin_login.py`).
- **Doc** : le README n'explique pas l'activation de Garmin (`make garmin-login`,
  `GARMIN_START_DATE`, `make install` puis `make restart`).

## Prochaines étapes (phase 2, voir docs/cadrage.md)

Parsing des chapitres lus (URL/titres),
saisie manuelle de la lecture (Notion ou formulaire), outil d'exploration (Evidence / Jupyter).
