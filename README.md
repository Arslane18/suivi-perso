# suivi-perso

Suivi de mes habitudes personnelles (écran, sommeil, sport, lecture, musique...) à partir de mes
appareils connectés : une plateforme de données personnelle, montée comme un projet de
Data Engineering.

**Phase 1 (ce dépôt aujourd'hui) : le socle local.**
ActivityWatch (PC Windows) → Dagster → lac Parquet → dbt + DuckDB, de bout en bout, orchestré
« quand c'est possible » avec rattrapage automatique.

```
Windows                              WSL2 (Ubuntu, systemd)
┌──────────────────┐   REST :5600    ┌────────────────────────────────────────────────────────┐
│ ActivityWatch    │ ──────────────▶ │ Dagster                                                │
│  window/afk/web  │  (NAT, auto)    │  raw_activitywatch_events  (1 partition / jour, Paris) │
└──────────────────┘                 │        │ écrit                                         │
                                     │        ▼                                               │
                                     │  ~/suivi-perso-data/lake/raw/activitywatch/            │
                                     │        date=YYYY-MM-DD/events.parquet                  │
                                     │        │ lu par                                        │
                                     │        ▼                                               │
                                     │  dbt build → ~/suivi-perso-data/warehouse/suivi.duckdb │
                                     │    staging → intermediate → marts                      │
                                     └────────────────────────────────────────────────────────┘
```

## Principes

- **Les données ne sont jamais dans git.** Elles vivent dans `SUIVI_DATA_DIR`
  (par défaut `~/suivi-perso-data`). Le dépôt ne contient que du code.
- **Ingestion idempotente** : une journée = un fichier Parquet réécrit en entier. On peut
  rejouer n'importe quelle journée sans créer de doublons.
- **Pas de cron fixe** : le PC n'est pas allumé à heure fixe. Le sensor
  `rattrapage_activitywatch` vérifie toutes les 15 min quelles journées terminées manquent et
  les ingère (14 au maximum par passage). Il attend si ActivityWatch ne répond pas.
  `dbt_apres_ingestion` lance ensuite **un seul** `dbt build` par lot.
- **Journée = minuit → minuit** (Europe/Paris) : une partie de jeu de 23h à 0h30 est répartie
  entre les deux journées.
- **Temps actif = temps réel** : fenêtre au premier plan ∩ présence (hors AFK). Pour le web,
  on ajoute la condition « navigateur au premier plan » : un onglet YouTube ouvert derrière
  un jeu ne compte pas.

## Reconnaissance des jeux (IGDB)

Créer une application sur <https://dev.twitch.tv/console>, puis un fichier
`~/suivi-perso-data/secrets/igdb.env` (`chmod 600`) :

```
IGDB_CLIENT_ID=...
IGDB_CLIENT_SECRET=...
```

Seul le titre de fenêtre d'un jeu probable est envoyé à IGDB. Un jeu non reconnu apparaît
dans la métadonnée `a_verifier` de l'asset `raw_igdb_jeux` : ajouter une ligne dans
`dbt/seeds/corrections_jeux.csv`.

Le genre de chaque jeu s'écrit à la main dans `dbt/seeds/genres_jeux.csv` (un seul par jeu).
`dbt build` avertit tant qu'un jeu reconnu n'en a pas.

## Installation (WSL2)

### 1. Côté Windows (une seule fois)

WSL reste en **réseau NAT** (le mode par défaut). Le mode `mirrored` est écarté à cause d'un
bug de WSL 2.6/2.7 : les connexions TCP de WSL vers `127.0.0.1` côté Windows n'aboutissent
pas ([microsoft/WSL#40343](https://github.com/microsoft/WSL/issues/40343)).

1. Remplacer le contenu de `%UserProfile%\.wslconfig` par celui de
   [`deploy/windows/wslconfig.example`](deploy/windows/wslconfig.example), lancer
   `wsl --shutdown`, puis rouvrir un terminal WSL (l'interface `vEthernet (WSL)` doit exister).
2. ActivityWatch doit tourner, avec l'extension `aw-watcher-web` dans le navigateur.
3. Dans **PowerShell en administrateur** :
   ```powershell
   powershell -ExecutionPolicy Bypass -File \\wsl$\Ubuntu\home\<toi>\suivi-perso\deploy\windows\ouvrir-activitywatch-a-wsl.ps1
   ```
   Le script fait écouter ActivityWatch sur `0.0.0.0` et n'autorise le port 5600 que sur
   l'interface WSL (le réseau local reste fermé).
4. Quitter ActivityWatch et le relancer normalement (pas en admin). Si Windows propose
   d'autoriser l'accès réseau, cliquer sur **Annuler**.

Côté code, `AW_BASE_URL=auto` retrouve l'IP de Windows (la passerelle de WSL) à chaque appel,
car elle change à chaque redémarrage.

### 2. Côté WSL

```bash
# systemd doit être actif (sinon : [boot] systemd=true dans /etc/wsl.conf + wsl --shutdown)
git clone git@github.com:<toi>/suivi-perso.git ~/suivi-perso
cd ~/suivi-perso
make install        # .env, dépendances, manifest dbt, services systemd, vérif ActivityWatch
```

Relis `.env`, en particulier `SUIVI_START_DATE` (première journée à ingérer). Ensuite :
<http://localhost:3000>. Les sensors sont actifs par défaut, et le rattrapage démarre dans
les 15 minutes.

### 3. Démarrage automatique (optionnel mais recommandé)

```powershell
powershell -ExecutionPolicy Bypass -File \\wsl$\Ubuntu\home\<toi>\suivi-perso\deploy\windows\demarrer-wsl-au-login.ps1
```

Cette commande crée une tâche planifiée qui démarre WSL (et donc Dagster) à l'ouverture de
session, sans fenêtre.

## Au quotidien

| Commande         | Effet                                                          |
|------------------|----------------------------------------------------------------|
| `make test`      | Tests : faux ActivityWatch → Parquet → dbt → assertions métier |
| `make dev`       | Dagster en mode dev (sans systemd)                             |
| `make dbt-build` | dbt seul                                                       |
| `make fake-aw`   | Faux ActivityWatch sur `:5666` (démo sans données réelles)     |
| `make logs`      | Journaux des services                                          |
| `make restart`   | Après un `git pull`                                            |

**Explorer les données** : ouvrir l'entrepôt **en lecture seule** pour ne pas bloquer dbt
(DuckDB n'accepte qu'un seul écrivain à la fois) :

```bash
duckdb -readonly ~/suivi-perso-data/warehouse/suivi.duckdb -ui
```

## Modèles

| Couche       | Modèle                           | Contenu                                          |
|--------------|----------------------------------|--------------------------------------------------|
| staging      | `stg_activitywatch__events`      | Événements en heure locale, JSON brut            |
|              | `stg_activitywatch__fenetres`    | App + titre au premier plan                      |
|              | `stg_activitywatch__afk`         | Présence / absence                               |
|              | `stg_activitywatch__web`         | Onglet actif, domaine extrait                    |
| intermediate | `int_activitywatch__fenetres_actives` | Fenêtres ∩ présence, catégorisées          |
|              | `int_activitywatch__web_actif`   | Web ∩ navigateur au premier plan ∩ présence      |
| marts        | `dim_jeu`                        | 1 ligne / jeu reconnu, avec son genre            |
| marts        | `fct_temps_jeu_jour`             | temps de jeu par jour et par jeu                 |
| marts        | `dim_calendrier`                 | 1 ligne / jour : semaine, week-end, fériés       |
| marts        | `fct_journee_pc`                 | 1 ligne / jour : début, fin, minutes par usage   |
|              | `fct_temps_ecran_app_jour`       | Minutes par application                          |
|              | `fct_temps_web_domaine_jour`     | Minutes par domaine (hors navigation privée)     |

**Catégories** : `dbt/seeds/categories_applications.csv` et `categories_domaines.csv`. Les
applications inconnues tombent dans `autre`. Pour trouver les jeux à ajouter :

```sql
select application, sum(minutes_actives) m from marts.fct_temps_ecran_app_jour
where categorie = 'autre' group by 1 order by m desc;
```

## Feuille de route

1. ✅ Socle local : WSL2 + Dagster + dbt + DuckDB + ActivityWatch PC
2. Garmin (données brutes uniquement locales), ActivityWatch Android, lecture, saisie manuelle
3. AWS : Terraform, Lambdas GitHub + musique → S3
4. Bilan hebdomadaire (mail SES / Notion), agrégats uniquement
5. CI GitHub Actions, qualité de données, Snowflake ou Iceberg/Athena
