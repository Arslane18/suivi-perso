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
│ ActivityWatch PC │ ──────────────▶ │ Dagster                                                │
│  window/afk/web  │  (NAT, auto)    │  raw_activitywatch_events  (1 partition / jour, Paris) │
└──────────────────┘                 │  raw_activitywatch_android_events  (idem)              │
┌──────────────────┐  base SQLite    │        │ écrit                                         │
│ ActivityWatch    │ ──────────────▶ │        ▼                                               │
│  Android         │  Phone Link     │  ~/suivi-perso-data/lake/raw/activitywatch[_android]/  │
│  (écran, web)    │  (copie locale) │        date=YYYY-MM-DD/events.parquet                  │
└──────────────────┘                 │        │ lu par                                        │
                                     │        ▼                                               │
                                     │  dbt build → ~/suivi-perso-data/warehouse/suivi.duckdb │
                                     │    staging → intermediate → marts  (appareil: pc | tel)│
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
  `rattrapage_android` fait de même pour le téléphone (il attend si la base synchronisée est
  absente et réingère les 2 derniers jours, la synchro étant tardive).
  `dbt_apres_ingestion` lance ensuite **un seul** `dbt build` par lot.
- **Android : une base, pas un fichier par jour.** Le téléphone réécrit une seule base SQLite
  avec tout son historique ; chaque partition en extrait sa journée. La base est copiée en local
  avant lecture (le montage Phone Link est fragile pour SQLite). Dossier : `ANDROID_SYNC_DIR`.
- **Journée = minuit → minuit** (Europe/Paris) : une partie de jeu de 23h à 0h30 est répartie
  entre les deux journées.
- **Temps actif = temps réel** : fenêtre au premier plan ∩ présence (hors AFK). Pour le web,
  on ajoute la condition « navigateur au premier plan » : un onglet YouTube ouvert derrière
  un jeu ne compte pas. Sur le téléphone, il n'y a pas de bucket AFK : écran allumé = actif.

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
| staging      | `stg_activitywatch__events`      | Événements PC + téléphone, `appareil`, heure locale, JSON brut |
|              | `stg_activitywatch__fenetres`    | App + titre au premier plan (PC : exécutable, téléphone : nom de l'appli) |
|              | `stg_activitywatch__afk`         | Présence / absence (PC seulement)                |
|              | `stg_activitywatch__web`         | Onglet actif, domaine extrait (URL avec ou sans `https://`) |
| intermediate | `int_activitywatch__fenetres_actives` | PC : fenêtres ∩ présence ; téléphone : écran allumé ; catégorisées |
|              | `int_activitywatch__web_actif`   | Web ∩ navigateur au premier plan (∩ présence sur PC) |
|              | `fct_sommeil_nuit`, `fct_sommeil_phase` | 1 ligne / nuit, et 1 / nuit et phase (`dim_phase_sommeil`) |
|              | `fct_activite_sportive`          | 1 ligne / séance (`dim_type_activite`, `dim_type_seance`) |
|              | `fct_sante_jour`                 | 1 ligne / jour : pas, FC de repos, calories, stress |
| marts        | `dim_calendrier`                 | 1 ligne / jour : semaine, week-end, fériés       |
|              | `dim_appareil`                   | 1 ligne / machine (`hostname`)                   |
|              | `dim_application`                | 1 ligne / application, avec catégorie et jeu     |
|              | `dim_domaine`                    | 1 ligne / domaine web, avec catégorie            |
|              | `dim_categorie`                  | Catégories d'applications et de domaines         |
|              | `dim_jeu`                        | 1 ligne / jeu reconnu, avec son genre            |
|              | `fct_activitywatch_application`  | Minutes par jour, appareil et application        |
|              | `fct_activitywatch_web`          | Minutes par jour, appareil et domaine (hors navigation privée) |

`appareil` (`pc` | `telephone`) existe en staging et en intermédiaire ; dans les marts, les
machines se distinguent par `hostname`. Le temps web est déjà compté dans celui du navigateur.
Sans fichier Android, le staging n'a que le PC.

**Catégories** : `dbt/seeds/categories_applications.csv` et `categories_domaines.csv`. Les
applications inconnues tombent dans `autre`. Pour trouver les jeux à ajouter :

```sql
select a.nom_application, sum(f.minutes_actives) m
from marts.fct_activitywatch_application f
join marts.dim_application a using (application_id)
join marts.dim_categorie c using (categorie_id)
where c.nom_categorie = 'autre' group by 1 order by m desc;
```

## Feuille de route

1. ✅ Socle local : WSL2 + Dagster + dbt + DuckDB + ActivityWatch PC
2. Garmin (données brutes uniquement locales) ✅, ActivityWatch Android ✅, lecture, saisie manuelle
3. AWS : Terraform, Lambdas GitHub + musique → S3
4. Bilan hebdomadaire (mail SES / Notion), agrégats uniquement
5. CI GitHub Actions, qualité de données, Snowflake ou Iceberg/Athena
