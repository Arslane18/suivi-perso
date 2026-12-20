# Cadrage — Suivi personnel des habitudes (projet Data Engineering)

_Dernière mise à jour : 20/12/2026. Copie de travail du cadrage tenu dans le projet claude.ai « Suivi personel »._

## Objectifs
1. Suivre mes habitudes personnelles à partir de mes appareils connectés et de saisies manuelles.
2. Monter en compétences en Data Engineering (cible : poste DE, cloud AWS).

## Contraintes
- Budget : 50 €/mois maximum, objectif < 5 €/mois.
- **Données de santé brutes (Garmin) : ne quittent jamais le PC.** Les agrégats (moyennes, totaux hebdomadaires) peuvent sortir.
- Usage du téléphone et du PC : non sensible, peut aller dans le cloud.
- PC Windows + WSL2, allumé tous les jours → l'orchestration locale est viable.
- Exécution « quand c'est possible » : un retard est acceptable, avec rattrapage (catch-up).

## Habitudes suivies → sources

| Habitude | Source | Méthode | Zone |
|---|---|---|---|
| Sommeil (heure de coucher, durée), sport | Montre Garmin | `python-garminconnect` (fragile : changement d'authentification Garmin en mars 2026) ; repli : export RGPD / fichiers FIT | PC (brut) |
| Allumage du PC, gaming, YouTube sur PC | ActivityWatch desktop + extension navigateur `aw-watcher-web` | API REST locale | PC → S3 |
| Jeux : nom et genre | Titres de fenêtre ActivityWatch → API IGDB | Enrichissement ; genre choisi à la main | PC |
| Genre des vidéos YouTube | Titres et URL ActivityWatch → API YouTube Data (`categoryId`) | Enrichissement | PC → S3 |
| Insta, YouTube mobile, Webtoon (temps passé) | ActivityWatch Android (Nothing Phone) | Synchronisation vers le PC (Phone Link) | PC → S3 |
| Lecture web (Novel-keepers) : temps, chapitres | URL et titres d'onglets ActivityWatch (PC + navigateur mobile) → parsing des chapitres | Pas d'API connue | PC → S3 |
| Chapitres Webtoon, lecture papier (pages, durée) | Saisie manuelle | Base Notion ou formulaire | Cloud |
| Commits, pushes, lignes de code | API GitHub | Lambda | AWS |
| Écoute musicale | Deezer : **plus de création d'app sur l'API officielle** → pistes : API interne via cookie ARL, export RGPD, scrobbling Last.fm | À trancher | AWS ou PC |

## Architecture cible (hybride)
- **PC (WSL2)** : Dagster OSS (orchestration), dbt-core + DuckDB (entrepôt local complet), lac local en Parquet. Ingestion de Garmin, d'ActivityWatch (PC et Android) et d'IGDB.
- **AWS (serverless)** : EventBridge Scheduler → Lambda (GitHub, musique) → S3 (zone brute). Infrastructure en Terraform, IAM au moindre privilège, alerte AWS Budgets à 10 €.
- **Règle de flux** : la donnée santé brute reste sur le PC ; tout le reste et les agrégats peuvent être poussés dans S3.
- **Bonus (phase 5)** : entrepôt cloud sur les données non sensibles, Snowflake (~2,60 $/crédit Standard en UE, quelques €/mois) ou S3 + Iceberg + Athena.

## Choix techniques retenus
- **Orchestrateur : Dagster OSS en local** (gratuit). Dagster+ Solo écarté (10 $/mois + crédits facturés dès le premier depuis mai 2026). Airflow reste un plan B, sans changement d'architecture.
- **Transformation : dbt** (adaptateur DuckDB d'abord, changement d'adaptateur possible plus tard).
- **Databricks : écarté** (surdimensionné).
- **Développement : Claude Code** dans le dépôt (contexte dans `CLAUDE.md`).

## Décisions de la phase 1
- **Exécution : uv natif + services systemd utilisateur dans WSL** (daemon + webserver). Docker Compose reporté à la phase 5.
- **Code dans le dépôt GitHub `Arslane18/suivi-perso`**, cloné dans `~` sous WSL. **Données hors du dépôt** dans `~/suivi-perso-data` (lac Parquet, `suivi.duckdb`, instance Dagster).
- **Réseau WSL : NAT (par défaut), pas `mirrored`** (29/11). Le mode mirrored casse les connexions TCP de WSL vers `127.0.0.1` côté Windows sur WSL 2.6.3 (microsoft/WSL#40343, non corrigé). ActivityWatch écoute sur `0.0.0.0`, avec une règle de pare-feu limitée à l'interface `vEthernet (WSL)`. Le code retrouve l'IP de Windows depuis la passerelle WSL (`AW_BASE_URL=auto`), car elle change à chaque démarrage. `localhost:3000` reste accessible depuis Windows. Tâche planifiée Windows pour démarrer WSL à l'ouverture de session.
- **Ingestion** : une partition = une journée civile Europe/Paris, un fichier Parquet réécrit en entier (idempotent), événements découpés aux bornes de la journée.
- **Pas de cron** : sensor de rattrapage toutes les 15 min (journées terminées manquantes, 14 au maximum par passage, saut si ActivityWatch est injoignable) ; un seul `dbt build` par lot d'ingestion.
- **Journée = minuit → minuit** (Europe/Paris), la même pour toutes les sources. Remplace la journée 05:00 → 05:00 (08/12), jugée peu cohérente.
- **Temps actif** = fenêtre au premier plan ∩ présence (hors AFK) ; web = onglet actif ∩ navigateur au premier plan ∩ présence. Navigation privée exclue des marts.
- Versions : Dagster 1.13, dagster-dbt 0.29, dbt-core 1.12, dbt-duckdb 1.11, DuckDB 2.0, Python 3.12.

## Décisions de la phase 2 (Garmin)
- **`python-garminconnect` ≥ 0.3.21** (n'utilise plus garth, tient compte du changement d'authentification de 2026). Connexion interactive une seule fois (`make garmin-login`, MFA géré) ; Dagster ne recharge que les tokens (`~/suivi-perso-data/secrets/garmin`, 0600), jamais le mot de passe.
- **Une partition = un jour calendaire Garmin** ; trois appels de données par jour (sommeil, résumé quotidien, activités), soit 5 à 6 appels avec la connexion. JSON brut conservé dans le Parquet local.
- **Rattrapage + reprise** : journées manquantes, plus les 3 derniers jours réingérés une fois par jour (synchronisation tardive de la montre). Une seule ingestion Garmin à la fois (limite de concurrence).
- **Marts** : `fct_sommeil_nuit` (`journee` = jour du réveil, convention Garmin), `fct_activite_sportive`, `fct_sante_jour` (jour calendaire, jours où la montre est portée).

## Décisions de la phase 2 (ActivityWatch Android)
- **Transport : synchro de l'appli ActivityWatch Android + Lien avec Windows (Phone Link).** L'appli dépose dans `Documents/ActivityWatchSync` une base SQLite (tables `buckets`, `events`, horodatages en ns UTC) avec tout l'historique du téléphone, réécrite à chaque synchro. Vue depuis WSL sous `/mnt/c/Users/<utilisateur>/CrossDevice/<téléphone>/storage/...` (`ANDROID_SYNC_DIR`).
- **Ingestion** : même principe que le PC (partition = journée Europe/Paris, Parquet réécrit en entier, même schéma brut). La base est copiée en local avant lecture. Rattrapage + reprise des 2 derniers jours (synchro tardive).
- **Modèle** : colonne `appareil` (`pc` | `telephone`) dans le staging, l'intermédiaire et les marts d'écran et de web. Dans les marts, remplacée depuis le modèle v10 par `dim_appareil` (`hostname`).
- **Temps actif sur téléphone** : pas de bucket AFK, le watcher ne journalise que l'écran allumé, donc écran allumé = actif. Le lanceur d'écran d'accueil compte comme `systeme`.
- **Web sur téléphone** : les URL n'ont pas de `https://` ; le domaine est extrait avec un schéma facultatif. Navigation privée exclue, comme sur PC.
- **Hors périmètre pour l'instant** : buckets `media.playback` (musique) et `os.lockscreen.unlocks` (déverrouillages), présents dans le brut mais pas modélisés.

## Décisions de la phase 2 (jeux)
- **Reconnaissance par IGDB** : le titre de fenêtre des jeux probables est cherché dans IGDB, une fois par exécutable (`raw_igdb_jeux`, lancé avant `dbt build`). Seuls les titres qui peuvent raisonnablement être des noms de jeux sortent du PC. Une panne d'IGDB ne fait pas échouer le run.
- **Référentiels** : `corrections_jeux.csv` (nom à chercher quand le titre ne convient pas) et `genres_jeux.csv` (un seul genre par jeu, choisi à la main).
- **Marts** : `dim_jeu`, rattachée à `dim_application` ; le temps de jeu se lit dans `fct_activitywatch_application`. Les lanceurs ne comptent pas comme du temps de jeu.

## Modèle de données (v10, validé et implémenté le 20/12)
Schéma en flocon autour de `dim_calendrier`, **implémenté dans dbt**. Source du schéma : [`modele-donnees-v10.drawio`](modele-donnees-v10.drawio).

```mermaid
erDiagram
    dim_jeu ||--o{ dim_application : ""
    dim_categorie ||--o{ dim_application : ""
    dim_categorie ||--o{ dim_domaine : ""
    dim_appareil ||--o{ fct_activitywatch_application : ""
    dim_application ||--o{ fct_activitywatch_application : ""
    dim_appareil ||--o{ fct_activitywatch_web : ""
    dim_domaine ||--o{ fct_activitywatch_web : ""
    dim_calendrier ||--o{ fct_activitywatch_application : ""
    dim_calendrier ||--o{ fct_activitywatch_web : ""
    dim_calendrier ||--o| fct_sommeil_nuit : ""
    dim_calendrier ||--o{ fct_sommeil_phase : ""
    dim_phase_sommeil ||--o{ fct_sommeil_phase : ""
    dim_calendrier ||--o| fct_sante_jour : ""
    dim_calendrier ||--o{ fct_activite_sportive : ""
    dim_type_activite ||--o{ fct_activite_sportive : ""
    dim_type_seance ||--o{ fct_activite_sportive : ""
```

- **ActivityWatch (haut du schéma validé le 17/12)** : deux faits au lieu de quatre. `fct_activitywatch_application` (journee, appareil_id, application_id, minutes_actives) et `fct_activitywatch_web` (journee, appareil_id, domaine_id, minutes_actives) remplacent `fct_journee_pc`, `fct_temps_ecran_app_jour`, `fct_temps_web_domaine_jour` et `fct_temps_jeu_jour`.
- **Dimensions** : `dim_appareil` (appareil_id, hostname), `dim_application` (application_id, nom_application, application_cle = clé métier unique, jeu_id, categorie_id), `dim_jeu` (jeu_id, nom_jeu, genre), `dim_categorie` (categorie_id, nom_categorie), `dim_domaine` (domaine_id, domaine, categorie_id), `dim_calendrier`.
- La catégorie dépend de l'application ou du domaine : elle est portée par les dimensions, plus par les faits. Le genre ne reste que dans `dim_jeu`. Colonnes `est_navigateur` et `type_appareil` supprimées : PC et téléphone se distinguent par `hostname` seul.
- L'heure d'allumage du PC se recalcule depuis le staging (première activité du jour). Évolution possible : grain à l'heure avec une dimension heure.
- **Sommeil** : `fct_sommeil_nuit`, une ligne par nuit (journee = réveil, heure_coucher, heure_lever, minutes_nuit, minutes_sommeil, nb_moments_agites, score_sommeil, vfc_nuit_ms). Les minutes par phase passent dans `fct_sommeil_phase` (journee, phase_id, minutes), avec `dim_phase_sommeil` (profond, léger, paradoxal, éveil). `minutes_nuit` (ex-`minutes_au_lit`) = endormissement → réveil détectés par la montre. `nb_moments_agites` vient de `restlessMomentsCount`. Un test dbt (en avertissement) vérifie que la somme des phases ≈ `minutes_nuit`.
- **Sport** : une seule table de faits, `fct_activite_sportive`, une ligne par séance (activite_id, journee, type_activite_id, type_seance_id, debut_local, minutes, minutes_en_mouvement, distance_km, calories, fc_moyenne, fc_max). `dim_type_activite` (course, vélo, natation…) et `dim_type_seance` (Base, Tempo, Seuil, Sprint…, indépendant du type d'activité). Le type de séance reprend le libellé calculé par Garmin (`trainingEffectLabel` de l'activité), sans saisie manuelle. Mesures propres à un sport : à traiter quand elles arriveront.
- **Santé du jour** : `fct_sante_jour`, reliée au seul calendrier : journee, pas, fc_repos, etages_montes, calories_actives, calories_repos (nouvelle), stress_moyen. Retirées : minutes d'intensité, distance, body battery.

## Restitution
- **Exploration** : locale avec DuckDB UI (en lecture seule pour ne pas bloquer dbt), Jupyter, Evidence ; Metabase en Docker en option.
- **Bilan hebdomadaire** : job Dagster le dimanche → mail HTML avec graphiques (via Amazon SES, pour pratiquer AWS) et/ou page Notion. Contient uniquement des agrégats.

## Estimation des coûts
| Poste | Coût mensuel estimé |
|---|---|
| Lambda + EventBridge + S3 (+ SES) | quelques centimes (à vérifier avec l'offre gratuite AWS actuelle) |
| Dagster OSS, dbt, DuckDB | 0 € |
| Snowflake (bonus) | ~1 à 4 € |
| **Total** | **< 5 €** |

## Feuille de route
1. Socle local : WSL2 + Dagster + dbt + DuckDB + ActivityWatch PC, pipeline de bout en bout. **→ Fait, validé sur le PC.**
2. Garmin, ActivityWatch Android, jeux, lecture (parsing des URL), saisie manuelle, outil d'exploration. **→ Garmin (v0.1.0) et ActivityWatch Android (v0.2.0) validés sur les vraies données ; jeux (IGDB) en place. Restent la lecture, la saisie manuelle et l'exploration. Modèle de données v10 implémenté (20/12).**
3. AWS : Terraform, Lambdas GitHub et musique → S3, synchronisation avec le PC.
4. Bilan hebdomadaire (mail / Notion).
5. Bonus CV : CI/CD GitHub Actions, tests de qualité des données, Snowflake ou Iceberg/Athena, Docker Compose.

## Points ouverts
- Source musique : Deezer (ARL / export RGPD / Last.fm) ou passage à un autre service.
- Format de saisie manuelle de la lecture (Notion vs formulaire).
- Canal du bilan hebdomadaire : mail, Notion, ou les deux.
