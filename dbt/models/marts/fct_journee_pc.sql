-- Une ligne par journée et par PC : bornes d'utilisation et temps par grande catégorie.
-- Brique de base du bilan hebdomadaire (agrégats seulement, rien de brut).
with fenetres as (
    select
        journee,
        hostname,
        min(debut_local)                                             as premiere_activite,
        max(fin_local)                                               as derniere_activite,
        sum(duree_s)                                                 as actif_s,
        sum(duree_s) filter (where categorie = 'gaming')             as gaming_s,
        sum(duree_s) filter (where categorie = 'dev')                as dev_s,
        sum(duree_s) filter (where categorie = 'navigateur')         as navigateur_s
    from {{ ref('int_activitywatch__fenetres_actives') }}
    where appareil = 'pc'
    group by all
),

web as (
    select
        journee,
        hostname,
        sum(duree_s) filter (where domaine in ('youtube.com', 'youtu.be')) as youtube_s,
        sum(duree_s) filter (where categorie = 'reseaux_sociaux')          as reseaux_sociaux_s
    from {{ ref('int_activitywatch__web_actif') }}
    where appareil = 'pc'
    group by all
)

select
    f.journee,
    f.hostname,
    f.premiere_activite,
    f.derniere_activite,
    round(f.actif_s / 60, 1)                            as minutes_actives,
    round(coalesce(f.gaming_s, 0) / 60, 1)              as minutes_gaming,
    round(coalesce(f.dev_s, 0) / 60, 1)                 as minutes_dev,
    round(coalesce(f.navigateur_s, 0) / 60, 1)          as minutes_navigateur,
    round(coalesce(w.youtube_s, 0) / 60, 1)             as minutes_youtube,
    round(coalesce(w.reseaux_sociaux_s, 0) / 60, 1)     as minutes_reseaux_sociaux
from fenetres as f
left join web as w using (journee, hostname)
