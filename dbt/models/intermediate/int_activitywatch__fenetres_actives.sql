-- Temps réellement actif par fenêtre : intersection des fenêtres au premier plan
-- avec les périodes de présence (not-afk) sur la même machine.
-- C'est la même logique que la vue « Activity » d'ActivityWatch.
--
-- Téléphone : le watcher Android n'enregistre que l'écran allumé (pas de bucket AFK),
-- donc chaque fenêtre est déjà « présente » et reprise telle quelle.
with presence as (
    select hostname, debut_local, fin_local
    from {{ ref('stg_activitywatch__afk') }}
    where est_present
),

intersection_pc as (
    select
        f.appareil,
        f.hostname,
        f.application,
        f.application_cle,
        f.titre,
        greatest(f.debut_local, p.debut_local) as debut_local,
        least(f.fin_local, p.fin_local)        as fin_local
    from {{ ref('stg_activitywatch__fenetres') }} as f
    inner join presence as p
        on  f.hostname = p.hostname
        and f.debut_local < p.fin_local
        and f.fin_local   > p.debut_local
    where f.appareil = 'pc'
),

ecran_allume as (
    select appareil, hostname, application, application_cle, titre, debut_local, fin_local
    from {{ ref('stg_activitywatch__fenetres') }}
    where appareil = 'telephone'
),

intersection as (
    select * from intersection_pc
    union all
    select * from ecran_allume
)

select
    i.*,
    epoch(i.fin_local - i.debut_local)                      as duree_s,
    cast(i.debut_local as date) as journee,
    -- Un jeu reconnu par IGDB compte comme du jeu, même absent du référentiel.
    case when j.jeu_id is not null then 'gaming' else coalesce(c.categorie, 'autre') end as categorie,
    j.jeu_id,
    coalesce(c.est_navigateur, false)                       as est_navigateur
from intersection as i
left join {{ ref('categories_applications') }} as c
    on i.application_cle = c.application_cle
left join {{ ref('stg_igdb__jeux') }} as j
    on i.application_cle = j.application_cle
where i.fin_local > i.debut_local
