-- Temps réellement actif par fenêtre : intersection des fenêtres au premier plan
-- avec les périodes de présence (not-afk) sur la même machine.
-- C'est la même logique que la vue « Activity » d'ActivityWatch.
with presence as (
    select hostname, debut_local, fin_local
    from {{ ref('stg_activitywatch__afk') }}
    where est_present
),

intersection as (
    select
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
)

select
    i.*,
    epoch(i.fin_local - i.debut_local)                      as duree_s,
    cast(i.debut_local - interval ({{ var('heure_bascule_journee') }}) hour as date) as journee,
    coalesce(c.categorie, 'autre')                          as categorie,
    coalesce(c.est_navigateur, false)                       as est_navigateur
from intersection as i
left join {{ ref('categories_applications') }} as c
    on i.application_cle = c.application_cle
where i.fin_local > i.debut_local
