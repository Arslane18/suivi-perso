-- Temps web réellement actif : onglet actif ∩ navigateur au premier plan ∩ présence.
-- Sans ce filtre, un onglet YouTube resté ouvert derrière un jeu compterait.
with navigateur_actif as (
    select appareil, hostname, debut_local, fin_local
    from {{ ref('int_activitywatch__fenetres_actives') }}
    where categorie = 'navigateur'
),

intersection as (
    select
        w.appareil,
        w.hostname,
        w.url,
        w.titre,
        w.domaine,
        w.audible,
        w.incognito,
        greatest(w.debut_local, n.debut_local) as debut_local,
        least(w.fin_local, n.fin_local)        as fin_local
    from {{ ref('stg_activitywatch__web') }} as w
    inner join navigateur_actif as n
        on  w.appareil = n.appareil
        and w.hostname = n.hostname
        and w.debut_local < n.fin_local
        and w.fin_local   > n.debut_local
)

select
    i.*,
    epoch(i.fin_local - i.debut_local)                      as duree_s,
    cast(i.debut_local as date) as journee,
    coalesce(d.categorie, 'autre')                          as categorie
from intersection as i
left join {{ ref('categories_domaines') }} as d
    on i.domaine = d.domaine
where i.fin_local > i.debut_local
