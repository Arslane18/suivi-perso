-- Temps web actif par domaine et par journée.
select
    journee,
    appareil,
    hostname,
    domaine,
    categorie,
    round(sum(duree_s) / 60, 1) as minutes_actives,
    count(distinct url)         as nb_pages
from {{ ref('int_activitywatch__web_actif') }}
where not incognito
group by all
