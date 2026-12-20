-- Une ligne par domaine web visité, hors navigation privée.
select
    md5(domaine)              as domaine_id,
    domaine,
    md5(any_value(categorie)) as categorie_id
from {{ ref('int_activitywatch__web_actif') }}
where not incognito
group by domaine
