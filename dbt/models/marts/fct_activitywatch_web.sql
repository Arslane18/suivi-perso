-- Temps web actif par journée, appareil et domaine, hors navigation privée.
-- Déjà compté dans le temps du navigateur : ne pas additionner avec le fait application.
select
    journee,
    md5(hostname)               as appareil_id,
    md5(domaine)                as domaine_id,
    round(sum(duree_s) / 60, 1) as minutes_actives
from {{ ref('int_activitywatch__web_actif') }}
where not incognito
group by all
