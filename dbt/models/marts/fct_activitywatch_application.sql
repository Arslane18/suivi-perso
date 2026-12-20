-- Temps actif par journée, appareil et application (journée = minuit → minuit).
select
    journee,
    md5(hostname)               as appareil_id,
    md5(application_cle)        as application_id,
    round(sum(duree_s) / 60, 1) as minutes_actives
from {{ ref('int_activitywatch__fenetres_actives') }}
group by all
