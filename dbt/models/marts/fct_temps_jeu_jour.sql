-- Temps de jeu actif par journée, PC et jeu reconnu.
select
    journee,
    hostname,
    jeu_id,
    round(sum(duree_s) / 60, 1) as minutes_actives
from {{ ref('int_activitywatch__fenetres_actives') }}
where jeu_id is not null
group by all
