-- Une ligne par activité sportive, rattachée au jour de son début.
-- Le nom libre de l'activité reste en staging (il peut contenir un lieu).
select
    activite_id,
    cast(debut_local as date) as journee,
    md5(type_activite)                          as type_activite_id,
    md5(type_seance)                            as type_seance_id,
    debut_local,
    round(duree_s / 60, 1)                      as minutes,
    round(duree_mouvement_s / 60, 1)            as minutes_en_mouvement,
    round(distance_m / 1000, 2)                 as distance_km,
    round(calories)                             as calories,
    fc_moyenne,
    fc_max
from {{ ref('stg_garmin__activites') }}
