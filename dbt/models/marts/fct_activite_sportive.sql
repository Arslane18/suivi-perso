-- Une ligne par activité sportive, rattachée à la journée d'habitudes de son début.
-- Le nom libre de l'activité reste en staging (il peut contenir un lieu).
select
    activite_id,
    cast(debut_local - interval ({{ var('heure_bascule_journee') }}) hour as date) as journee,
    debut_local,
    type_activite,
    round(duree_s / 60, 1)                      as minutes,
    round(duree_mouvement_s / 60, 1)            as minutes_en_mouvement,
    round(distance_m / 1000, 2)                 as distance_km,
    round(calories)                             as calories,
    fc_moyenne,
    fc_max
from {{ ref('stg_garmin__activites') }}
