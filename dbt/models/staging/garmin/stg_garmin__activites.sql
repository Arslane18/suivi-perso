-- Une ligne par activité sportive enregistrée par la montre.
-- `startTimeGMT` est une chaîne 'YYYY-MM-DD HH:MM:SS' en UTC.
select
    cast(data ->> 'activityId' as bigint)                                as activite_id,
    data ->> 'activityName'                                              as nom,
    data -> 'activityType' ->> 'typeKey'                                 as type_activite,
    -- « UNKNOWN » : Garmin n'a pas pu qualifier la séance.
    nullif(data ->> 'trainingEffectLabel', 'UNKNOWN')                    as type_seance,
    timezone('{{ var("timezone") }}',
        timezone('UTC', strptime(data ->> 'startTimeGMT', '%Y-%m-%d %H:%M:%S')))  as debut_local,
    cast(data ->> 'duration' as double)                                  as duree_s,
    cast(data ->> 'movingDuration' as double)                            as duree_mouvement_s,
    cast(data ->> 'distance' as double)                                  as distance_m,
    cast(data ->> 'calories' as double)                                  as calories,
    cast(data ->> 'averageHR' as double)                                 as fc_moyenne,
    cast(data ->> 'maxHR' as double)                                     as fc_max,
    date_calendrier
from {{ ref('stg_garmin__donnees') }}
where type_enregistrement = 'activite'
