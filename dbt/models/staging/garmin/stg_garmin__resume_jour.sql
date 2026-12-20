-- Résumé quotidien Garmin (jour calendaire 00:00 → 24:00, calculé par Garmin).
-- Garmin code « pas assez de données » par des valeurs négatives (-1, -2) : → null.
select
    date_calendrier,
    cast(data ->> 'totalSteps' as integer)                     as pas,
    cast(data ->> 'restingHeartRate' as integer)               as fc_repos,
    cast(data ->> 'moderateIntensityMinutes' as integer)       as minutes_intensite_moderee,
    cast(data ->> 'vigorousIntensityMinutes' as integer)       as minutes_intensite_vigoureuse,
    cast(data ->> 'activeKilocalories' as double)              as calories_actives,
    cast(data ->> 'bmrKilocalories' as double)                 as calories_repos,
    cast(data ->> 'totalDistanceMeters' as double)             as distance_m,
    cast(data ->> 'floorsAscended' as double)                  as etages_montes,
    cast(data ->> 'bodyBatteryHighestValue' as integer)        as body_battery_max,
    cast(data ->> 'bodyBatteryLowestValue' as integer)         as body_battery_min,
    case when cast(data ->> 'averageStressLevel' as integer) >= 0
         then cast(data ->> 'averageStressLevel' as integer) end as stress_moyen
from {{ ref('stg_garmin__donnees') }}
where type_enregistrement = 'resume_jour'
