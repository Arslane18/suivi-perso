-- Une ligne par jour calendaire où la montre a été portée (le résumé Garmin est
-- calculé de minuit à minuit, pas sur la journée d'habitudes 05:00 → 05:00).
select
    date_calendrier,
    pas,
    fc_repos,
    minutes_intensite_moderee,
    minutes_intensite_vigoureuse,
    -- Recommandation OMS : 1 min vigoureuse = 2 min modérées.
    minutes_intensite_moderee + 2 * minutes_intensite_vigoureuse   as minutes_intensite_equivalentes,
    round(calories_actives)                                        as calories_actives,
    round(distance_m / 1000, 2)                                    as distance_km,
    etages_montes,
    body_battery_max,
    body_battery_min,
    stress_moyen
from {{ ref('stg_garmin__resume_jour') }}
where pas is not null
