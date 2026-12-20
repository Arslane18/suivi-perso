-- Une ligne par jour calendaire (minuit → minuit) où la montre a été portée.
select
    date_calendrier             as journee,
    pas,
    fc_repos,
    etages_montes,
    round(calories_actives)     as calories_actives,
    round(calories_repos)       as calories_repos,
    stress_moyen
from {{ ref('stg_garmin__resume_jour') }}
where pas is not null
