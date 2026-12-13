-- Temps actif par application et par journée (journée = minuit → minuit), PC et téléphone.
select
    journee,
    appareil,
    hostname,
    application,
    categorie,
    round(sum(duree_s) / 60, 1) as minutes_actives,
    min(debut_local)            as premiere_utilisation,
    max(fin_local)              as derniere_utilisation
from {{ ref('int_activitywatch__fenetres_actives') }}
group by all
