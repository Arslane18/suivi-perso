-- La somme des phases d'une nuit doit approcher sa durée. Simple avertissement :
-- Garmin peut laisser des intervalles non classés.
{{ config(severity='warn') }}
select n.journee
from {{ ref('fct_sommeil_nuit') }} as n
left join {{ ref('fct_sommeil_phase') }} as p using (journee)
group by n.journee, n.minutes_nuit
having abs(coalesce(sum(p.minutes), 0) - n.minutes_nuit) > 5
