-- Une nuit doit se terminer après avoir commencé, durer moins de 24 h, et le temps
-- endormi ne peut pas dépasser le temps passé au lit.
select *
from {{ ref('fct_sommeil_nuit') }}
where heure_lever <= heure_coucher
   or heure_lever - heure_coucher > interval 24 hour
   or minutes_sommeil > epoch(heure_lever - heure_coucher) / 60 + 1
