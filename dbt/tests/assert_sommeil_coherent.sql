-- Une nuit doit se terminer après avoir commencé, durer moins de 24 h, et le temps
-- endormi ne peut pas dépasser le temps de la nuit. On teste la durée réelle
-- (`minutes_nuit`), pas les heures locales : elles sautent d'une heure deux nuits par an.
select *
from {{ ref('fct_sommeil_nuit') }}
where minutes_nuit <= 0
   or minutes_nuit > 24 * 60
   or minutes_sommeil > minutes_nuit + 1
