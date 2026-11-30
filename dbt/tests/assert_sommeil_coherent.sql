-- Une nuit doit se terminer après avoir commencé, durer moins de 24 h, et le temps
-- endormi ne peut pas dépasser le temps passé au lit. On teste la durée réelle
-- (`minutes_au_lit`), pas les heures locales : elles sautent d'une heure deux nuits par an.
select *
from {{ ref('fct_sommeil_nuit') }}
where minutes_au_lit <= 0
   or minutes_au_lit > 24 * 60
   or minutes_sommeil > minutes_au_lit + 1
