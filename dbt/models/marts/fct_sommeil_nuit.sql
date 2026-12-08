-- Une ligne par nuit. `journee` = jour calendaire de l'heure de coucher.
-- Clé : `date_reveil` (deux nuits peuvent partager la même `journee` : coucher à
-- 00:30 puis à 23:30 le même jour).
select
    cast(coucher_local as date) as journee,
    date_reveil,
    coucher_local                       as heure_coucher,
    lever_local                         as heure_lever,
    round(au_lit_s / 60, 1)             as minutes_au_lit,
    round(sommeil_s / 60, 1)            as minutes_sommeil,
    round(profond_s / 60, 1)            as minutes_profond,
    round(leger_s / 60, 1)              as minutes_leger,
    round(paradoxal_s / 60, 1)          as minutes_paradoxal,
    round(eveil_s / 60, 1)              as minutes_eveil,
    score_sommeil,
    fc_repos,
    vfc_nuit_ms
from {{ ref('stg_garmin__sommeil') }}
