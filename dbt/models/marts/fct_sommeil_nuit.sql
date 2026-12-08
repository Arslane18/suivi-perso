-- Une ligne par nuit. `journee` = jour du réveil (convention Garmin) : la nuit du
-- vendredi au samedi est celle du samedi.
select
    date_reveil                         as journee,
    coucher_local                       as heure_coucher,
    lever_local                         as heure_lever,
    round(au_lit_s / 60, 1)             as minutes_au_lit,
    round(sommeil_s / 60, 1)            as minutes_sommeil,
    round(profond_s / 60, 1)            as minutes_profond,
    round(leger_s / 60, 1)              as minutes_leger,
    round(paradoxal_s / 60, 1)          as minutes_paradoxal,
    round(eveil_s / 60, 1)              as minutes_eveil,
    score_sommeil,
    vfc_nuit_ms
from {{ ref('stg_garmin__sommeil') }}
