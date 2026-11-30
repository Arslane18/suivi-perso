-- Une ligne par nuit. `journee` = journée d'habitudes (05:00 → 05:00) de l'heure de
-- coucher : se coucher à 1h30 le 11 compte pour la soirée du 10.
-- Clé : `date_reveil` (une nuit blanche peut donner deux nuits sur la même `journee`).
select
    cast(coucher_local - interval ({{ var('heure_bascule_journee') }}) hour as date) as journee,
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
