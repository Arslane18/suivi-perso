-- Une ligne par nuit et par phase. `journee` = jour du réveil, comme fct_sommeil_nuit.
with phases as (
    select date_reveil as journee, 'profond' as nom_phase, profond_s as duree_s
    from {{ ref('stg_garmin__sommeil') }}
    union all
    select date_reveil, 'léger', leger_s from {{ ref('stg_garmin__sommeil') }}
    union all
    select date_reveil, 'paradoxal', paradoxal_s from {{ ref('stg_garmin__sommeil') }}
    union all
    select date_reveil, 'éveil', eveil_s from {{ ref('stg_garmin__sommeil') }}
)

select
    journee,
    md5(nom_phase)          as phase_id,
    round(duree_s / 60, 1)  as minutes
from phases
where duree_s is not null
