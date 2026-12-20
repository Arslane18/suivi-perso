-- Une ligne par type de séance rencontré, traduit par le référentiel types_seance.csv.
with codes as (
    select distinct type_seance as code_garmin
    from {{ ref('stg_garmin__activites') }}
    where type_seance is not null
)

select
    md5(c.code_garmin)                      as type_seance_id,
    coalesce(r.nom_type_seance, c.code_garmin) as nom_type_seance
from codes as c
left join {{ ref('types_seance') }} as r using (code_garmin)
