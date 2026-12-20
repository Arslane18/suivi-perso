-- Une ligne par type d’activité rencontré, traduit par le référentiel types_activite.csv.
with codes as (
    select distinct type_activite as code_garmin
    from {{ ref('stg_garmin__activites') }}
    where type_activite is not null
)

select
    md5(c.code_garmin)                      as type_activite_id,
    coalesce(r.nom_type_activite, c.code_garmin) as nom_type_activite
from codes as c
left join {{ ref('types_activite') }} as r using (code_garmin)
