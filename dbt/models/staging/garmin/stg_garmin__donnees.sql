-- Enregistrements Garmin bruts (JSON non interprété), un par type et par jour.
-- Vide tant qu'aucune journée n'a été ingérée : le reste du projet build quand même.
{%- set src = source('garmin', 'donnees') %}
{% if fichiers_presents(env_var('SUIVI_DATA_DIR') ~ '/lake/raw/garmin/*/*.parquet') %}
select
    type_enregistrement,
    cast(date_calendrier as date)   as date_calendrier,
    identifiant,
    cast(data as json)              as data,
    extracted_at
from {{ src }}
{% else %}
select
    cast(null as varchar)           as type_enregistrement,
    cast(null as date)              as date_calendrier,
    cast(null as varchar)           as identifiant,
    cast(null as json)              as data,
    cast(null as timestamptz)       as extracted_at
where false
{% endif %}
