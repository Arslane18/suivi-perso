-- Tous les événements (PC et téléphone), horodatés en heure locale, sans interprétation du JSON.
-- `appareil` = 'pc' | 'telephone'. Le téléphone n'existe qu'une fois sa synchro activée :
-- sans fichier, on s'en tient au PC au lieu de casser tout le `dbt build`.
{%- set motif_android = env_var('SUIVI_DATA_DIR') ~ '/lake/raw/activitywatch_android/*/*.parquet' %}

{{ evenements_bruts(source('activitywatch', 'events'), 'pc') }}
{% if fichiers_presents(motif_android) %}
union all
{{ evenements_bruts(source('activitywatch', 'events_android'), 'telephone') }}
{% endif %}
