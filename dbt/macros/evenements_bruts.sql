{#
  Événements ActivityWatch d'une source brute (PC ou téléphone), horodatés en heure locale,
  avec la colonne `appareil`. Les deux sources ont le même schéma brut (RAW_SCHEMA).
#}
{% macro evenements_bruts(relation, appareil) %}
select
    '{{ appareil }}'                                                                 as appareil,
    bucket_id,
    bucket_type,
    bucket_client,
    hostname,
    event_id,
    timezone('{{ var("timezone") }}', event_ts)                                      as debut_local,
    timezone('{{ var("timezone") }}', event_ts + to_microseconds(cast(duration_s * 1e6 as bigint))) as fin_local,
    duration_s                                                                      as duree_s,
    cast(data as json)                                                              as data,
    cast("date" as date)                                                            as date_partition,
    extracted_at
from {{ relation }}
{% endmacro %}
