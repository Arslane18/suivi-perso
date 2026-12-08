-- Exécutables reconnus comme des jeux. Vide tant que rien n'a été cherché.
{%- set src = source('igdb', 'jeux') %}
{% if fichiers_presents(env_var('SUIVI_DATA_DIR') ~ '/lake/raw/igdb/jeux.parquet') %}
select
    application_cle,
    jeu_id,
    nom_jeu,
    genres
from {{ src }}
where statut = 'trouve'
{% else %}
select
    cast(null as varchar)       as application_cle,
    cast(null as bigint)        as jeu_id,
    cast(null as varchar)       as nom_jeu,
    cast(null as varchar[])     as genres
where false
{% endif %}
