{#
  Vrai si au moins un fichier correspond au motif (glob DuckDB).
  Permet à une source pas encore alimentée (ex. Garmin avant `make garmin-login`)
  de produire un staging vide au lieu de casser tout le `dbt build`.
  Au parsing (execute = false), on répond vrai pour garder le lignage complet.
#}
{% macro fichiers_presents(motif) %}
    {% if not execute %}
        {{ return(true) }}
    {% endif %}
    {% set res = run_query("select count(*) from glob('" ~ motif ~ "')") %}
    {{ return(res.columns[0].values()[0] > 0) }}
{% endmacro %}
