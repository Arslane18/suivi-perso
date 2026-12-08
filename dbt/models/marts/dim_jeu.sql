-- Une ligne par jeu (plusieurs exécutables peuvent mener au même : client et partie).
select
    jeu_id,
    any_value(nom_jeu) as nom_jeu
from {{ ref('stg_igdb__jeux') }}
group by jeu_id
