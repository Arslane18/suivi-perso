-- Une ligne par jeu (plusieurs exécutables peuvent mener au même : client et partie).
-- `genre` : un seul par jeu, choisi à la main dans genres_jeux.csv.
with jeux as (
    select
        jeu_id,
        any_value(nom_jeu) as nom_jeu
    from {{ ref('stg_igdb__jeux') }}
    group by jeu_id
)

select
    j.jeu_id,
    j.nom_jeu,
    coalesce(g.genre, 'à classer') as genre
from jeux as j
left join {{ ref('genres_jeux') }} as g
    on j.nom_jeu = g.nom_jeu
