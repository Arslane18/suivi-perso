-- Une ligne par jeu et par genre. Attention : joindre ce pont répète le temps de jeu
-- pour chaque genre ; ne pas additionner les genres entre eux.
select distinct
    jeu_id,
    unnest(genres) as genre
from {{ ref('stg_igdb__jeux') }}
