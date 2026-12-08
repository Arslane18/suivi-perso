-- Avertit (sans bloquer) quand un jeu reconnu n'a pas encore de genre :
-- compléter dbt/seeds/genres_jeux.csv.
{{ config(severity='warn') }}
select nom_jeu, genres_igdb
from {{ ref('dim_jeu') }}
where genre = 'à classer'
