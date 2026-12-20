-- Une ligne par catégorie d'application ou de domaine : celles des référentiels, plus
-- `gaming` (jeu reconnu par IGDB) et `autre` (tout ce qui n'est pas classé).
with categories as (
    select categorie from {{ ref('categories_applications') }}
    union
    select categorie from {{ ref('categories_domaines') }}
    union
    values ('gaming'), ('autre')
)

select
    md5(categorie) as categorie_id,
    categorie      as nom_categorie
from categories
