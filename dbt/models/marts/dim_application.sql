-- Une ligne par application utilisée (exécutable sur PC, nom de l'appli sur téléphone).
-- La catégorie et le jeu dépendent de l'application, pas de l'événement.
select
    md5(application_cle)    as application_id,
    min(application)        as nom_application,
    application_cle,
    any_value(jeu_id)       as jeu_id,
    md5(any_value(categorie)) as categorie_id
from {{ ref('int_activitywatch__fenetres_actives') }}
group by application_cle
