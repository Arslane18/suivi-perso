-- aw-watcher-window : application et titre de la fenêtre au premier plan.
-- Sur Android, `app` est le nom affiché de l'appli (pas d'exécutable) et il n'y a pas de titre.
select
    appareil,
    hostname,
    debut_local,
    fin_local,
    duree_s,
    data ->> 'app'          as application,
    lower(data ->> 'app')   as application_cle,
    data ->> 'title'        as titre
from {{ ref('stg_activitywatch__events') }}
where bucket_type = 'currentwindow'
  and duree_s > 0
