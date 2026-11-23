-- aw-watcher-window : application et titre de la fenêtre au premier plan.
select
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
