-- aw-watcher-afk : présence (clavier/souris) ou absence devant le PC.
select
    appareil,
    hostname,
    debut_local,
    fin_local,
    duree_s,
    data ->> 'status'               as statut,
    (data ->> 'status') = 'not-afk' as est_present
from {{ ref('stg_activitywatch__events') }}
where bucket_type = 'afkstatus'
  and duree_s > 0
