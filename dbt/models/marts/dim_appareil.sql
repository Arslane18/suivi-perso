-- Une ligne par machine vue par ActivityWatch. PC et téléphone se distinguent par `hostname`.
select distinct
    md5(hostname) as appareil_id,
    hostname
from {{ ref('stg_activitywatch__events') }}
where bucket_type in ('currentwindow', 'web.tab.current')
