-- aw-watcher-web : onglet actif du navigateur.
with base as (
    select
        appareil,
        hostname,
        bucket_client                     as navigateur_client,
        debut_local,
        fin_local,
        duree_s,
        data ->> 'url'                    as url,
        data ->> 'title'                  as titre,
        coalesce(cast(data ->> 'audible' as boolean), false)   as audible,
        coalesce(cast(data ->> 'incognito' as boolean), false) as incognito
    from {{ ref('stg_activitywatch__events') }}
    where bucket_type = 'web.tab.current'
      and duree_s > 0
)

-- Le schéma (https://) est facultatif : Android enregistre « youtube.com/watch?v=… » sans lui.
select
    *,
    regexp_replace(
        lower(regexp_extract(url, '^(?:[a-z]+://)?([^/:?#]+)', 1)),
        '^(www\.|m\.)', ''
    ) as domaine
from base
