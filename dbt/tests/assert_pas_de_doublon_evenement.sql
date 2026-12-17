-- Un même événement ne doit apparaître qu'une fois par journée de partition
-- (la réingestion d'une journée remplace le fichier au lieu de l'ajouter).
select appareil, bucket_id, event_id, date_partition, count(*) as n
from {{ ref('stg_activitywatch__events') }}
group by all
having count(*) > 1
