-- Garde-fou : des intervalles qui se chevauchent (doublons d'ingestion, bug de
-- découpage) feraient dépasser 24 h de temps actif sur une journée.
-- La marge d'une minute absorbe les arrondis des lignes du fait.
select journee, appareil_id, sum(minutes_actives) as minutes_actives
from {{ ref('fct_activitywatch_application') }}
group by all
having sum(minutes_actives) > 24 * 60 + 1
