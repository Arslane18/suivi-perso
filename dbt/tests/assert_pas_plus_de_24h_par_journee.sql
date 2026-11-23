-- Garde-fou : des intervalles qui se chevauchent (doublons d'ingestion, bug de
-- découpage) feraient dépasser 24 h de temps actif sur une journée.
select journee, hostname, minutes_actives
from {{ ref('fct_journee_pc') }}
where minutes_actives > 24 * 60
