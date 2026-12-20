-- Les phases d'une nuit, telles que Garmin les distingue.
select
    md5(nom_phase) as phase_id,
    nom_phase
from (values ('profond'), ('léger'), ('paradoxal'), ('éveil')) as phases (nom_phase)
