-- Nuit principale de sommeil. Convention Garmin : `date_calendrier` = jour du RÉVEIL.
-- Les horodatages *GMT (epoch ms) sont fiables ; les *Local le sont moins (cf. doc de la lib).
-- Une journée sans montre au poignet renvoie un dailySleepDTO vide : écartée ici.
with sommeil as (
    select
        date_calendrier,
        data -> 'dailySleepDTO' as nuit,
        data
    from {{ ref('stg_garmin__donnees') }}
    where type_enregistrement = 'sommeil'
)

select
    date_calendrier                                                     as date_reveil,
    timezone('{{ var("timezone") }}',
        to_timestamp(cast(nuit ->> 'sleepStartTimestampGMT' as bigint) / 1000))  as coucher_local,
    timezone('{{ var("timezone") }}',
        to_timestamp(cast(nuit ->> 'sleepEndTimestampGMT' as bigint) / 1000))    as lever_local,
    -- Durée réelle, calculée en GMT : l'écart entre les heures locales est faux d'une
    -- heure les nuits de changement d'heure.
    (cast(nuit ->> 'sleepEndTimestampGMT' as bigint)
        - cast(nuit ->> 'sleepStartTimestampGMT' as bigint)) / 1000     as nuit_s,
    cast(nuit ->> 'sleepTimeSeconds' as integer)                        as sommeil_s,
    cast(nuit ->> 'deepSleepSeconds' as integer)                        as profond_s,
    cast(nuit ->> 'lightSleepSeconds' as integer)                       as leger_s,
    cast(nuit ->> 'remSleepSeconds' as integer)                         as paradoxal_s,
    cast(nuit ->> 'awakeSleepSeconds' as integer)                       as eveil_s,
    cast(data ->> 'restlessMomentsCount' as integer)                   as nb_moments_agites,
    cast(nuit -> 'sleepScores' -> 'overall' ->> 'value' as integer)     as score_sommeil,
    cast(data ->> 'restingHeartRate' as integer)                        as fc_repos,
    cast(data ->> 'avgOvernightHrv' as double)                          as vfc_nuit_ms
from sommeil
where cast(nuit ->> 'sleepTimeSeconds' as integer) > 0
  and nuit ->> 'sleepStartTimestampGMT' is not null
