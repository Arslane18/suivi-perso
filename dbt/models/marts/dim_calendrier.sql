-- Une ligne par jour, de `date_debut_calendrier` à la fin de l'année prochaine.
-- Les faits s'y joignent par leur date : `using (journee)`.
-- Jours fériés : France métropolitaine (hors Alsace-Moselle), calculés ici pour
-- n'avoir aucun référentiel à mettre à jour chaque année.
with jours as (
    select cast(unnest(generate_series(
        date '{{ var("date_debut_calendrier") }}',
        make_date(year(current_date) + 1, 12, 31),
        interval 1 day
    )) as date) as journee
),

annees as (
    select distinct year(journee) as annee from jours
),

-- Date de Pâques : algorithme grégorien de Meeus / Butcher.
comput as (
    select
        annee,
        annee % 19                               as a,
        annee // 100                             as b,
        annee % 100                              as c,
        (b - (b + 8) // 25 + 1) // 3             as g,
        (19 * a + b - b // 4 - g + 15) % 30      as h,
        (32 + 2 * (b % 4) + 2 * (c // 4) - h - c % 4) % 7 as l,
        h + l - 7 * ((a + 11 * h + 22 * l) // 451) + 114  as n
    from annees
),

paques as (
    select annee, make_date(annee, n // 31, n % 31 + 1) as dimanche
    from comput
),

feries_fixes (mois, jour, nom) as (
    values
        (1, 1, 'Jour de l''an'),
        (5, 1, 'Fête du Travail'),
        (5, 8, 'Victoire 1945'),
        (7, 14, 'Fête nationale'),
        (8, 15, 'Assomption'),
        (11, 1, 'Toussaint'),
        (11, 11, 'Armistice 1918'),
        (12, 25, 'Noël')
),

feries_mobiles (decalage, nom) as (
    values
        (1, 'Lundi de Pâques'),
        (39, 'Ascension'),
        (50, 'Lundi de Pentecôte')
),

feries as (
    select make_date(a.annee, f.mois, f.jour) as journee, f.nom
    from annees as a cross join feries_fixes as f
    union all
    select p.dimanche + cast(m.decalage as integer), m.nom
    from paques as p cross join feries_mobiles as m
),

-- Deux fériés peuvent tomber le même jour (ex. Ascension un 8 mai).
feries_par_jour as (
    select journee, string_agg(nom, ' / ' order by nom) as nom_jour_ferie
    from feries
    group by journee
)

select
    j.journee,
    year(j.journee)                  as annee,
    quarter(j.journee)               as trimestre,
    month(j.journee)                 as mois,
    ['janvier', 'février', 'mars', 'avril', 'mai', 'juin', 'juillet', 'août',
     'septembre', 'octobre', 'novembre', 'décembre'][month(j.journee)]  as nom_mois,
    isoyear(j.journee)               as annee_iso,
    weekofyear(j.journee)            as semaine_iso,
    date_trunc('week', j.journee)    as debut_semaine,
    day(j.journee)                   as jour_mois,
    isodow(j.journee)                as jour_semaine,
    ['lundi', 'mardi', 'mercredi', 'jeudi', 'vendredi', 'samedi',
     'dimanche'][isodow(j.journee)]  as nom_jour,
    isodow(j.journee) >= 6           as est_weekend,
    f.nom_jour_ferie is not null     as est_jour_ferie,
    f.nom_jour_ferie
from jours as j
left join feries_par_jour as f on j.journee = f.journee
