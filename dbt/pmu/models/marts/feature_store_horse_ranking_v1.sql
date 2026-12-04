with course_participant as (
    select * from {{ ref('fct_course_participant') }}
),

courses as (
    select * from {{ ref('dim_course') }}
),

participants as (
    select * from {{ ref('dim_participant') }}
),

base as (
    select
        cp.course_id as race_id,
        cp.participant_id_cheval as horse_id,

        dc.course_date,
        dc.course_heure_depart_ts,
        dc.course_discipline,
        dc.course_distance,
        dc.course_distance_unit,
        dc.course_corde,
        dc.course_parcours,
        dc.course_conditions,
        dc.course_nb_declares_partants,

        cp.participant_num_pmu,
        cp.participant_age,
        cp.participant_entraineur,
        cp.participant_driver,
        cp.participant_driver_change,
        cp.participant_deferre,
        cp.participant_oeilleres,
        cp.participant_musique,

        cp.participant_nombre_courses,
        cp.participant_nombre_victoires,
        cp.participant_nombre_places,
        cp.participant_nombre_places_second,
        cp.participant_nombre_places_troisieme,
        cp.participant_taux_victoire,
        cp.participant_taux_place,

        cp.participant_ordre_arrivee,
        cp.participant_cote_directe,
        cp.participant_cote_reference,
        cp.participant_est_favori,
        cp.is_gagnant,
        cp.is_top_3,

        dp.participant_nom,
        dp.participant_sexe,
        dp.participant_race,
        dp.participant_nom_pere_normalized,
        dp.participant_nom_mere_normalized

    from course_participant as cp
    left join courses as dc
        on dc.course_id_naturel = cp.course_id
    left join participants as dp
        on dp.participant_id_cheval = cp.participant_id_cheval

    where cp.course_id is not null
      and cp.participant_id_cheval is not null
      --and cp.participant_ordre_arrivee is not null
),

hist as (
    select
        b.*,

        count(*) over (
            partition by horse_id
            order by course_date, race_id
            rows between unbounded preceding and 1 preceding
        ) as horse_prev_races_calc,

        avg(participant_ordre_arrivee::numeric) over (
            partition by horse_id
            order by course_date, race_id
            rows between 3 preceding and 1 preceding
        ) as horse_avg_finish_last3,

        avg(participant_ordre_arrivee::numeric) over (
            partition by horse_id
            order by course_date, race_id
            rows between 5 preceding and 1 preceding
        ) as horse_avg_finish_last5,

        min(participant_ordre_arrivee) over (
            partition by horse_id
            order by course_date, race_id
            rows between unbounded preceding and 1 preceding
        ) as horse_best_finish_before,

        avg(case when is_top_3 then 1 else 0 end) over (
            partition by horse_id
            order by course_date, race_id
            rows between 5 preceding and 1 preceding
        ) as horse_top3_rate_last5,

        lag(participant_ordre_arrivee) over (
            partition by horse_id
            order by course_date, race_id
        ) as horse_last_finish,

        lag(course_date) over (
            partition by horse_id
            order by course_date, race_id
        ) as horse_last_race_date,

        lag(course_distance) over (
            partition by horse_id
            order by course_date, race_id
        ) as horse_last_distance,

        lag(course_discipline) over (
            partition by horse_id
            order by course_date, race_id
        ) as horse_last_discipline,

        count(*) over (
            partition by participant_driver
            order by course_date, race_id
            rows between unbounded preceding and 1 preceding
        ) as driver_prev_rides_calc,

        avg(case when is_gagnant then 1 else 0 end) over (
            partition by participant_driver
            order by course_date, race_id
            rows between 20 preceding and 1 preceding
        ) as driver_win_rate_last20,

        avg(case when is_top_3 then 1 else 0 end) over (
            partition by participant_driver
            order by course_date, race_id
            rows between 20 preceding and 1 preceding
        ) as driver_top3_rate_last20,

        count(*) over (
            partition by participant_entraineur
            order by course_date, race_id
            rows between unbounded preceding and 1 preceding
        ) as trainer_prev_runners_calc,

        avg(case when is_gagnant then 1 else 0 end) over (
            partition by participant_entraineur
            order by course_date, race_id
            rows between 20 preceding and 1 preceding
        ) as trainer_win_rate_last20,

        avg(case when is_top_3 then 1 else 0 end) over (
            partition by participant_entraineur
            order by course_date, race_id
            rows between 20 preceding and 1 preceding
        ) as trainer_top3_rate_last20

    from base b
),

engineered as (
    select
        h.*,

        (course_date - horse_last_race_date) as days_since_last_race,

        case
            when horse_last_distance is null then null
            else course_distance - horse_last_distance
        end as delta_distance,

        case
            when horse_last_discipline is null then null
            when horse_last_discipline = course_discipline then 1
            else 0
        end as same_discipline_as_last,

        case
            when participant_ordre_arrivee = 1 then 5
            when participant_ordre_arrivee = 2 then 4
            when participant_ordre_arrivee = 3 then 3
            when participant_ordre_arrivee = 4 then 2
            when participant_ordre_arrivee = 5 then 1
            else 0
        end as relevance_score

    from hist h
),

race_relative as (
    select
        e.*,

        avg(participant_age::numeric) over (partition by race_id) as race_avg_age,
        avg(coalesce(participant_taux_victoire, 0)::numeric) over (partition by race_id) as race_avg_winrate_declared,
        avg(coalesce(horse_avg_finish_last3, horse_avg_finish_last5)) over (partition by race_id) as race_avg_recent_finish,
        avg(coalesce(participant_cote_directe, participant_cote_reference)::numeric) over (partition by race_id) as race_avg_odds,

        participant_age::numeric
            - avg(participant_age::numeric) over (partition by race_id) as rel_age_vs_race,

        coalesce(participant_taux_victoire, 0)::numeric
            - avg(coalesce(participant_taux_victoire, 0)::numeric) over (partition by race_id) as rel_declared_winrate_vs_race,

        coalesce(participant_cote_directe, participant_cote_reference)::numeric
            - avg(coalesce(participant_cote_directe, participant_cote_reference)::numeric) over (partition by race_id) as rel_odds_vs_race

    from engineered e
)

select
    race_id,
    horse_id,
    course_date,
    course_heure_depart_ts,

    course_discipline,
    course_distance,
    course_distance_unit,
    course_corde,
    course_parcours,
    course_conditions,
    course_nb_declares_partants,

    participant_num_pmu,
    participant_nom,
    participant_sexe,
    participant_race,
    participant_nom_pere_normalized,
    participant_nom_mere_normalized,

    participant_age,
    participant_entraineur,
    participant_driver,
    participant_driver_change,
    participant_deferre,
    participant_oeilleres,
    participant_musique,

    participant_nombre_courses,
    participant_nombre_victoires,
    participant_nombre_places,
    participant_nombre_places_second,
    participant_nombre_places_troisieme,
    participant_taux_victoire,
    participant_taux_place,

    participant_cote_directe,
    participant_cote_reference,
    participant_est_favori,

    participant_ordre_arrivee,
    is_gagnant,
    is_top_3,
    relevance_score,

    horse_prev_races_calc,
    horse_avg_finish_last3,
    horse_avg_finish_last5,
    horse_best_finish_before,
    horse_top3_rate_last5,
    horse_last_finish,
    days_since_last_race,
    delta_distance,
    same_discipline_as_last,

    driver_prev_rides_calc,
    driver_win_rate_last20,
    driver_top3_rate_last20,

    trainer_prev_runners_calc,
    trainer_win_rate_last20,
    trainer_top3_rate_last20,

    race_avg_age,
    race_avg_winrate_declared,
    race_avg_recent_finish,
    race_avg_odds,
    rel_age_vs_race,
    rel_declared_winrate_vs_race,
    rel_odds_vs_race

from race_relative