{# 'fail' déclenche un faux positif : dbt-postgres crée les colonnes string en
   'varchar' alors que la vue source les expose en 'text' (types équivalents en
   PostgreSQL). 'append_new_columns' conserve la détection des colonnes ajoutées. #}
{{ config(
    materialized='incremental',
    unique_key=['race_id', 'horse_id'],
    on_schema_change='append_new_columns'
) }}

{# Lookback INCONDITIONNEL (chantier 4) : la source est bornée à L jours avant J
   même en incrémental, sinon les `rows between N preceding` ne verraient pas
   l'historique → train-serve skew. L = var `feature_lookback_days` (défaut 90).
   Sans var `current_date` (backfill), aucun filtre. #}
{% set lookback = var("feature_lookback_days", 90) %}
{% set current_date = var("current_date", none) %}

with course_participant as (
    select * from {{ ref('fct_course_participant') }}

    {% if current_date is not none %}
        WHERE course_date BETWEEN ('{{ current_date }}'::date - {{ lookback }}) AND '{{ current_date }}'::date
    {% endif %}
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
            order by course_date, course_heure_depart_ts, race_id
            rows between {{ lookback }} preceding and 1 preceding
        ) as horse_prev_races_calc,

        avg(participant_ordre_arrivee::numeric) over (
            partition by horse_id
            order by course_date, course_heure_depart_ts, race_id
            rows between 3 preceding and 1 preceding
        ) as horse_avg_finish_last3,

        avg(participant_ordre_arrivee::numeric) over (
            partition by horse_id
            order by course_date, course_heure_depart_ts, race_id
            rows between 5 preceding and 1 preceding
        ) as horse_avg_finish_last5,

        min(participant_ordre_arrivee) over (
            partition by horse_id
            order by course_date, course_heure_depart_ts, race_id
            rows between {{ lookback }} preceding and 1 preceding
        ) as horse_best_finish_before,

        avg(case when is_top_3 then 1 else 0 end) over (
            partition by horse_id
            order by course_date, course_heure_depart_ts, race_id
            rows between 5 preceding and 1 preceding
        ) as horse_top3_rate_last5,

        lag(participant_ordre_arrivee) over (
            partition by horse_id
            order by course_date, course_heure_depart_ts, race_id
        ) as horse_last_finish,

        lag(course_date) over (
            partition by horse_id
            order by course_date, course_heure_depart_ts, race_id
        ) as horse_last_race_date,

        lag(course_distance) over (
            partition by horse_id
            order by course_date, course_heure_depart_ts, race_id
        ) as horse_last_distance,

        lag(course_discipline) over (
            partition by horse_id
            order by course_date, course_heure_depart_ts, race_id
        ) as horse_last_discipline,

        count(*) over (
            partition by participant_driver
            order by course_date, course_heure_depart_ts, race_id
            rows between {{ lookback }} preceding and 1 preceding
        ) as driver_prev_rides_calc,

        avg(case when is_gagnant then 1 else 0 end) over (
            partition by participant_driver
            order by course_date, course_heure_depart_ts, race_id
            rows between 20 preceding and 1 preceding
        ) as driver_win_rate_last20,

        avg(case when is_top_3 then 1 else 0 end) over (
            partition by participant_driver
            order by course_date, course_heure_depart_ts, race_id
            rows between 20 preceding and 1 preceding
        ) as driver_top3_rate_last20,

        count(*) over (
            partition by participant_entraineur
            order by course_date, course_heure_depart_ts, race_id
            rows between {{ lookback }} preceding and 1 preceding
        ) as trainer_prev_runners_calc,

        avg(case when is_gagnant then 1 else 0 end) over (
            partition by participant_entraineur
            order by course_date, course_heure_depart_ts, race_id
            rows between 20 preceding and 1 preceding
        ) as trainer_win_rate_last20,

        avg(case when is_top_3 then 1 else 0 end) over (
            partition by participant_entraineur
            order by course_date, course_heure_depart_ts, race_id
            rows between 20 preceding and 1 preceding
        ) as trainer_top3_rate_last20

    from base b
),

engineered as (
    select
        h.*,

        -- Parsing musique (10 dernières performances)
        coalesce((regexp_count(coalesce(participant_musique,''), '1[aAsSpPhH]'))::numeric, 0) as music_victoires_last10,
        coalesce((regexp_count(coalesce(participant_musique,''), '2[aAsSpPhH]'))::numeric, 0) as music_2nd_last10,
        coalesce((regexp_count(coalesce(participant_musique,''), '3[aAsSpPhH]'))::numeric, 0) as music_3rd_last10,

        coalesce((regexp_count(coalesce(participant_musique,''), '[123][aAsSpPhH]'))::numeric, 0) as music_top3_last10,
        coalesce((regexp_count(coalesce(participant_musique,''), '[1-5][aAsSpPhH]'))::numeric, 0) as music_top5_last10,

        coalesce((regexp_count(coalesce(participant_musique,''), '[123][aAsSpPhH]'))::numeric, 0)
            / greatest(length(regexp_replace(coalesce(participant_musique,''), '[^0-9]', '', 'g'))::numeric, 1) as music_top3_rate_last10,

        coalesce(length(regexp_replace(coalesce(participant_musique,''), '[^0-9]', '', 'g'))::numeric, 0) as music_nb_perfs,
        coalesce((regexp_count(coalesce(participant_musique,''), '[x0D]'))::numeric, 0) as music_nb_bad_last10,

        case
            when coalesce(participant_musique, '') ~ '^\\d' then
                regexp_replace(coalesce(participant_musique, ''), '^(\\d).*', '\\1')::numeric
            else null
        end as music_last_perf,

        -- SIMPLIFIÉ : moyenne simple des 3 dernières positions (évite sous-requête)
        case
            when length(regexp_replace(coalesce(participant_musique,''), '[^0-9]', '', 'g')) >= 3 then
                (substring(regexp_replace(coalesce(participant_musique,''), '[^0-9]', '', 'g') from 1 for 1)::numeric +
                 substring(regexp_replace(coalesce(participant_musique,''), '[^0-9]', '', 'g') from 2 for 1)::numeric +
                 substring(regexp_replace(coalesce(participant_musique,''), '[^0-9]', '', 'g') from 3 for 1)::numeric) / 3.0
            else null
        end as music_regularity_std,

        coalesce(course_date - horse_last_race_date, 999) as days_since_last_race,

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
),

-- Features marché (Task 2, §5.2) : probabilité implicite avec overround retiré
-- et déviations forme vs marché. La cote retenue est coalesce(directe, référence) ;
-- une cote manquante est traitée comme « inf » (probabilité implicite nulle) via
-- un numérateur 0, ce qui laisse la somme de la course inchangée.
market as (
    select
        r.*,

        (case when coalesce(participant_cote_directe, participant_cote_reference) > 0
              then 1.0 / coalesce(participant_cote_directe, participant_cote_reference)::numeric
              else 0 end)
            / nullif(sum(
                case when coalesce(participant_cote_directe, participant_cote_reference) > 0
                     then 1.0 / coalesce(participant_cote_directe, participant_cote_reference)::numeric
                     else 0 end
            ) over (partition by race_id), 0) as market_implied_prob,

        rank() over (
            partition by race_id
            order by (case when coalesce(participant_cote_directe, participant_cote_reference) > 0
                          then 1.0 / coalesce(participant_cote_directe, participant_cote_reference)::numeric
                          else 0 end) desc
        )::int as market_rank,

        rank() over (
            partition by race_id
            order by coalesce(horse_avg_finish_last3, horse_avg_finish_last5) asc nulls last
        )::int as form_rank

    from race_relative r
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

    -- 🚀 V3 : Features musique parsées
    music_victoires_last10,
    music_2nd_last10,
    music_3rd_last10,
    music_top3_last10,
    music_top5_last10,
    music_top3_rate_last10,
    music_nb_perfs,
    music_nb_bad_last10,
    music_last_perf,
    music_regularity_std,

    -- Features historiques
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
    rel_odds_vs_race,

    -- Features marché et déviations (Task 2)
    market_implied_prob,
    form_rank,
    market_rank,
    (market_implied_prob - coalesce(participant_taux_victoire, 0)::numeric) as delta_implied_prob_vs_winrate,
    (form_rank - market_rank)::int as form_minus_market_rank

from market
-- La sortie ne conserve que le jour J : le lookback L ne sert qu'à alimenter
-- correctement les fenêtres glissantes (chantier 4).
{% if current_date is not none %}
where course_date = '{{ current_date }}'::date
{% endif %}
order by course_date desc, course_heure_depart_ts desc, race_id, horse_id