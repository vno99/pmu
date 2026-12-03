-- Test singulier (chantier 4) : les compteurs de fenêtre glissante du feature
-- store doivent être BORNÉS à la fenêtre de lookback L (var dbt
-- `feature_lookback_days`, défaut 90), et non « carrière » (unbounded preceding).
--
-- Principe : on reconstruit le `base` du modèle (mêmes jointures, mêmes
-- exclusions) à partir des sources cumulatives, puis pour chaque ligne du jour J
-- on compte le nombre TOTAL de lignes du `base` dans la fenêtre de lookback
-- [J−L, J] pour chaque partition (cheval / driver / entraîneur). Ce total est le
-- bornage : les fenêtres du modèle sont des `rows between … preceding` (bornées à
-- L lignes ou L jours) et ne peuvent donc jamais dépasser le nombre de lignes
-- disponibles dans la fenêtre. Un compteur « carrière » (unbounded preceding)
-- dépasse ce bornage dès que la partition a de l'historique plus vieux que L →
-- train-serve skew.
--
-- On borne par le nombre de lignes de la fenêtre (et non par un décompte de
-- dates strictement antérieures) pour rester cohérent avec la sémantique
-- « row-based » des fenêtres du modèle, qui comptent aussi les lignes du même
-- jour J déjà vues dans la partition.
--
-- La comparaison se fait sur les sources cumulatives et non sur le feature store
-- lui-même : les lignes J−L…J du feature store sont justement ré-émises avec les
-- fenêtres recalculées.
--
-- Sans var `current_date` (backfill) le test-parse quand même : le bornage ne
-- dépend que de `feature_lookback_days`.

{% set lookback = var("feature_lookback_days", 90) %}
{% set current_date = var("current_date", none) %}

with base as (
    -- Réplique exacte du CTE `base` du modèle (jointures et exclusions incluses :
    -- notamment l'absence de filtre sur participant_ordre_arrivee, qui compte
    -- toutes les lignes, pas seulement les arrivées).
    select
        cp.course_id as race_id,
        cp.participant_id_cheval as horse_id,
        dc.course_date,
        cp.participant_driver,
        cp.participant_entraineur
    from {{ ref('fct_course_participant') }} as cp
    left join {{ ref('dim_course') }} as dc
        on dc.course_id_naturel = cp.course_id
    left join {{ ref('dim_participant') }} as dp
        on dp.participant_id_cheval = cp.participant_id_cheval
    where cp.course_id is not null
      and cp.participant_id_cheval is not null
    {% if current_date is not none %}
      and dc.course_date between ('{{ current_date }}'::date - {{ lookback }}) and '{{ current_date }}'::date
    {% endif %}
),

precedent as (
    -- Bornage = nombre total de lignes de la fenêtre [J−L, J] par partition.
    select
        a.race_id,
        a.horse_id,
        (
            select count(*)
            from base as b
            where b.horse_id = a.horse_id
        ) as horse_borne,
        (
            select count(*)
            from base as b
            where b.participant_driver = a.participant_driver
        ) as driver_borne,
        (
            select count(*)
            from base as b
            where b.participant_entraineur = a.participant_entraineur
        ) as trainer_borne
    from base as a
    {% if current_date is not none %}
    where a.course_date = '{{ current_date }}'::date
    {% endif %}
)

select
    fs.race_id,
    fs.horse_id,
    fs.course_date,
    fs.horse_prev_races_calc,
    p.horse_borne,
    fs.driver_prev_rides_calc,
    p.driver_borne,
    fs.trainer_prev_runners_calc,
    p.trainer_borne
from {{ ref('feature_store_horse_ranking_v3') }} as fs
left join precedent as p
    on p.race_id = fs.race_id
   and p.horse_id = fs.horse_id
where fs.horse_prev_races_calc > p.horse_borne
   or fs.driver_prev_rides_calc > p.driver_borne
   or fs.trainer_prev_runners_calc > p.trainer_borne