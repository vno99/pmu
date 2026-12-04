-- Test singulier (Task 2) : la probabilité implicite du marché, une fois
-- l'overround retiré, doit sommer à ~1 par course.
-- market_implied_prob = (1/cote) / sum(1/cote) sur la course, avec
-- cote = coalesce(cote_directe, cote_reference). Par construction la somme par
-- race_id vaut 1 ; on tolère [0.98, 1.02] pour absorber l'arrondi numérique.
-- Échoue (retourne les race_id fautifs) si une course du jour sort de l'intervalle.
--
-- Sans var `current_date` (backfill) le test-parse quand même : il contrôle alors
-- toutes les courses présentes dans le feature store.

{% set current_date = var("current_date", none) %}

select
    race_id,
    sum(market_implied_prob) as implied_prob_sum
from {{ ref('feature_store_horse_ranking_v3') }}
{% if current_date is not none %}
where course_date = '{{ current_date }}'::date
{% endif %}
group by race_id
having sum(market_implied_prob) not between 0.98 and 1.02