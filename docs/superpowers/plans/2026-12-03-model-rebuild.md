# Refonte modèle ranker_v6 — Plan d'implémentation

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Produire un modèle de prédiction d'ordre d'arrivée qui **bat les cotes** (delta NDCG > 0), avec un feature store non-skewé et un harnais d'évaluation honnête.

**Architecture:** Corrections dbt du feature store (lookback inconditionnel + features marché/déviations) → full-refresh → harnais Python `training/train.py` (baseline cotes, delta, ablation, benchmark algo) → câblage inférence `ranker_v6` → gate go/no-go + passation.

**Tech Stack:** dbt-postgres, LightGBM (défaut) / CatBoost / Plackett-Luce, MLflow, FastAPI, Airflow, pytest.

**Spec:** `docs/superpowers/specs/2026-12-03-model-rebuild-design.md`

## Global Constraints

- Dates ISO `YYYY-MM-DD` partout (param DAG, API, var dbt `current_date`).
- `feature_store_horse_ranking_v3` = contrat enforced ; toute nouvelle colonne déclarée dans `_feature_store_horse_ranking_v3.yml` (nom + `data_type`).
- Lookback **inconditionnel** (incrémental ET full-refresh) ; compteurs carrière `unbounded preceding` abandonnés.
- Algorithme par défaut = LGBMRanker ; benchmark LGBM/CatBoost/Plackett-Luce sur le **même** harnais.
- Go/no-go : delta NDCG > 0 **strict** requis pour livrer v6 ; sinon v5 conservé, B non lancé.
- `participant_num_pmu` candidat catégoriel (décision à l'implémentation selon gain).
- Commandes dbt : `docker compose exec airflow-scheduler dbt run --project-dir /opt/airflow/dbt/pmu --profiles-dir /opt/airflow/dbt/pmu --select <modèle>` (les tâches ci-dessous notent la forme ; l'exécuteur adapte run/test/build).

## Review Focus

- **Cotes manquantes le jour J** : modèle et baseline restreints aux courses à cotes complètes ; une course sans cote ne doit pas faire diverger la population du delta → test Task 4.
- **Lookback partiel** : si l'amont n'a pas les jours J−L…J, les fenêtres sont fausses sans erreur → test de complétude Task 3.
- **Définitions de fenêtres divergentes incrémental vs full-refresh** : `unbounded preceding` résiduel recrée un skew → test Task 1.
- **Overround non retiré** : `market_implied_prob` qui ne somme pas à ~1 par course invalide la baseline → test Task 2.
- **Parité train/serve** : delta hors-ligne ≠ service → shadow Task 7.

---

### Task 1: Feature store — lookback inconditionnel + fenêtres bornées

**Files:**
- Modify: `dbt/pmu/models/marts/feature_store_horse_ranking_v3.sql`
- Modify: `dbt/pmu/dbt_project.yml` (var `feature_lookback_days`)
- Test: `dbt/pmu/tests/assert_feature_store_lookback.sql` (singular)

**Interfaces:**
- Consumes: `filter_course_date()` (macro existante).
- Produces: var dbt `feature_lookback_days` (int, défaut 90) ; feature store dont les fenêtres `horse_*`/`driver_*`/`trainer_*` sont bornées à L jours, sans `unbounded preceding`.

- [ ] **Step 1: Write the failing test** — `assert_feature_store_lookback.sql` : échoue si une ligne du jour J a `horse_prev_races_calc` comptant des courses de plus de L jours avant J (comparer via une jointure sur les dates). Une assertion `select ... where course_date = current_date_var and horse_prev_races_calc > (select count ...)` doit renvoyer 0 ligne.
- [ ] **Step 2: Run test to verify it fails** — `dbt test --select feature_store_horse_ranking_v3` → FAIL (compteurs carrière présents).
- [ ] **Step 3: Implement** — dans le CTE `course_participant`, remplacer le filtre incrémental par un filtre lookback inconditionnel : `WHERE course_date BETWEEN ('{{ var("current_date") }}'::date - {{ var("feature_lookback_days", 90) }}) AND '{{ var("current_date") }}'::date` (sans var → `1=1`). Convertir chaque `rows between unbounded preceding and 1 preceding` en borné à L (ou retirer les 4 compteurs carrière). La sortie finale garde `course_date = jour J`.
- [ ] **Step 4: Run test to verify it passes** — `dbt test --select feature_store_horse_ranking_v3` → PASS.
- [ ] **Step 5: Commit**

```bash
git add dbt/pmu/models/marts/feature_store_horse_ranking_v3.sql dbt/pmu/dbt_project.yml dbt/pmu/tests/assert_feature_store_lookback.sql
git commit -m "feat(dbt): lookback inconditionnel et fenêtres bornées (chantier 4)"
```

### Task 2: Feature store — probabilités implicites + déviations + contrat yml

**Files:**
- Modify: `dbt/pmu/models/marts/feature_store_horse_ranking_v3.sql`
- Modify: `dbt/pmu/models/marts/_feature_store_horse_ranking_v3.yml`
- Test: `dbt/pmu/tests/assert_market_implied_prob_sums.sql` (singular)

**Interfaces:**
- Consumes: `participant_cote_directe`, `participant_cote_reference`, `participant_taux_victoire`, rang de forme.
- Produces: colonnes `market_implied_prob` (numeric), `form_rank` (int), `market_rank` (int), `delta_implied_prob_vs_winrate` (numeric), `form_minus_market_rank` (int) — déclarées au contrat.

- [ ] **Step 1: Write the failing test** — `assert_market_implied_prob_sums.sql` : pour chaque `race_id` du jour, `sum(market_implied_prob)` doit être dans [0.98, 1.02] ; échoue sinon.
- [ ] **Step 2: Run test to verify it fails** — `dbt test` → FAIL (colonnes absentes).
- [ ] **Step 3: Implement** — ajouter un CTE calculant par `race_id` : `market_implied_prob = (1/coalesce(cote, 'inf')) / sum(1/coalesce(cote,'inf')) over (partition by race_id)` (overround retiré) ; `market_rank = rank() over (partition by race_id order by market_implied_prob desc)` ; `form_rank` via rang de `horse_avg_finish_last3` ; `form_minus_market_rank`, `delta_implied_prob_vs_winrate`. Étendre le SELECT final **et** déclarer chaque colonne dans `_feature_store_horse_ranking_v3.yml` avec son `data_type`.
- [ ] **Step 4: Run test to verify it passes** — `dbt build --select feature_store_horse_ranking_v3` → PASS (contrat enforced OK).
- [ ] **Step 5: Commit**

```bash
git add dbt/pmu/models/marts/feature_store_horse_ranking_v3.sql dbt/pmu/models/marts/_feature_store_horse_ranking_v3.yml dbt/pmu/tests/assert_market_implied_prob_sums.sql
git commit -m "feat(dbt): features marché implicite et déviations + contrat"
```

### Task 3: Full-refresh + contrôle de complétude

**Files:**
- Create: `training/check_feature_store_completeness.py`
- Test: `tests/training/test_check_feature_store_completeness.py`

**Interfaces:**
- Consumes: feature store après `dbt run --full-refresh`.
- Produces: `check_completeness(engine, lookback_days=90) -> dict` renvoyant `{missing_days: [...], ok: bool}`.

- [ ] **Step 1: Write the failing test** — `test_check_completeness_flags_gap` : un jeu de dates avec un trou → `ok is False` et le jour manquant listé.
- [ ] **Step 2: Run test to verify it fails** — `pytest tests/training/test_check_feature_store_completeness.py -v` → FAIL.
- [ ] **Step 3: Implement** — requête distincte des `course_date` sur la fenêtre de lookback, détection des jours manquants vs calendrier attendu.
- [ ] **Step 4: Run test to verify it passes** — PASS.
- [ ] **Step 5: Run full-refresh + check (verification réelle)** — `dbt run --full-refresh --select feature_store_horse_ranking_v3` puis `python training/check_feature_store_completeness.py` → `ok: true`.
- [ ] **Step 6: Commit**

```bash
git add training/check_feature_store_completeness.py tests/training/test_check_feature_store_completeness.py
git commit -m "feat(training): contrôle de complétude du feature store"
```

### Task 4: Harnais — chargement, baseline cotes, métriques delta

**Files:**
- Create: `training/train.py`
- Test: `tests/training/test_train.py`

**Interfaces:**
- Consumes: feature store (colonnes Task 1-2).
- Produces: `build_group(df, group_col="race_id") -> list[int]`, `odds_baseline_ndcg(df, k) -> float`, `model_ndcg(df, score_col, k) -> float`, `delta_ndcg(model_df, k) -> float`, `split_temporal(df) -> (train, valid, test)`, `filter_complete_odds(df) -> df`.

- [ ] **Step 1: Write the failing test** — `test_odds_baseline_and_delta` : sur un petit DataFrame où les cotes prédisent l'ordre réel, `odds_baseline_ndcg(df,1) > 0.9` ; `test_filter_complete_odds_drops_race_without_odds` : une course sans cote est retirée.
- [ ] **Step 2: Run test to verify it fails** — FAIL (fonctions absentes).
- [ ] **Step 3: Implement** — implémenter les fonctions ci-dessus ; `odds_baseline_ndcg` utilise `market_implied_prob` comme score ; `filter_complete_odds` restreint aux courses dont toutes les lignes ont une cote.
- [ ] **Step 4: Run test to verify it passes** — PASS.
- [ ] **Step 5: Commit**

```bash
git add training/train.py tests/training/test_train.py
git commit -m "feat(training): baseline cotes et métrique delta NDCG"
```

### Task 5: Harnais — ranker (algo param) + ablation + benchmark + export MLflow

**Files:**
- Modify: `training/train.py`
- Test: `tests/training/test_train.py`

**Interfaces:**
- Consumes: fonctions Task 4 ; `feature_cols`/`categorical_cols`.
- Produces: `train_ranker(X, y, group, algo="lgbm", categorical_cols=...) -> model`, `ablation_cols(feature_cols) -> list` (retire toute feature marché), `run_benchmark(df, algos=("lgbm","catboost","plackett-luce")) -> pd.DataFrame`, `export_mlflow(model, metrics, feature_cols, categorical_cols, run_name) -> run_id`.

- [ ] **Step 1: Write the failing test** — `test_ablation_removes_all_market_features` : `ablation_cols` ne contient aucune colonne `market_*`/`cote*`/déviations ; `test_run_benchmark_returns_delta_per_algo` : DataFrame indexé par algo avec colonne `delta_ndcg_1`.
- [ ] **Step 2: Run test to verify it fails** — FAIL.
- [ ] **Step 3: Implement** — `train_ranker` prend l'algo en paramètre (LGBM défaut, CatBoost, Plackett-Luce/pairwise) ; `run_benchmark` entraîne chaque algo + bras ablation sur le même test et renvoie deltas + NDCG baseline ; `export_mlflow` logge métriques (modèle/baseline/delta/ablation), artefacts, `metadata/model_features.json`, signature + input_example, sous le nom d'artefact `ranker_v6`.
- [ ] **Step 4: Run test to verify it passes** — PASS.
- [ ] **Step 5: Run benchmark réel (verification)** — `python training/train.py` → affiche le tableau baseline vs LGBM/CatBoost/Plackett-Luce + delta ; le run MLflow `ranker_v6` existe.
- [ ] **Step 6: Commit**

```bash
git add training/train.py tests/training/test_train.py
git commit -m "feat(training): benchmark algo, ablation et export MLflow ranker_v6"
```

### Task 6: Câblage inférence — ranker_v6

**Files:**
- Modify: `api/app.py:36-61`
- Modify: `training/pred_inf.py:16,51`
- Delete: `training/pred.py`

**Interfaces:**
- Consumes: run MLflow `ranker_v6`, `metadata/model_features.json`.
- Produces: chargement `runs:/{RUN_ID}/ranker_v6` dans les deux fichiers.

- [ ] **Step 1: Write the failing test** — `tests/api/test_app_model_name.py` : le code charge `ranker_v6` (assertion sur la chaîne dans le source, ou test d'import avec RUN_ID factice).
- [ ] **Step 2: Run test to verify it fails** — FAIL.
- [ ] **Step 3: Implement** — remplacer `ranker_v5_hybrid` par `ranker_v6` dans `api/app.py` et `pred_inf.py` ; supprimer `training/pred.py` (bug `DB_URL`).
- [ ] **Step 4: Run test to verify it passes** — PASS.
- [ ] **Step 5: Commit**

```bash
git add api/app.py training/pred_inf.py tests/api/test_app_model_name.py
git rm training/pred.py
git commit -m "feat(api): câblage ranker_v6 et suppression pred.py"
```

### Task 7: Gate go/no-go + parité shadow + passation

**Files:**
- Create: `training/shadow_parity.py`
- Create: `docs/superpowers/specs/2026-12-03-go-nogo-checklist.md`
- Test: `tests/training/test_shadow_parity.py`

**Interfaces:**
- Consumes: run `ranker_v6`, API `/predict`, prédictions hors-ligne.
- Produces: `compare_shadow(offline_df, api_df) -> dict` (corr/écart max des `pred_score`), `go_no_go(benchmark_df, threshold=0.0) -> bool` (True si delta > 0 strict).

- [ ] **Step 1: Write the failing test** — `test_go_no_go_strict_positive` : delta = 0 → False ; delta = +0.005 → True.
- [ ] **Step 2: Run test to verify it fails** — FAIL.
- [ ] **Step 3: Implement** — implémenter `go_no_go` et `compare_shadow` ; rédiger la checklist de passation (mettre à jour `RUN_ID` dans HF Space, critère d'acceptation = shadow OK + delta > 0).
- [ ] **Step 4: Run test to verify it passes** — PASS.
- [ ] **Step 5: Commit**

```bash
git add training/shadow_parity.py tests/training/test_shadow_parity.py docs/superpowers/specs/2026-12-03-go-nogo-checklist.md
git commit -m "feat(training): gate go/no-go, parité shadow et checklist de passation"
```