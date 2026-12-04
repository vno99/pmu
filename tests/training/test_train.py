"""Tests du harnais d'entraînement (training/train.py).

Tests hermétiques : aucune vraie DB. On construit de petits DataFrames pandas
en fixture. On vérifie la baseline « cotes seules » (NDCG élevé quand les cotes
prédisent l'ordre réel), le retrait des courses sans cote complète, le split
temporel et la métrique delta NDCG.
"""

import importlib.util

import numpy as np
import pandas as pd
import pytest

from training.train import (
    _coerce_categoricals,
    ablation_cols,
    build_group,
    delta_ndcg,
    filter_complete_odds,
    model_ndcg,
    odds_baseline_ndcg,
    run_benchmark,
    split_temporal,
    train_ranker,
)


def _df_odds_predict_order():
    """Deux courses où ``market_implied_prob`` prédit parfaitement l'ordre réel.

    La relevance_score décroît avec l'ordre d'arrivée (5, 4, 3...). La cote
    implicite est d'autant plus élevée que le cheval est mieux classé.
    """
    rows = [
        # course A : le favori (proba la plus haute) gagne
        {"race_id": "A", "horse_id": 1, "relevance_score": 5, "market_implied_prob": 0.50,
         "participant_cote_directe": 2.0, "participant_cote_reference": None, "course_date": "2024-06-01"},
        {"race_id": "A", "horse_id": 2, "relevance_score": 4, "market_implied_prob": 0.30,
         "participant_cote_directe": 3.3, "participant_cote_reference": None, "course_date": "2024-06-01"},
        {"race_id": "A", "horse_id": 3, "relevance_score": 3, "market_implied_prob": 0.20,
         "participant_cote_directe": 5.0, "participant_cote_reference": None, "course_date": "2024-06-01"},
        # course B : ordre inversé mais cotes cohérentes avec l'arrivée
        {"race_id": "B", "horse_id": 4, "relevance_score": 5, "market_implied_prob": 0.45,
         "participant_cote_directe": 2.2, "participant_cote_reference": None, "course_date": "2024-06-02"},
        {"race_id": "B", "horse_id": 5, "relevance_score": 4, "market_implied_prob": 0.35,
         "participant_cote_directe": 2.8, "participant_cote_reference": None, "course_date": "2024-06-02"},
        {"race_id": "B", "horse_id": 6, "relevance_score": 3, "market_implied_prob": 0.20,
         "participant_cote_directe": 5.0, "participant_cote_reference": None, "course_date": "2024-06-02"},
    ]
    return pd.DataFrame(rows)


def test_odds_baseline_and_delta():
    df = _df_odds_predict_order()

    # La baseline cotes seule prédit bien l'ordre réel.
    baseline = odds_baseline_ndcg(df, 1)
    assert baseline > 0.9

    # delta_ndcg = ndcg modèle - ndcg baseline ; avec un score identique à la
    # baseline, le delta doit être ~0.
    df_model = df.copy()
    df_model["pred_score"] = df_model["market_implied_prob"]
    assert model_ndcg(df_model, "pred_score", 1) == pytest.approx(baseline)
    assert delta_ndcg(df_model, 1) == pytest.approx(0.0)


def test_filter_complete_odds_drops_race_without_odds():
    df = _df_odds_predict_order()
    # Ajoute une course C dont une ligne n'a aucune cote (directe ET référence null).
    extra = pd.DataFrame(
        [
            {"race_id": "C", "horse_id": 7, "relevance_score": 5, "market_implied_prob": 0.0,
             "participant_cote_directe": None, "participant_cote_reference": None, "course_date": "2024-06-03"},
            {"race_id": "C", "horse_id": 8, "relevance_score": 4, "market_implied_prob": 0.4,
             "participant_cote_directe": 2.5, "participant_cote_reference": None, "course_date": "2024-06-03"},
        ]
    )
    df = pd.concat([df, extra], ignore_index=True)

    filtered = filter_complete_odds(df)

    # La course C (cote incomplète) est retirée, A et B conservées.
    assert set(filtered["race_id"].unique()) == {"A", "B"}
    assert len(filtered) == len(df) - 2


def test_build_group_sizes():
    df = _df_odds_predict_order()
    groups = build_group(df)
    assert groups == [3, 3]


def test_split_temporal_partitions_by_date():
    rows = []
    for d, n in [("2025-06-01", 2), ("2026-03-01", 2), ("2026-09-01", 2)]:
        for i in range(n):
            rows.append({"race_id": f"{d}-{i}", "course_date": d, "relevance_score": 5 - i,
                         "market_implied_prob": 0.5 - 0.1 * i, "pred_score": 0.0})
    df = pd.DataFrame(rows)

    train, valid, test = split_temporal(df)

    assert train["course_date"].max() < "2026-01-01"
    assert valid["course_date"].min() >= "2026-01-01"
    assert valid["course_date"].max() < "2026-07-01"
    assert test["course_date"].min() >= "2026-07-01"
    assert len(train) + len(valid) + len(test) == len(df)


# ---------------------------------------------------------------------------
# Task 5 : ablation, benchmark multi-algo
# ---------------------------------------------------------------------------

# Toutes les features marché/dérivées présentes dans le feature store v3 et
# dans la liste `market_cols` du v5. L'ablation doit TOUTES les retirer.
_MARKET_FEATURES = [
    "participant_cote_directe",
    "participant_cote_reference",
    "participant_est_favori",
    "race_avg_odds",
    "rel_odds_vs_race",
    "market_implied_prob",
    "market_rank",
    "delta_implied_prob_vs_winrate",
    "form_minus_market_rank",
]

# Features orthogonales (sport / forme / musique) qui doivent SURVIVRE.
_ORTHOGONAL_FEATURES = [
    "horse_avg_finish_last3",
    "horse_avg_finish_last5",
    "driver_win_rate_last20",
    "trainer_win_rate_last20",
    "music_top3_rate_last10",
    "form_rank",
    "participant_num_pmu",
    "course_distance",
]


def test_ablation_removes_all_market_features():
    feature_cols = _ORTHOGONAL_FEATURES + _MARKET_FEATURES

    kept = ablation_cols(feature_cols)

    # Aucune colonne marché ne subsiste (cotes, proba implicite, déviations).
    for col in kept:
        low = col.lower()
        assert not low.startswith("market_")
        assert not low.startswith("cote")
        assert "cote" not in low
        assert "odds" not in low
        assert "implied" not in low
        assert "favori" not in low
        assert col not in ("market_rank", "form_minus_market_rank",
                           "delta_implied_prob_vs_winrate")

    # Les features orthogonales sont conservées.
    for col in _ORTHOGONAL_FEATURES:
        assert col in kept

    # L'ablation retire au moins toutes les features marché fournies.
    assert set(_MARKET_FEATURES).isdisjoint(set(kept))


def _benchmark_df():
    """Jeu synthétique multi-courses avec cotes prédisant l'ordre réel.

    Baseline NDCG@1 élevée ; les features orthogonales encodent aussi l'ordre
    pour que le modèle puisse apprendre un delta >= 0 sans dépendre des cotes.
    """
    rng = np.random.default_rng(0)
    rows = []
    # Répartit les courses sur train / valid / test (split 2026) pour que le
    # fit LGBM ait des données d'entraînement et un test non vide.
    dates = (["2025-06-%02d" % (r + 1) for r in range(2)]
             + ["2026-03-%02d" % (r + 1) for r in range(2)]
             + ["2026-09-%02d" % (r + 1) for r in range(2)])
    for r in range(6):
        race = f"R{r}"
        date = dates[r]
        # 4 partants ; relevance décroissante avec l'ordre d'arrivée.
        for i in range(4):
            implied = 0.40 - 0.10 * i
            rows.append({
                "race_id": race,
                "horse_id": r * 10 + i,
                "course_date": date,
                "relevance_score": 4 - i,
                "participant_ordre_arrivee": i + 1,
                "is_top_3": 1 if i < 3 else 0,
                "market_implied_prob": implied,
                "participant_cote_directe": 1.0 / implied,
                "participant_cote_reference": None,
                "participant_est_favori": 1 if i == 0 else 0,
                "race_avg_odds": 3.0,
                "rel_odds_vs_race": 0.1 * (2 - i),
                "market_rank": i + 1,
                "form_rank": i + 1,
                "delta_implied_prob_vs_winrate": 0.05 * (2 - i),
                "form_minus_market_rank": 0,
                "horse_avg_finish_last3": float(4 - i),
                "horse_avg_finish_last5": float(4 - i),
                "driver_win_rate_last20": 0.3 - 0.05 * i,
                "trainer_win_rate_last20": 0.3 - 0.05 * i,
                "music_top3_rate_last10": 0.5 - 0.1 * i,
                "participant_num_pmu": i + 1,
                "course_distance": 2000,
            })
    df = pd.DataFrame(rows)
    # Bruit déterministe pour éviter un fit parfaitement trivial.
    df["horse_avg_finish_last3"] += rng.normal(0, 0.01, len(df))
    return df


def test_run_benchmark_returns_delta_per_algo():
    df = _benchmark_df()

    bench = run_benchmark(df, algos=("lgbm",))

    # DataFrame indexé par algo, avec une colonne delta_ndcg_1.
    assert isinstance(bench, pd.DataFrame)
    assert "delta_ndcg_1" in bench.columns
    assert "ndcg_1" in bench.columns
    assert "baseline_ndcg_1" in bench.columns
    assert list(bench.index) == ["lgbm"]
    # Le bras ablation est présent (delta sans features marché).
    assert "ablation_delta_ndcg_1" in bench.columns
    # LGBM est disponible dans l'environnement de test.
    assert bench.loc["lgbm", "status"] == "ok"
    assert np.isfinite(bench.loc["lgbm", "delta_ndcg_1"])


def test_run_benchmark_degrades_when_algo_unavailable():
    df = _benchmark_df()

    # « catboost » n'est pas installé : le benchmark ne doit pas crasher et doit
    # marquer l'algo « unavailable » tout en continuant avec LGBM.
    bench = run_benchmark(df, algos=("lgbm", "catboost"))

    assert set(bench.index) == {"lgbm", "catboost"}
    assert bench.loc["catboost", "status"] == "unavailable"
    assert bench.loc["lgbm", "status"] == "ok"


def test_train_ranker_dispatches_on_algo_type():
    """``train_ranker`` doit construire le bon estimateur selon ``algo``."""
    import lightgbm as lgb

    df = _benchmark_df()
    train_df, _, _ = split_temporal(df)
    feature_cols = ["horse_avg_finish_last3", "participant_num_pmu"]
    cat_cols = ["participant_num_pmu"]
    X_train, _ = _coerce_categoricals(train_df[feature_cols], train_df[feature_cols], cat_cols)
    y_train = train_df["relevance_score"]
    g_train = build_group(train_df)

    model_lgbm = train_ranker(X_train, y_train, g_train, algo="lgbm",
                              categorical_cols=cat_cols)
    assert isinstance(model_lgbm, lgb.LGBMRanker)

    # Plackett-Luce = LGBMRanker pairwise (même estimateur, objectif d'ordre).
    model_pl = train_ranker(X_train, y_train, g_train, algo="plackett-luce",
                            categorical_cols=cat_cols)
    assert isinstance(model_pl, lgb.LGBMRanker)

    # CatBoost absent de l'env → erreur claire (la dégradation propre est gérée
    # par run_benchmark, pas par train_ranker).
    if importlib.util.find_spec("catboost") is None:
        with pytest.raises(ImportError):
            train_ranker(X_train, y_train, g_train, algo="catboost",
                         categorical_cols=cat_cols)

    # Algo inconnu → ValueError.
    with pytest.raises(ValueError):
        train_ranker(X_train, y_train, g_train, algo="inconnu",
                     categorical_cols=cat_cols)


def test_coerce_categoricals_shares_mapping_across_splits():
    """train et test avec catégories DIFFÉRENTES doivent partager le mapping.

    Sans mapping partagé, les ``.cat.codes`` diffèrent et LightGBM prédit faux.
    On vérifie que le code d'une catégorie de test correspond au code de la même
    catégorie vue côté train (catégories disjointes ici).
    """
    train_df = pd.DataFrame({
        "race_id": ["A", "A"],
        "course_date": ["2025-06-01", "2025-06-01"],
        "relevance_score": [5, 4],
        "participant_driver": ["durand", "dupont"],  # catégories train
        "horse_avg_finish_last3": [1.0, 2.0],
    })
    test_df = pd.DataFrame({
        "race_id": ["B", "B"],
        "course_date": ["2026-09-01", "2026-09-01"],
        "relevance_score": [5, 4],
        "participant_driver": ["martin", "durand"],  # "martin" absent du train
        "horse_avg_finish_last3": [1.5, 2.5],
    })
    feature_cols = ["participant_driver", "horse_avg_finish_last3"]

    X_train, X_test = _coerce_categoricals(
        train_df[feature_cols], test_df[feature_cols], ["participant_driver"])

    # Catégories partagées : le mapping est commun (mêmes catgories listées).
    assert list(X_train["participant_driver"].cat.categories) == \
        list(X_test["participant_driver"].cat.categories)
    # "durand" (vu des deux côtés) a le MÊME code dans train et test.
    cats = list(X_train["participant_driver"].cat.categories)
    code_durand = cats.index("durand")
    train_codes = dict(zip(X_train["participant_driver"], X_train["participant_driver"].cat.codes))
    test_codes = dict(zip(X_test["participant_driver"], X_test["participant_driver"].cat.codes))
    assert train_codes["durand"] == code_durand
    assert test_codes["durand"] == code_durand
    # "martin" (test only) reçoit un code valide dans le mapping partagé.
    assert test_codes["martin"] == cats.index("martin")