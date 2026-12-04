"""Tests du harnais d'entraînement (training/train.py).

Tests hermétiques : aucune vraie DB. On construit de petits DataFrames pandas
en fixture. On vérifie la baseline « cotes seules » (NDCG élevé quand les cotes
prédisent l'ordre réel), le retrait des courses sans cote complète, le split
temporel et la métrique delta NDCG.
"""

import numpy as np
import pandas as pd
import pytest

from training.train import (
    build_group,
    delta_ndcg,
    filter_complete_odds,
    model_ndcg,
    odds_baseline_ndcg,
    split_temporal,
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
    for d, n in [("2024-06-01", 2), ("2025-03-01", 2), ("2025-09-01", 2)]:
        for i in range(n):
            rows.append({"race_id": f"{d}-{i}", "course_date": d, "relevance_score": 5 - i,
                         "market_implied_prob": 0.5 - 0.1 * i, "pred_score": 0.0})
    df = pd.DataFrame(rows)

    train, valid, test = split_temporal(df)

    assert train["course_date"].max() < "2025-01-01"
    assert valid["course_date"].min() >= "2025-01-01"
    assert valid["course_date"].max() < "2025-07-01"
    assert test["course_date"].min() >= "2025-07-01"
    assert len(train) + len(valid) + len(test) == len(df)