"""Tests du gate go/no-go et de la parité shadow (training/shadow_parity.py).

Tests hermétiques : aucune DB, aucune API réelle. On construit de petits
DataFrames pandas en fixture. Le gate go/no-go matérialise l'autorité du design
(§7) : v6 n'est livré que si delta NDCG > 0 STRICT (delta = 0 → False).
"""

import numpy as np
import pandas as pd
import pytest

from training.shadow_parity import compare_shadow, go_no_go


def _bench(delta):
    """DataFrame de benchmark minimal (une ligne, colonne delta_ndcg_1)."""
    return pd.DataFrame({"delta_ndcg_1": [delta]})


def test_go_no_go_strict_positive():
    """delta = 0 → False ; delta = +0.005 → True (strict, pas >=)."""
    assert go_no_go(_bench(0.0)) is False
    assert go_no_go(_bench(+0.005)) is True


def test_go_no_go_negative_is_false():
    """Un delta négatif ne passe pas le gate."""
    assert go_no_go(_bench(-0.01)) is False


def test_go_no_go_custom_threshold_strict():
    """Le seuil est strict : delta == threshold → False, > threshold → True."""
    assert go_no_go(_bench(0.05), threshold=0.05) is False
    assert go_no_go(_bench(0.051), threshold=0.05) is True


def test_go_no_go_uses_best_algo_when_multirow():
    """Sur un benchmark multi-algo, c'est le MEILLEUR delta qui tranche."""
    bench = pd.DataFrame({"delta_ndcg_1": [-0.02, 0.0, 0.004]})
    assert go_no_go(bench) is True


def test_compare_shadow_identical():
    """Offline == API → corrélation 1, écart max 0."""
    df = pd.DataFrame({"pred_score": [0.1, 0.5, 0.9]})
    out = compare_shadow(df, df.copy())
    assert out["corr"] == pytest.approx(1.0)
    assert out["max_abs_diff"] == pytest.approx(0.0)
    assert out["n"] == 3


def test_compare_shadow_reports_gap():
    """Un écart connu est reflété dans max_abs_diff et une corr < 1."""
    offline = pd.DataFrame({"pred_score": [0.1, 0.2, 0.3]})
    api = pd.DataFrame({"pred_score": [0.1, 0.2, 0.8]})
    out = compare_shadow(offline, api)
    assert out["max_abs_diff"] == pytest.approx(0.5)
    assert out["corr"] < 1.0
    assert out["n"] == 3