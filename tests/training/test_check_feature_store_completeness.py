"""Tests du contrôle de complétude du feature store (training/check_feature_store_completeness.py).

Test hermétique : aucune vraie DB. On injecte un faux engine dont ``connect()``
renvoie un contexte manager factice ; ``pd.read_sql`` est patché pour renvoyer un
DataFrame de dates contrôlé. On vérifie la détection des jours manquants sur la
fenêtre de lookback.
"""

from datetime import date, timedelta
from unittest import mock

import pandas as pd

from training.check_feature_store_completeness import check_completeness


class _FakeConn:
    """Connexion factice : ``close()`` no-op, utilisable en context manager."""

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _FakeEngine:
    """Engine factice : ``connect()`` renvoie une connexion sans I/O."""

    def connect(self):
        return _FakeConn()


def test_check_completeness_flags_gap():
    # Fenêtre de 4 jours se terminant le 2026-04-04, avec un trou le 2026-04-02.
    end = date(2026, 4, 4)
    lookback_days = 4
    present = [
        end - timedelta(days=3),  # 2026-04-01
        end - timedelta(days=2),  # 2026-04-02  -> on va le retirer
        end - timedelta(days=1),  # 2026-04-03
        end,                      # 2026-04-04
    ]
    missing_expected = end - timedelta(days=2)  # 2026-04-02
    present.remove(missing_expected)

    df_dates = pd.DataFrame({"course_date": pd.to_datetime(present)})

    with mock.patch(
        "training.check_feature_store_completeness.pd.read_sql",
        return_value=df_dates,
    ):
        result = check_completeness(_FakeEngine(), lookback_days=lookback_days, end_date=end)

    assert result["ok"] is False
    assert result["missing_days"] == [missing_expected.isoformat()]