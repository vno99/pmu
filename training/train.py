"""Harnais d'entraînement et d'évaluation du ranker PMU (v6).

Socle du harnais : chargement du feature store, split temporel, baseline
« cotes seules » et métrique delta NDCG. L'entraînement effectif des modèles
(LGBM / CatBoost / Plackett-Luce) est ajouté en Task 5 ; ce module ne contient
que les briques d'évaluation partagées par tous les algorithmes.

La baseline cotes utilise ``market_implied_prob`` comme score de référence. Le
delta NDCG (modèle - baseline) est le critère de succès : v6 n'est livré que
si delta > 0 strict sur le test.
"""

import os

import numpy as np
import pandas as pd
from sqlalchemy import create_engine
from sklearn.metrics import ndcg_score

# Connexion à la base de données (même convention que pred_inf.py / pred.py).
DB_URL = os.environ.get(
    "DB_URL", "postgresql+psycopg2://user:password@localhost:5433/data_db"
)

# Bornes du split temporel (dates ISO). À réactualiser vers 2026 à l'implémentation.
VALID_START = "2025-01-01"
TEST_START = "2025-07-01"

# Colonne de score produite par le modèle et par la baseline.
BASELINE_SCORE_COL = "market_implied_prob"
MODEL_SCORE_COL = "pred_score"
TARGET_COL = "relevance_score"


def load_feature_store(db_url: str = DB_URL) -> pd.DataFrame:
    """Charge le feature store v3 depuis PostgreSQL.

    N'est pas appelé à l'import (pas d'I/O au chargement du module).
    """
    engine = create_engine(db_url)
    sql = (
        "select * from analytics_marts.feature_store_horse_ranking_v3 "
        "where course_date is not null "
        "and race_id is not null "
        "and horse_id is not null "
        "order by course_date, course_heure_depart_ts, race_id, horse_id"
    )
    df = pd.read_sql(sql, engine)
    df["course_date"] = pd.to_datetime(df["course_date"])
    return df


def build_group(df, group_col="race_id") -> list[int]:
    """Tailles des groupes (courses) dans l'ordre d'apparition.

    Requis par LightGBM ``group=`` / l'évaluation NDCG par course.
    """
    return df.groupby(group_col, sort=False).size().tolist()


def _mean_group_ndcg(df, score_col, k) -> float:
    """NDCG@k moyen sur les courses d'au moins 2 partants."""
    scores = []
    for _, grp in df.groupby("race_id", sort=False):
        if len(grp) < 2:
            continue
        y_true = np.asarray([grp[TARGET_COL].to_numpy(dtype=float)])
        y_score = np.asarray([grp[score_col].to_numpy(dtype=float)])
        scores.append(ndcg_score(y_true, y_score, k=k))
    return float(np.mean(scores)) if scores else np.nan


def odds_baseline_ndcg(df, k) -> float:
    """NDCG@k de la baseline « cotes seules » (score = market_implied_prob)."""
    return _mean_group_ndcg(df, BASELINE_SCORE_COL, k)


def model_ndcg(df, score_col, k) -> float:
    """NDCG@k du modèle à partir de sa colonne de score."""
    return _mean_group_ndcg(df, score_col, k)


def delta_ndcg(model_df, k) -> float:
    """Delta NDCG@k = NDCG modèle (pred_score) - NDCG baseline cotes.

    Critère de succès : strictement positif sur le test.
    """
    return model_ndcg(model_df, MODEL_SCORE_COL, k) - odds_baseline_ndcg(model_df, k)


def filter_complete_odds(df) -> pd.DataFrame:
    """Restreint aux courses dont TOUTES les lignes ont une cote.

    Une cote = ``coalesce(participant_cote_directe, participant_cote_reference)``.
    Une seule ligne sans cote disqualifie la course entière.
    """
    df = df.copy()
    df["_has_odds"] = (
        pd.to_numeric(df["participant_cote_directe"], errors="coerce").notna()
        | pd.to_numeric(df["participant_cote_reference"], errors="coerce").notna()
    )
    complete_races = df.groupby("race_id")["_has_odds"].all()
    keep = complete_races[complete_races].index
    return df[df["race_id"].isin(keep)].drop(columns="_has_odds").reset_index(drop=True)


def split_temporal(df):
    """Split temporel récent en (train, valid, test).

    train < 2025-01-01 ; 2025-01-01 <= valid < 2025-07-01 ; test >= 2025-07-01.
    """
    dates = pd.to_datetime(df["course_date"])
    train = df[dates < VALID_START].copy()
    valid = df[(dates >= VALID_START) & (dates < TEST_START)].copy()
    test = df[dates >= TEST_START].copy()
    return train, valid, test