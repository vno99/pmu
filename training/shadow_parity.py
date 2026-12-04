"""Gate go/no-go et contrôle de parité shadow pour le ranker PMU (v6).

Deux briques de fin de pipeline, sans I/O (pas de DB, pas d'API) :

- ``go_no_go`` matérialise l'autorité du design (§7) : v6 n'est livré que si le
  delta NDCG vs baseline cotes est **strictement positif** sur le test. Un delta
  nul (le cas d'échec du v5) ou négatif bloque la livraison → on garde v5.
- ``compare_shadow`` compare les prédictions hors-ligne (run d'entraînement) aux
  prédictions servies par l'API en mode shadow, pour détecter un train/serve
  skew résiduel (corrélation + écart max des ``pred_score``).

Les DataFrames sont alignés par position (index réinitialisé) : l'appelant
fournit offline et API dans le même ordre de lignes (mêmes courses / chevaux).
"""

import numpy as np
import pandas as pd

# Colonne de score produite par le modèle et par l'API.
SCORE_COL = "pred_score"
# Colonne du harnais de benchmark (training/train.py) portant le delta NDCG@1.
DELTA_COL = "delta_ndcg_1"


def go_no_go(benchmark_df: pd.DataFrame, threshold: float = 0.0) -> bool:
    """Gate de livraison : True ssi le meilleur delta NDCG > ``threshold`` (strict).

    ``benchmark_df`` est le DataFrame renvoyé par ``run_benchmark`` (indexé par
    algo, colonne ``delta_ndcg_1``). Sur un benchmark multi-algo, c'est le
    **meilleur** delta qui tranche. Les deltas manquants (algo ``unavailable``)
    sont ignorés.

    La comparaison est **stricte** : ``delta == threshold`` renvoie ``False``
    (delta = 0 → False). C'est le critère go/no-go du design (§5.3 / §7).
    """
    if DELTA_COL not in benchmark_df.columns:
        raise KeyError(
            f"colonne {DELTA_COL!r} absente du benchmark "
            f"(colonnes: {list(benchmark_df.columns)})"
        )
    deltas = pd.to_numeric(benchmark_df[DELTA_COL], errors="coerce").dropna()
    if deltas.empty:
        return False
    return bool(deltas.max() > threshold)


def compare_shadow(offline_df: pd.DataFrame, api_df: pd.DataFrame) -> dict:
    """Compare les ``pred_score`` hors-ligne vs API (mode shadow).

    Renvoie un dict ``{"n", "corr", "max_abs_diff", "mean_abs_diff"}`` :

    - ``n``             : nombre de lignes comparées (intersection des longueurs) ;
    - ``corr``          : corrélation de Pearson entre les deux vecteurs de score
      (``nan`` si variance nulle) ;
    - ``max_abs_diff``  : écart absolu maximal (0 → parité parfaite) ;
    - ``mean_abs_diff`` : écart absolu moyen.

    Les deux DataFrames sont alignés par position. Une parité parfaite donne
    ``corr == 1`` et ``max_abs_diff == 0``.
    """
    if SCORE_COL not in offline_df.columns or SCORE_COL not in api_df.columns:
        raise KeyError(
            f"colonne {SCORE_COL!r} requise des deux côtés "
            f"(offline: {list(offline_df.columns)}, api: {list(api_df.columns)})"
        )

    offline = pd.to_numeric(
        offline_df[SCORE_COL].reset_index(drop=True), errors="coerce")
    api = pd.to_numeric(
        api_df[SCORE_COL].reset_index(drop=True), errors="coerce")

    n = min(len(offline), len(api))
    offline = offline.iloc[:n].to_numpy(dtype=float)
    api = api.iloc[:n].to_numpy(dtype=float)

    if n == 0:
        return {"n": 0, "corr": float("nan"),
                "max_abs_diff": float("nan"), "mean_abs_diff": float("nan")}

    diff = np.abs(offline - api)
    if np.std(offline) == 0 or np.std(api) == 0:
        # Corrélation indéfinie (variance nulle) : parité ssi vecteurs égaux.
        corr = 1.0 if np.array_equal(offline, api) else 0.0
    else:
        corr = float(np.corrcoef(offline, api)[0, 1])

    return {
        "n": int(n),
        "corr": corr,
        "max_abs_diff": float(diff.max()),
        "mean_abs_diff": float(diff.mean()),
    }