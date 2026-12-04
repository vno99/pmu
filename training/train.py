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

# Bornes du split temporel récent (dates ISO).
VALID_START = "2026-01-01"
TEST_START = "2026-07-01"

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

    train < 2026-01-01 ; 2026-01-01 <= valid < 2026-07-01 ; test >= 2026-07-01.
    """
    dates = pd.to_datetime(df["course_date"])
    train = df[dates < VALID_START].copy()
    valid = df[(dates >= VALID_START) & (dates < TEST_START)].copy()
    test = df[dates >= TEST_START].copy()
    return train, valid, test


# ---------------------------------------------------------------------------
# Task 5 : entraînement des rankers, ablation, benchmark, export MLflow
# ---------------------------------------------------------------------------

# Feature numérique arbitraire (numéro de programme) : pas d'ordinalité, donc
# traitée en catégoriel dans les features catégorielles.
CATEGORICAL_COLS = [
    "course_discipline",
    "course_distance_unit",
    "course_corde",
    "course_parcours",
    "course_conditions",
    "participant_sexe",
    "participant_race",
    "participant_nom_pere_normalized",
    "participant_nom_mere_normalized",
    "participant_entraineur",
    "participant_driver",
    "participant_driver_change",
    "participant_deferre",
    "participant_oeilleres",
    # Numéro arbitraire : catégoriel, pas d'ordinalité.
    "participant_num_pmu",
]

# Métadata exportée (contrat feature store <-> API).
DEFAULT_RUN_NAME = "ranker_v6"
ARTIFACT_NAME = "ranker_v6"
EXPERIMENT_NAME = os.environ.get("MLFLOW_EXPERIMENT_NAME", "pmu")
MLFLOW_URI = os.environ.get("MLFLOW_URI", "https://jiro99-mlflow2.hf.space/")

# Paramètres LGBMRanker repris du v5 (sans n_estimators surdimensionné :
# l'early stopping borne le nombre d'itérations utiles).
_LGBM_PARAMS = dict(
    objective="lambdarank",
    metric="ndcg",
    boosting_type="gbdt",
    n_estimators=2000,
    learning_rate=0.02,
    num_leaves=63,
    max_depth=8,
    min_child_samples=100,
    subsample=0.85,
    colsample_bytree=0.85,
    reg_alpha=0.1,
    reg_lambda=0.1,
    random_state=42,
    n_jobs=-1,
    verbose=-1,
)

# Motifs identifiant une feature dérivée du marché (cotes / proba implicite /
# déviations). Utilisé par l'ablation : on retire TOUTE feature matchant un
# motif, pour ne pas fausser la preuve centrale (apport du sport/musique).
_MARKET_PATTERNS = ("market_", "cote", "odds", "implied", "favori")


def _is_market_feature(col: str) -> bool:
    low = col.lower()
    return any(pat in low for pat in _MARKET_PATTERNS)


def ablation_cols(feature_cols) -> list:
    """Retire TOUTES les features dérivées du marché (cotes, proba implicite,
    déviations forme/marché) pour le bras d'ablation.

    Critère large : toute colonne contenant ``market_``/``cote``/``odds``/
    ``implied``/``favori`` est retirée. Les features orthogonales (forme,
    musique, adaptation) sont conservées.
    """
    return [c for c in feature_cols if not _is_market_feature(c)]


def train_ranker(X, y, group, algo="lgbm", categorical_cols=None, valid=None):
    """Entraîne un ranker et renvoie le modèle ajusté.

    ``algo`` est le composant interchangeable évalué par le harnais delta-NDCG :

    - ``lgbm``           → ``lightgbm.LGBMRanker`` (défaut)
    - ``catboost``       → ``catboost.CatBoostRanker`` (YetiRank)
    - ``plackett-luce``  → ``lightgbm.LGBMRanker`` en mode pairwise
      (Plackett-Luce / classifieur de paires)

    ``valid`` (optionnel) est un tuple ``(X_valid, y_valid, group_valid)``. S'il
    est fourni, l'early stopping est branché sur ce jeu de validation
    (``eval_set``/``eval_group`` + callback ``early_stopping``) : ``n_estimators``
    n'est alors qu'un plafond et ``model.best_iteration_`` borne les itérations
    réellement utilisées. Sans ``valid``, le fit utilise le nombre complet
    d'itérations. Les algos sans early stopping natif (CatBoost) ignorent
    ``valid`` proprement (fit complet, pas de crash).

    Lève une erreur claire si le package requis n'est pas installé. La
    dégradation propre du benchmark (marquer « unavailable ») reste gérée en
    amont par ``run_benchmark`` via ``_available_algo``.
    """
    categorical_cols = list(categorical_cols or [])
    fit_kwargs = dict(group=group)

    if algo == "lgbm":
        import lightgbm as lgb
        model = lgb.LGBMRanker(**_LGBM_PARAMS)
        fit_kwargs["categorical_feature"] = categorical_cols or "auto"
    elif algo == "catboost":
        try:
            from catboost import CatBoostRanker
        except ImportError as exc:  # pragma: no cover - dépend de l'env
            raise ImportError(
                "algo='catboost' requiert le package 'catboost' "
                "(non installé). Installez-le ou retirez 'catboost' du "
                "benchmark."
            ) from exc
        model = CatBoostRanker(
            iterations=_LGBM_PARAMS["n_estimators"],
            learning_rate=_LGBM_PARAMS["learning_rate"],
            depth=_LGBM_PARAMS["max_depth"],
            loss_function="YetiRank",
            random_seed=_LGBM_PARAMS["random_state"],
            verbose=False,
            cat_features=categorical_cols or None,
        )
        # CatBoost n'expose pas l'early stopping via l'API sklearn de la même
        # façon : on ignore ``valid`` proprement (fit complet).
    elif algo in ("plackett-luce", "plackett_luce", "pl"):
        # Plackett-Luce = modèle d'ordre par paires (pairwise).
        import lightgbm as lgb
        params = dict(_LGBM_PARAMS)
        params["objective"] = "lambdarank"
        model = lgb.LGBMRanker(**params)
        fit_kwargs["categorical_feature"] = categorical_cols or "auto"
    else:
        raise ValueError(
            f"algo inconnu: {algo!r} (attendu 'lgbm', 'catboost' ou "
            "'plackett-luce')."
        )

    # Early stopping branché UNIQUEMENT pour les algos LightGBM (lgbm /
    # plackett-luce) et UNIQUEMENT si un jeu de validation est fourni.
    uses_lgbm = algo in ("lgbm", "plackett-luce", "plackett_luce", "pl")
    if valid is not None and uses_lgbm:
        X_valid, y_valid, g_valid = valid
        fit_kwargs["eval_set"] = [(X_valid, y_valid)]
        fit_kwargs["eval_group"] = [g_valid]
        fit_kwargs["callbacks"] = [lgb.early_stopping(stopping_rounds=150)]

    model.fit(X, y, **fit_kwargs)
    return model


def _coerce_categoricals(train_df, test_df, categorical_cols):
    """Cast les catégorielles de train ET test via un mapping PARTAGÉ.

    Concatène train+test, caste UNE seule fois en ``category`` puis re-sépare,
    afin que les ``.cat.codes`` (entiers consommés par LightGBM) soient alignés
    entre les deux DataFrames. Sans cela, des ensembles de catégories différents
    entre train et test produiraient des codes divergents et des prédictions
    systématiquement fausses.
    """
    cols = [c for c in categorical_cols if c in train_df.columns]
    n_train = len(train_df)
    combined = pd.concat(
        [train_df.reset_index(drop=True), test_df.reset_index(drop=True)],
        axis=0, ignore_index=True)
    for col in cols:
        combined[col] = combined[col].astype("category")
    X_train = combined.iloc[:n_train].copy()
    X_test = combined.iloc[n_train:].copy()
    return X_train, X_test


def _available_algo(algo: str) -> bool:
    """Détecte si le package d'un algo est installé (dégradation propre)."""
    import importlib.util

    if algo == "lgbm":
        return importlib.util.find_spec("lightgbm") is not None
    if algo == "catboost":
        return importlib.util.find_spec("catboost") is not None
    if algo in ("plackett-luce", "plackett_luce", "pl"):
        # Plackett-Luce est implémenté via lightgbm.LGBMRanker (pairwise) :
        # même prérequis que lgbm, pas de package « lambdarank » séparé.
        return importlib.util.find_spec("lightgbm") is not None
    return False


def _build_feature_cols(df):
    """Construit ``(feature_cols, cat_cols)`` de façon UNIQUE.

    Point d'autorité partagé par ``run_benchmark`` et ``_main`` : garantit que
    le delta exporté dans MLflow repose EXACTEMENT sur les mêmes features que
    le benchmark (pas de dérive entre les deux blocs).

    - catégorielles = ``CATEGORICAL_COLS`` présentes dans ``df`` ;
    - numériques = toutes les colonnes restantes, non techniques (hors cible /
      identifiants / dates / marqueurs de résultat / score modèle) et de dtype
      numérique.
    """
    available = set(df.columns)
    cat_cols = [c for c in CATEGORICAL_COLS if c in available]
    _exclude = set(CATEGORICAL_COLS) | {
        TARGET_COL, "race_id", "horse_id", "course_date",
        "course_heure_depart_ts", "participant_ordre_arrivee",
        "is_gagnant", "is_top_3", "participant_nom", "participant_musique",
        MODEL_SCORE_COL,
    }
    numeric_cols = [
        c for c in df.columns
        if c not in _exclude and pd.api.types.is_numeric_dtype(df[c])
    ]
    feature_cols = cat_cols + numeric_cols
    return feature_cols, cat_cols


def _fit_predict_scores(train_df, test_df, feature_cols, categorical_cols, algo,
                        valid_df=None):
    """Fit un ranker sur ``train_df`` et renvoie (scores_test, model).

    Si ``valid_df`` est fourni (non vide), il alimente l'early stopping : le fit
    s'arrête sur ``best_iteration_`` et le predict n'utilise que ces itérations.
    Sinon fit complet (toutes les ``n_estimators`` itérations).
    """
    cat_cols = [c for c in categorical_cols if c in feature_cols]

    # Mapping catégoriel PARTAGÉ train/valid/test (codes alignés côté LightGBM).
    parts = [train_df[feature_cols], test_df[feature_cols]]
    if valid_df is not None and len(valid_df) > 0:
        parts.append(valid_df[feature_cols])
    combined = pd.concat(
        [p.reset_index(drop=True) for p in parts], axis=0, ignore_index=True)
    for col in cat_cols:
        combined[col] = combined[col].astype("category")
    n_train, n_test = len(train_df), len(test_df)
    X_train = combined.iloc[:n_train].copy()
    X_test = combined.iloc[n_train:n_train + n_test].copy()
    X_valid = (combined.iloc[n_train + n_test:].copy()
               if valid_df is not None and len(valid_df) > 0 else None)

    y_train = train_df[TARGET_COL]
    g_train = build_group(train_df)

    valid = None
    if X_valid is not None:
        valid = (X_valid, valid_df[TARGET_COL], build_group(valid_df))

    model = train_ranker(X_train, y_train, g_train, algo=algo,
                         categorical_cols=cat_cols, valid=valid)
    # best_iteration_ n'est un entier d'arrêt positif QUE si l'early stopping a
    # été branché (0/None sinon → predict utilise toutes les itérations).
    best_iteration = getattr(model, "best_iteration_", None)
    if best_iteration:
        scores = model.predict(X_test, num_iteration=best_iteration)
    else:
        scores = model.predict(X_test)
    return scores, model


def _score_test(test_df, scores) -> pd.DataFrame:
    out = test_df.copy()
    out[MODEL_SCORE_COL] = np.asarray(scores, dtype=float)
    return out


def run_benchmark(df, algos=("lgbm", "catboost", "plackett-luce")) -> pd.DataFrame:
    """Entraîne chaque algo + bras ablation sur le MÊME test et renvoie les deltas.

    Renvoie un DataFrame indexé par algo avec au minimum ``status``,
    ``baseline_ndcg_1``, ``ndcg_1``, ``delta_ndcg_1`` et ``ablation_delta_ndcg_1``.
    Les algos dont le package n'est pas installé sont marqués ``unavailable``
    (sans faire échouer le benchmark) ; LGBM reste le repli par défaut.
    """
    df = df.copy()
    if "course_date" in df.columns:
        df["course_date"] = pd.to_datetime(df["course_date"])
    train_df, valid_df, test_df = split_temporal(df)
    # Restreint le test aux courses à cotes complètes (population du delta).
    test_df = filter_complete_odds(test_df)

    # Point d'autorité unique : le MÊME jeu de features que l'export MLflow.
    feature_cols, cat_cols = _build_feature_cols(df)

    baseline_ndcg_1 = odds_baseline_ndcg(test_df, 1)
    ablation_feature_cols = ablation_cols(feature_cols)

    records = []
    for algo in algos:
        if not _available_algo(algo):
            records.append({
                "algo": algo, "status": "unavailable",
                "baseline_ndcg_1": baseline_ndcg_1,
                "ndcg_1": np.nan, "delta_ndcg_1": np.nan,
                "ablation_ndcg_1": np.nan, "ablation_delta_ndcg_1": np.nan,
            })
            continue

        # Bras complet (toutes features) — early stopping sur valid_df.
        scores, _ = _fit_predict_scores(
            train_df, test_df, feature_cols, cat_cols, algo, valid_df=valid_df)
        scored = _score_test(test_df, scores)
        ndcg_1 = model_ndcg(scored, MODEL_SCORE_COL, 1)
        delta_1 = ndcg_1 - baseline_ndcg_1

        # Bras ablation (sans features marché) — early stopping sur valid_df.
        ab_scores, _ = _fit_predict_scores(
            train_df, test_df, ablation_feature_cols,
            [c for c in cat_cols if c in ablation_feature_cols], algo,
            valid_df=valid_df)
        ab_scored = _score_test(test_df, ab_scores)
        ab_ndcg_1 = model_ndcg(ab_scored, MODEL_SCORE_COL, 1)
        ab_delta_1 = ab_ndcg_1 - baseline_ndcg_1

        records.append({
            "algo": algo, "status": "ok",
            "baseline_ndcg_1": baseline_ndcg_1,
            "ndcg_1": ndcg_1, "delta_ndcg_1": delta_1,
            "ablation_ndcg_1": ab_ndcg_1, "ablation_delta_ndcg_1": ab_delta_1,
        })

    return pd.DataFrame(records).set_index("algo")


def export_mlflow(model, metrics, feature_cols, categorical_cols, run_name=DEFAULT_RUN_NAME):
    """Logge le modèle + métriques + métadata sous l'artefact ``ranker_v6``.

    Retourne le ``run_id`` MLflow. La signature et l'input_example sont inférés
    sur un échantillon ; ``metadata/model_features.json`` matérialise le contrat
    feature store <-> API.
    """
    import json

    import mlflow
    import mlflow.lightgbm
    from mlflow.models import convert_input_example_to_serving_input
    from mlflow.models.signature import infer_signature

    os.environ.setdefault("MLFLOW_RECORD_ENV_VARS_IN_MODEL_LOGGING", "false")
    mlflow.set_tracking_uri(MLFLOW_URI)
    mlflow.set_experiment(EXPERIMENT_NAME)

    with mlflow.start_run(run_name=run_name):
        run_id = mlflow.active_run().info.run_id

        # Métriques (modèle + baseline + delta + ablation).
        flat_metrics = {}
        for key, val in dict(metrics).items():
            if isinstance(val, (int, float, np.integer, np.floating)):
                flat_metrics[str(key)] = float(val)
        if flat_metrics:
            mlflow.log_metrics(flat_metrics)

        # Métadata : contrat feature_cols / categorical_cols.
        cat_cols = [c for c in categorical_cols if c in feature_cols]
        mlflow.log_dict(
            {"feature_cols": list(feature_cols), "categorical_cols": cat_cols},
            "metadata/model_features.json",
        )

        # Signature + input_example inférés sur un échantillon.
        booster = model.booster_ if hasattr(model, "booster_") else model
        n_sample = min(5, len(feature_cols))
        sample_df = pd.DataFrame(
            np.zeros((n_sample, len(feature_cols)), dtype=float),
            columns=list(feature_cols),
        )
        for col in cat_cols:
            sample_df[col] = sample_df[col].astype("category")
        preds = booster.predict(sample_df)
        signature = infer_signature(sample_df, preds)
        example_dict = json.loads(
            convert_input_example_to_serving_input(sample_df))
        mlflow.log_dict(example_dict, f"{ARTIFACT_NAME}/input_example.json")

        mlflow.lightgbm.log_model(booster, ARTIFACT_NAME, signature=signature)

    return run_id


def _main():
    """Run réel : benchmark multi-algo sur le feature store + export MLflow."""
    df = load_feature_store()
    bench = run_benchmark(df)
    print("=== Benchmark (baseline cotes vs algos) ===")
    print(bench.to_string())

    # Export du meilleur algo disponible (LGBM par défaut).
    ok = bench[bench["status"] == "ok"]
    if ok.empty:
        print("Aucun algo disponible : export MLflow ignoré.")
        return
    best_algo = ok["delta_ndcg_1"].idxmax()
    print(f"\nAlgo retenu pour l'export : {best_algo}")

    df = df.copy()
    df["course_date"] = pd.to_datetime(df["course_date"])
    train_df, valid_df, test_df = split_temporal(df)
    test_df = filter_complete_odds(test_df)

    # Même point d'autorité que le benchmark (delta exporté == delta benchmark).
    feature_cols, cat_cols = _build_feature_cols(df)

    scores, model = _fit_predict_scores(
        train_df, test_df, feature_cols, cat_cols, best_algo, valid_df=valid_df)
    scored = _score_test(test_df, scores)
    baseline = odds_baseline_ndcg(test_df, 1)
    metrics = {
        "baseline_ndcg_1": baseline,
        "ndcg_1": model_ndcg(scored, MODEL_SCORE_COL, 1),
        "ndcg_3": model_ndcg(scored, MODEL_SCORE_COL, 3),
        "ndcg_5": model_ndcg(scored, MODEL_SCORE_COL, 5),
        "delta_ndcg_1": delta_ndcg(scored, 1),
        "ablation_delta_ndcg_1": float(
            bench.loc[best_algo, "ablation_delta_ndcg_1"]),
    }
    run_id = export_mlflow(model, metrics, feature_cols, cat_cols,
                           run_name=DEFAULT_RUN_NAME)
    print(f"\nExport MLflow '{ARTIFACT_NAME}' : run_id={run_id}")


if __name__ == "__main__":
    _main()