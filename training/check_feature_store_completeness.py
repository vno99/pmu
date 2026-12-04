"""Contrôle de complétude du feature store sur la fenêtre de lookback.

Après un ``dbt run --full-refresh`` de ``feature_store_horse_ranking_v3`` (voir
design §5.1), on vérifie que chaque jour de la fenêtre de lookback
(``feature_lookback_days``, 90 j par défaut) est bien présent dans le feature
store. Un jour manquant signale un trou de matérialisation qui invaliderait
l'entraînement (fenêtres glissantes calculées sur un historique incomplet).

Usage en ligne de commande :

    python training/check_feature_store_completeness.py

La connexion suit le style du repo (``DB_URL`` SQLAlchemy, cf.
``training/pred_inf.py`` / ``api/app.py``).
"""

import os
from datetime import date, datetime, timedelta

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()

# DB de données (cf. training/pred_inf.py). Surchargeable via DB_URL.
DB_URL = os.environ.get(
    "DB_URL", "postgresql+psycopg2://user:password@localhost:5433/data_db"
)

# Fenêtre de lookback par défaut : doit rester alignée sur la var dbt
# ``feature_lookback_days`` (dbt/pmu/dbt_project.yml).
DEFAULT_LOOKBACK_DAYS = 90

# Jours distincts présents dans le feature store sur la fenêtre de lookback.
SQL = """
select distinct course_date
from analytics_marts.feature_store_horse_ranking_v3
where course_date between %(start)s::date and %(end)s::date
  and race_id is not null
  and horse_id is not null
order by course_date
"""


def _expected_days(end_date, lookback_days):
    """Calendrier attendu : ``lookback_days`` jours se terminant à ``end_date`` (inclus)."""
    return [end_date - timedelta(days=offset) for offset in range(lookback_days - 1, -1, -1)]


def check_completeness(engine, lookback_days=DEFAULT_LOOKBACK_DAYS, end_date=None):
    """Vérifie que chaque jour de la fenêtre de lookback est présent.

    Args:
        engine: moteur SQLAlchemy (ou factice fournissant ``connect()``).
        lookback_days: taille de la fenêtre en jours (bornes incluses).
        end_date: jour de fin de fenêtre (``date``). Défaut = aujourd'hui.

    Returns:
        ``{"missing_days": [...], "ok": bool}`` où ``missing_days`` est la liste
        triée des jours ISO ``YYYY-MM-DD`` absents du feature store.
    """
    if end_date is None:
        end_date = date.today()
    elif isinstance(end_date, datetime):
        end_date = end_date.date()

    start_date = end_date - timedelta(days=lookback_days - 1)
    expected = _expected_days(end_date, lookback_days)

    with engine.connect() as conn:
        df = pd.read_sql(
            SQL, conn, params={"start": start_date.isoformat(), "end": end_date.isoformat()}
        )

    if df.empty:
        present = set()
    else:
        present = set(pd.to_datetime(df["course_date"]).dt.date)

    missing = [jour for jour in expected if jour not in present]
    return {
        "missing_days": [jour.isoformat() for jour in missing],
        "ok": len(missing) == 0,
    }


def main():
    engine = create_engine(DB_URL)
    result = check_completeness(engine)
    if result["ok"]:
        print("Feature store complet sur la fenêtre de lookback : ok: true")
    else:
        nb = len(result["missing_days"])
        print(f"Feature store incomplet : ok: false, {nb} jour(s) manquant(s)")
        for jour in result["missing_days"]:
            print(f"  - {jour}")
    engine.dispose()
    return result


if __name__ == "__main__":
    main()