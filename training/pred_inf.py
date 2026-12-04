import os
from datetime import datetime

import mlflow.lightgbm
import pandas as pd
from airflow.sdk import task
from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()

os.environ["MLFLOW_RECORD_ENV_VARS_IN_MODEL_LOGGING"] = "false"
MLFLOW_URI = os.environ["MLFLOW_URI"]
EXPERIMENT_NAME = "pmu"
# MODEL_ID = "m-da32484e4462408aa1cc8a4bb94c9a1b"
RUN_ID = "b03737dbf4a24292b9479fce8cdffff2"



DB_URL = "postgresql+psycopg2://user:password@localhost:5433/data_db"

SQL = """
select *
from analytics_marts.feature_store_horse_ranking_v3
where course_date = CURRENT_DATE
  and race_id is not null
  and horse_id is not null
order by course_date, course_heure_depart_ts, race_id, horse_id
"""

# @task
def predict_rankings(features_path: str):
    engine = create_engine(DB_URL)
    df_today = pd.read_sql(SQL, engine)

    # df_today['participant_cote_reference'] = pd.to_numeric(
    #     df_today['participant_cote_reference'], 
    #     errors='coerce'
    # ).astype('float32')

    df_today['participant_cote_reference'] = df_today['participant_cote_reference'].astype('float32')
    df_today['participant_est_favori'] = df_today['participant_est_favori'].astype('float32')


    if df_today.empty:
        raise ValueError(f"Aucune course trouvée dans le Feature Store pour la date : {datetime.today()}")
    
    mlflow.set_tracking_uri(MLFLOW_URI)
    mlflow.set_experiment(EXPERIMENT_NAME)
    # model = mlflow.sklearn.load_model(f"models:/{MODEL_ID}")
    model = mlflow.lightgbm.load_model(f"runs:/{RUN_ID}/ranker_v6")

    model_features_uri = f"runs:/{RUN_ID}/metadata/model_features.json"
    metadata = mlflow.artifacts.load_dict(model_features_uri)

    feature_cols = metadata["feature_cols"]
    categorical_cols = metadata["categorical_cols"]
    


    for col in categorical_cols:
        if col in df_today.columns:
            df_today[col] = df_today[col].astype("category")

    X_today = df_today[feature_cols]

    df_today["pred_score"] = model.predict(X_today)

    df_today.to_csv("predi.csv")



    # # 1. Charger les features calculées à l'étape précédente
    # df_today = pd.read_parquet(features_path)
    
    # # 2. Charger le modèle depuis le registre MLflow
    # model_uri = "models:/horse_ranker_v6/Production"
    # model = mlflow.lightgbm.load_model(model_uri)
    
    # # 3. Faire la prédiction (LightGBM renvoie un numpy array de scores)
    # X_today = df_today[model.feature_name()] # Garantit le bon ordre des colonnes
    # df_today["pred_score"] = model.predict(X_today)
    
    # # 4. Calculer le rang par course
    # df_today["pred_rank"] = (
    #     df_today.groupby("race_id")["pred_score"]
    #     .rank(ascending=False, method="first")
    #     .astype(int)
    # )
    
    # # 5. Sauvegarder les prédictions
    # output_path = "/chemin/vers/predictions_du_jour.parquet"
    # df_today.to_parquet(output_path)
    
    # return output_path


if __name__ == "__main__":
    predict_rankings(None)
