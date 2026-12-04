# Refonte du modèle de prédiction d'ordre d'arrivée (ranker_v6)

**Date :** 2026-12-03
**Statut :** brouillon en attente d'approbation
**Périmètre :** couche modèle (entraînement + évaluation) et corrections du feature store. Pas l'ETL d'extraction ni l'orchestration Airflow.

## 1. Intention et pourquoi

L'objectif produit est de **reproduire l'ordre d'arrivée le plus probable** des courses PMU. Les cotes du marché sont une **indication imparfaite** (elles intègrent une marge bookmaker et un biais public), pas une vérité. Le modèle doit donc viser à **faire mieux que les cotes**, pas à les recopier.

Le modèle en production actuel (`ranker_v5_hybrid`, entraîné par `training/pred_v5.ipynb`) échoue sur ce point : l'importance des features est écrasée par `participant_cote_directe` (gain ~896k contre ~190k pour la 2e feature, elle-même dérivée des cotes), l'early stopping s'arrête à l'itération 6, et le retrait des cotes (v3/v4) fait chuter le `winner_hit_rate` de 0.37 à 0.29. **Le modèle est un relecteur de cotes.** La refonte repart de zéro sur la couche modèle.

## 2. Objectifs, non-objectifs, anti-objectifs

**Objectifs**
- Un pipeline d'entraînement propre et reproductible (`training/train.py`) qui produit `ranker_v6`.
- Une **baseline « cotes seules »** et une métrique de succès = **delta NDCG (modèle − cotes)** sur un test temporel récent.
- Une **ablation** (modèle avec vs sans colonnes marché) pour chiffrer l'apport des features orthogonales.
- Des **features orthogonales aux cotes** (forme, adaptation distance/corde/discipline, musique) et des **features de déviation au marché**.
- Correction du **train-serve skew** du chantier 4 (fenêtres glissantes fausses à l'inférence).

**Non-objectifs**
- Pas de système de paris / ROI / bankroll.
- Pas d'inférence temps réel (< seconde) : le batch quotidien de l'API reste le mode.
- Pas de modification de l'extraction PMU (`services/service_pmu.py`) ni de l'orchestration des DAGs (hors câblage du run MLflow).
- Pas de changement du contrat de colonnes exposé à l'API au-delà de l'ajout des nouvelles features.

**Anti-objectifs (échec même si ça « marche »)**
- Un modèle dont le delta NDCG vs cotes est nul **sans explication** (c'est l'échec du v5).
- Toute fuite de données (train/serve skew, look-ahead sur `participant_ordre_arrivee`).
- Un modèle qui n'ajoute des features que pour décorer sans mesurer leur valeur marginale.

## 3. Contraintes

- Stack imposée : dbt-postgres, MLflow (HF Space), FastAPI, Airflow. On réutilise l'existant.
- **Algorithme : non contraint.** LGBMRanker est le **défaut** (bon outil, catégorielles natives, déjà en place), mais l'algo est un **composant interchangeable** évalué par le même harnais delta-NDCG. **Benchmark LGBM vs CatBoost vs Plackett-Luce/pairwise** sur le même test ; c'est le delta qui tranche, pas la préférence. LGBM reste le livrable par défaut si aucun autre ne bat significativement.
- `feature_store_horse_ranking_v3` est le **contrat** entre le feature store et l'API (`metadata/model_features.json`). Toute évolution des colonnes doit être répercutée dans le métadata exporté à l'entraînement.
- Dates au format ISO `YYYY-MM-DD` (param DAG, API, var dbt `current_date`).
- **Chantier 4 (fenêtres glissantes) :** explicitement rouvert par ce design, qui en fixe la portée (voir §5.1). Valider ce périmètre à l'approbation du doc.

## 4. Approches considérées

- **A. Ranker + mesure du delta** (socle) : LightGBM Ranker, évaluation = delta NDCG vs baseline cotes + ablation. *Retenue.*
- **B. Modélisation du résidu** (prédire l'écart cotes→réel) : plus de valeur potentielle mais plus risquée. *Optionnelle, après A+C si delta positif.*
- **C. Features « écart au marché »** : probabilités implicites (overround retiré) + déviations forme/marché, et correction du skew. *Retenue.*

**Choix : A + C**, B en bonus conditionnel.

## 5. Conception

### 5.1 Feature store — correction du skew (chantier 4)

**Faisabilité (vérifiée par relecture) :** `int_pmu__course`, `int_pmu__participant` et `fct_course_participant` sont des tables incrémentales **cumulatives** — le filtre `course_date = J` ne borne que les lignes *lues*, il ne purge pas l'historique déjà matérialisé. Les lignes J−L…J existent donc bien en amont à l'inférence. Le vrai problème est **en aval** : les lignes déjà présentes dans `feature_store_horse_ranking_v3` ont été calculées avec les fenêtres cassées ; un run incrémental ne ré-émet que J−L…J.

**Correctif (mon appel, à valider) :**
1. Le CTE source inclut une **fenêtre de lookback** `course_date BETWEEN (J − L) AND J` (L ≈ 90 j, var dbt `feature_lookback_days`), et la sortie finale ne garde que `course_date = J`. Le lookback est **inconditionnel** (aussi en `--full-refresh`) : toutes les lignes sont bornées à L jours, **une seule définition** des fenêtres.
2. Les compteurs « carrière » `unbounded preceding` (`horse_prev_races_calc`, `horse_best_finish_before`, `driver_prev_rides_calc`, `trainer_prev_runners_calc`) sont **abandonnés** (remplacés par des équivalents bornés à L ou retirés) — ils portent un faible gain d'importance et créeraient un second skew si on gardait `unbounded preceding` en full-refresh.
3. **Full-refresh unique obligatoire avant l'entraînement** (DAG `full_refresh` existant ou `dbt run --full-refresh` manuel) + contrôle de complétude. Sans lui, l'entraînement lirait un historique faux à ~99 %. Coût/downtime à valider (décision opérationnelle, voir §7).
- Alternative écartée : supprimer les fenêtres (perd le signal forme).

### 5.2 Nouvelles features (C)

- **Probabilités implicites du marché** : à partir de `participant_cote_directe`/`cote_reference`, retirer l'overround (normalisation par somme des inverses de cotes dans la course) → `market_implied_prob`.
- **Déviations** : `form_rank − market_rank` (rang de forme récente vs rang implicite), `delta_implied_prob_vs_winrate`, etc.
- **Features orthogonales renforcées** : adaptation distance/corde/discipline (déjà esquissées via `delta_distance`, `same_discipline_as_last`), musique (déjà présente), forme récente corrigée.
- Répercuter ces colonnes dans le SELECT final du feature store **et** dans `metadata/model_features.json`.
- **Contrat dbt** : `_feature_store_horse_ranking_v3.yml` est `enforced: true` avec liste explicite de colonnes + types + clé primaire. Toute nouvelle colonne doit y être déclarée (nom + type), sinon `dbt run` échoue. `feature_store_horse_ranking_v1.sql` est **déprécié** (hors périmètre de synchronisation).
- **Courses sans cotes** : modèle **et** baseline restreints aux courses à cotes complètes sur le jeu de test (à 03:00 les cotes du jour ne sont pas toujours publiées). La population du delta est donc « courses à cotes complètes » — documenté comme tel.

### 5.3 Entraînement — `training/train.py`

- Lecture du feature store, split **temporel récent** (train < 2025-01, valid 2025-01→2025-07, test ≥ 2025-07 ; dates à réactualiser vers 2026 à l'implémentation).
- **Algorithmes (benchmark, défaut = LGBM)** : `LGBMRanker` (défaut ; paramètres initiaux repris du v5 mais **sans** `n_estimators` surdimensionné ; early stopping conservé), **CatBoost** (catégorielles forte cardinalité) et **Plackett-Luce/pairwise** (modèle d'ordre). Tous évalués par le **même** harnais (baseline cotes + delta NDCG + ablation). Le runnable prend l'algo en paramètre ; LGBM est le repli par défaut.
- **Baseline cotes** : `ndcg` en prenant `market_implied_prob` (ou la cote) comme score de référence, sur le même test.
- **Métriques** : `winner_hit_rate`, `top3_precision`, `ndcg@{1,3,5}` **pour modèle ET baseline**, + `delta_ndcg@k`. Le delta est le critère de succès.
- **Ablation** : un 2e fit **sans toutes les features dérivées du marché** (cotes brutes + `market_implied_prob` + déviations `form_rank − market_rank`, `delta_implied_prob_vs_winrate`…), même test, pour l'apport marginal du sport/musique. Retirer une partie seulement des features marché fausserait la preuve centrale.
- **Parité train/serve** : après entraînement, scorer une journée J via l'API en mode « shadow » et comparer aux prédictions hors-ligne (contrôle du skew résiduel).
- Export MLflow : métriques (modèle + baseline + delta + ablation), artefacts (prédictions, importance, métriques), `metadata/model_features.json`, signature + input_example.
- Nettoyer le bug `pred.py` (`DB_URL` non défini) en supprimant le script au profit de `train.py`.

### 5.4 Inférence — câblage

- v6 est loggé sous le nom d'artefact **`ranker_v6`** ; `api/app.py` et `training/pred_inf.py` sont mis à jour (`runs:/{RUN_ID}/ranker_v6`). La logique de cast des colonnes reste inchangée (le contrat `feature_cols`/`categorical_cols` demeure la source de vérité).
- `participant_num_pmu` : passer en **catégoriel** (numéro arbitraire, pas d'ordinalité) ou le retirer — à trancher à l'implémentation selon son gain d'importance.
- Mise à jour du `RUN_ID` dans le HF Space : voir §7 (propriété à confirmer).

## 6. Décisions prises par le builder (corrigeables)

- Lookback inconditionnel, compteurs carrière abandonnés (§5.1).
- Full-refresh obligatoire avant entraînement (§5.1).
- Ablation = retrait de **toutes** les features marché (§5.3).
- Test restreint aux courses à cotes complètes (§5.2).
- Artefact `ranker_v6`, v1 déprécié, contrat yml mis à jour (§5.2/§5.4).
- Vérification de parité shadow ajoutée (§5.3).

## 7. Reste à trancher par l'utilisateur / à la charge du builder

**Tranché par l'utilisateur :**
- **Go/no-go : delta NDCG > 0 strict requis.** v6 n'est livré que s'il bat les cotes sur le test (delta > 0). Si delta ≤ 0, on **garde v5 en production** et on **ne lance pas** l'approche B. Ajouter une tâche de décision/gate + chemin de rollback (rester sur v5).
- **Déploiement : passation manuelle.** Le builder modifie le code (`api/app.py`, `pred_inf.py` → `ranker_v6`) et prépare le run MLflow ; l'utilisateur met à jour `RUN_ID` dans le HF Space. Prévoir une passation explicite avec critère d'acceptation (shadow + contrôle du delta).

**Laissé au builder :** valeur de L, réactualisation des dates de split (vers 2026), sort de `participant_num_pmu`, choix du job d'entraînement (script vs DAG), validation du coût/downtime du full-refresh.