# Checklist de passation — go/no-go et mise en production de ranker_v6

**Date :** 2026-12-03
**Statut :** à exécuter par l'utilisateur (passation manuelle, cf. design §7)
**Périmètre :** décision de livraison (gate go/no-go), contrôle de parité shadow, mise à jour du `RUN_ID` dans le HF Space.

Ce document matérialise la passation de la Task 7. Le builder fournit le code et
le run MLflow ; **l'utilisateur** met à jour le `RUN_ID` dans le HF Space et
prononce le go/no-go.

## Autorité de la décision

- **Go/no-go = delta NDCG > 0 STRICT** (design §5.3 / §7). v6 n'est livré que
  s'il bat la baseline « cotes seules » sur le test temporel récent. Un delta
  **nul** (échec du v5) ou **négatif** bloque la livraison.
- **Rollback :** si no-go, on **garde `ranker_v5_hybrid` en production** et on
  **ne lance pas** l'approche B (modélisation du résidu).
- La comparaison est stricte, pas `>=` : `go_no_go(benchmark_df, threshold=0.0)`
  renvoie `True` ssi `delta_ndcg_1` max `> 0.0`.

## Critère d'acceptation

La livraison n'est prononcée que si **les deux** conditions sont réunies :

1. **Delta > 0** — `go_no_go(benchmark_df) is True` sur le benchmark multi-algo
   (`training/train.py::run_benchmark`, colonne `delta_ndcg_1`).
2. **Shadow OK** — `compare_shadow(offline_df, api_df)` renvoie `corr ≈ 1.0` et
   `max_abs_diff ≈ 0` (pas de train/serve skew résiduel).

## Étapes

- [ ] **1. Entraînement + benchmark** — lancer `training/train.py` (ou le job
      d'entraînement retenu) ; vérifier que le feature store a été
      full-refreshé au préalable (design §5.1) et que le contrôle de complétude
      passe.
- [ ] **2. Gate go/no-go** — évaluer `go_no_go(benchmark_df)`.
      - `True` → continuer.
      - `False` → **STOP** : rester sur v5, ne pas mettre à jour le HF Space.
- [ ] **3. Export MLflow** — noter le `run_id` du run `ranker_v6` (artefact
      `ranker_v6`, métadata `metadata/model_features.json`).
- [ ] **4. Parité shadow** — scorer une journée J hors-ligne et via l'API en
      mode shadow, puis `compare_shadow(offline_df, api_df)`. Vérifier
      `corr ≈ 1.0` et `max_abs_diff ≈ 0`.
- [ ] **5. Mise à jour du `RUN_ID` (utilisateur)** — dans le HF Space
      (`jiro99-mlflow2.hf.space`), mettre à jour la variable d'environnement
      `RUN_ID` avec le `run_id` de l'étape 3, puis redémarrer le Space.
- [ ] **6. Vérification post-déploiement** — l'API charge bien `ranker_v6` au
      démarrage (lifespan) ; un `POST /predict` sur la journée test renvoie des
      prédictions cohérentes avec le shadow.

## Fichiers de référence

- `training/train.py` — `run_benchmark`, `export_mlflow`.
- `training/shadow_parity.py` — `go_no_go`, `compare_shadow`.
- `docs/superpowers/specs/2026-12-03-model-rebuild-design.md` §5.3 et §7.