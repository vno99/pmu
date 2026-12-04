"""Vérifie que l'inférence charge l'artefact MLflow ``ranker_v6``.

Test hermétique : on inspecte le code source des deux points de chargement
(``api/app.py`` et ``training/pred_inf.py``) sans importer MLflow ni contacter
un serveur. On vérifie la présence de ``ranker_v6`` et l'absence de l'ancien
nom ``ranker_v5_hybrid``.
"""

from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
API_APP = PROJECT_ROOT / "api" / "app.py"
PRED_INF = PROJECT_ROOT / "training" / "pred_inf.py"

SOURCES = [API_APP, PRED_INF]


@pytest.mark.parametrize("source_path", SOURCES, ids=lambda p: p.name)
def test_loads_ranker_v6(source_path):
    source = source_path.read_text(encoding="utf-8")
    assert "ranker_v6" in source, f"{source_path} ne charge pas ranker_v6"
    assert "runs:/" in source, f"{source_path} n'utilise pas d'URI runs:/"


@pytest.mark.parametrize("source_path", SOURCES, ids=lambda p: p.name)
def test_no_legacy_ranker_v5_hybrid(source_path):
    source = source_path.read_text(encoding="utf-8")
    assert "ranker_v5_hybrid" not in source, (
        f"{source_path} référence encore l'ancien artefact ranker_v5_hybrid"
    )


def test_obsolete_pred_script_removed():
    assert not (PROJECT_ROOT / "training" / "pred.py").exists(), (
        "training/pred.py doit être supprimé (bug DB_URL non défini)"
    )