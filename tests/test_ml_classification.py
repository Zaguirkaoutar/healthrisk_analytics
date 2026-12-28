# -*- coding: utf-8 -*-
"""Tests unitaires pour le module MLlib classification de Nawal."""

import pytest

from src.advanced_config import LEAKAGE_EXCLUSIONS, get_spark_session_adv
from src.advanced_data import generate_synthetic_brfss_df
from src.ml_classification import run_ml_classification, select_ml_features


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session_adv(
        app_name="HealthRisk_Test_ML",
        master="local[2]",
        driver_memory="2g",
        shuffle_partitions="2",
    )
    yield session
    session.stop()


def test_select_ml_features_prevents_leakage(spark):
    df = generate_synthetic_brfss_df(spark, n_rows=60, seed=1)
    for target, forbidden in LEAKAGE_EXCLUSIONS.items():
        num_f, cat_f, excluded = select_ml_features(df.columns, target_col=target)
        assert num_f or cat_f
        selected_all = set(num_f) | set(cat_f)
        # Aucune colonne de fuite ne doit jamais se retrouver dans les features
        assert selected_all.isdisjoint(forbidden), f"Fuite détectée pour {target}: {selected_all & forbidden}"
        assert target in excluded


def test_ml_pipeline_end_to_end_synthetic(spark):
    df = generate_synthetic_brfss_df(spark, n_rows=350, seed=42)
    meta = {
        "source_tag": "synthetic",
        "is_synthetic": True,
        "data_source_label": "Jeu synthétique unitaire (350 lignes)",
    }
    report = run_ml_classification(
        df=df,
        source_meta=meta,
        target_col="DIABETES_BIN",
        rf_num_trees=15,
        rf_max_depth=5,
        lr_max_iter=20,
        save_report=False,
    )
    assert report["is_synthetic"] is True
    assert "DIABETE4" in report["features"]["excluded_leakage_columns"]
    assert "CHRONIC_COUNT" in report["features"]["excluded_leakage_columns"]
    assert "MULTI_MORBIDITY" in report["features"]["excluded_leakage_columns"]

    for key in ("logistic_regression", "random_forest"):
        m_obj = report["models"][key]
        metrics = m_obj["metrics"]
        for name in ("accuracy", "precision_pos", "recall_pos", "f1_pos", "roc_auc"):
            assert 0.0 <= metrics[name] <= 1.0
        cm = m_obj["confusion_matrix"]
        assert cm["tn"] + cm["fp"] + cm["fn"] + cm["tp"] == report["split"]["test_rows"]
        assert len(m_obj["top_features"]) > 0
