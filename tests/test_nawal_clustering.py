# -*- coding: utf-8 -*-
"""Tests unitaires pour le module clustering K-Means de Nawal."""

import pytest

from src.nawal_config import get_nawal_spark_session
from src.nawal_clustering import run_kmeans_clustering
from src.nawal_data import generate_synthetic_brfss_df


@pytest.fixture(scope="module")
def spark():
    session = get_nawal_spark_session(
        app_name="HealthRisk_Test_NawalClustering",
        master="local[2]",
        driver_memory="2g",
        shuffle_partitions="2",
    )
    yield session
    session.stop()


def test_kmeans_clustering_end_to_end(spark):
    df = generate_synthetic_brfss_df(spark, n_rows=300, seed=7)
    meta = {
        "source_tag": "synthetic",
        "is_synthetic": True,
        "data_source_label": "Jeu synthétique unitaire (300 lignes)",
    }
    report = run_kmeans_clustering(
        df=df,
        source_meta=meta,
        k_values=[2, 3, 4],
        sample_viz_size=120,
        seed=7,
        save_report=False,
    )
    assert report["is_synthetic"] is True
    assert report["best_k"] in (2, 3, 4)
    assert -1.0 <= report["best_silhouette_score"] <= 1.0
    assert len(report["k_evaluations"]) == 3
    assert len(report["cluster_profiles"]) == report["best_k"]
    assert sum(p["count"] for p in report["cluster_profiles"]) == 300
    assert len(report["pca_2d"]["sample_points"]) > 0
    # Vérifie que les descriptions restent neutres (aucun diagnostic)
    for p in report["cluster_profiles"]:
        assert "diagnostic" not in p["label"].lower()
