# -*- coding: utf-8 -*-
"""Tests unitaires pour le pont d'export GraphX de Nawal."""

import csv

import pytest

from src.nawal_config import get_nawal_spark_session
from src.nawal_data import generate_synthetic_brfss_df
from src.nawal_graphx_export import export_graphx_inputs


@pytest.fixture(scope="module")
def spark():
    session = get_nawal_spark_session(
        app_name="HealthRisk_Test_NawalGraphX",
        master="local[2]",
        driver_memory="2g",
        shuffle_partitions="2",
    )
    yield session
    session.stop()


def test_graphx_export_creates_valid_csvs(spark, tmp_path):
    df = generate_synthetic_brfss_df(spark, n_rows=250, seed=11)
    meta = {
        "source_tag": "synthetic",
        "is_synthetic": True,
        "data_source_label": "Jeu synthétique unitaire (250 lignes)",
    }
    res = export_graphx_inputs(
        df=df,
        source_meta=meta,
        min_cooccurrence=3,
        min_lift=1.0,
        output_dir=tmp_path,
    )
    assert res["num_vertices"] >= 5
    assert res["num_edges"] >= 1
    assert (tmp_path / "vertices.csv").exists()
    assert (tmp_path / "edges.csv").exists()
    assert (tmp_path / "graphx_input_meta.json").exists()

    with (tmp_path / "vertices.csv").open(encoding="utf-8") as f:
        v_rows = list(csv.DictReader(f))
    assert len(v_rows) == res["num_vertices"]
    valid_ids = {int(r["vertex_id"]) for r in v_rows}

    with (tmp_path / "edges.csv").open(encoding="utf-8") as f:
        e_rows = list(csv.DictReader(f))
    assert len(e_rows) == res["num_edges"]
    for er in e_rows:
        assert int(er["src_id"]) in valid_ids
        assert int(er["dst_id"]) in valid_ids
        assert float(er["lift"]) >= 1.0
