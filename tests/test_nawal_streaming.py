# -*- coding: utf-8 -*-
"""Tests unitaires pour le module Structured Streaming (synthétique) de Nawal."""

import json

import pytest

from src.nawal_config import get_nawal_spark_session
from src.nawal_streaming import generate_synthetic_event_batch, run_streaming_simulation


@pytest.fixture(scope="module")
def spark():
    session = get_nawal_spark_session(
        app_name="HealthRisk_Test_NawalStreaming",
        master="local[2]",
        driver_memory="2g",
        shuffle_partitions="2",
    )
    yield session
    session.stop()


def test_generate_synthetic_batch_marks_synthetic():
    batch = generate_synthetic_event_batch(batch_index=0, events_per_batch=10, seed=5)
    assert len(batch) == 10
    for ev in batch:
        assert ev["is_synthetic"] is True
        assert "event_timestamp" in ev
        assert 0 <= ev["simulated_risk_score"] <= 5


def test_streaming_simulation_end_to_end(spark, tmp_path):
    in_dir = tmp_path / "input"
    ckpt_dir = tmp_path / "checkpoint"
    out_dir = tmp_path / "output"

    res = run_streaming_simulation(
        spark=spark,
        num_batches=3,
        events_per_batch=15,
        batch_interval_seconds=0.0,
        input_dir=in_dir,
        checkpoint_dir=ckpt_dir,
        output_dir=out_dir,
        reset_state=True,
        seed=99,
    )
    assert res["is_synthetic"] is True
    assert res["kpis"]["total_events_processed"] == 45
    assert res["kpis"]["num_sliding_windows"] >= 1
    assert (out_dir / "streaming_metrics.json").exists()
    assert (out_dir / "streaming_windows.csv").exists()
    assert (out_dir / "streaming_by_age.csv").exists()

    loaded = json.loads((out_dir / "streaming_metrics.json").read_text(encoding="utf-8"))
    assert loaded["is_synthetic"] is True
    assert "SYNTHÉTIQUE" in loaded["disclaimer"].upper()
