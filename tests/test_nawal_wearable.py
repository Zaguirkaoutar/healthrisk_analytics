# -*- coding: utf-8 -*-
"""Tests unitaires et d'intégration pour la démo temps réel 'Montre connectée'."""

import json
from datetime import datetime, timedelta, timezone

import pytest

from src.nawal_config import get_nawal_spark_session
from src.nawal_streaming import run_wearable_streaming_consumer, write_batch_json
from src.nawal_wearable_simulator import WearableSimulatorState, run_wearable_simulator


@pytest.fixture(scope="module")
def spark():
    session = get_nawal_spark_session(
        app_name="HealthRisk_Test_Wearable",
        master="local[2]",
        driver_memory="1g",
        shuffle_partitions="2",
    )
    yield session
    session.stop()


def test_wearable_simulator_schema_and_monotonic_steps(tmp_path):
    state = WearableSimulatorState(num_participants=4, seed=7)
    prev_steps = {}
    base_ts = datetime.now(timezone.utc)
    seen_spike = False

    for t in range(40):
        events = state.next_tick(t, event_time=base_ts + timedelta(seconds=t))
        assert len(events) == 4
        for ev in events:
            assert ev["is_synthetic"] is True
            assert 40.0 <= ev["heart_rate_bpm"] <= 185.0
            assert 85.0 <= ev["spo2_pct"] <= 100.0
            assert ev["activity"] in {"repos", "marche", "course"}
            pid = ev["participant_id"]
            if pid in prev_steps:
                assert ev["steps"] >= prev_steps[pid]
            prev_steps[pid] = ev["steps"]
            if ev["heart_rate_bpm"] > 120 or ev["heart_rate_bpm"] < 50 or ev["spo2_pct"] < 94:
                seen_spike = True

    assert seen_spike, "Le simulateur doit générer au moins un pic/baisse pour tester les alertes."

    total = run_wearable_simulator(
        num_participants=3,
        interval_seconds=0.0,
        max_ticks=5,
        input_dir=tmp_path / "sim_in",
        reset_input=True,
        seed=1,
    )
    assert total == 15
    assert len(list((tmp_path / "sim_in").glob("batch_*.json"))) == 5


def test_wearable_streaming_consumer_windows_and_alerts(spark, tmp_path):
    in_dir = tmp_path / "input"
    ckpt_dir = tmp_path / "checkpoint"
    out_dir = tmp_path / "output"
    base_ts = datetime(2026, 12, 27, 10, 0, 0, tzinfo=timezone.utc)

    # 3 ticks avec un pic cardiaque fort et une SpO2 basse pour SIM-P02
    for t in range(3):
        ts_str = (base_ts + timedelta(seconds=t * 5)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        events = [
            {
                "event_id": f"T{t}-P01",
                "event_timestamp": ts_str,
                "is_synthetic": True,
                "participant_id": "SIM-P01",
                "participant_label": "Participant 1 (fictif)",
                "heart_rate_bpm": 72.0,
                "spo2_pct": 98.0,
                "steps": 100 + t * 2,
                "activity": "repos",
            },
            {
                "event_id": f"T{t}-P02",
                "event_timestamp": ts_str,
                "is_synthetic": True,
                "participant_id": "SIM-P02",
                "participant_label": "Participant 2 (fictif)",
                "heart_rate_bpm": 145.0,
                "spo2_pct": 91.5,
                "steps": 500 + t * 5,
                "activity": "course",
            },
            {
                "event_id": f"T{t}-P03",
                "event_timestamp": ts_str,
                "is_synthetic": True,
                "participant_id": "SIM-P03",
                "participant_label": "Participant 3 (fictif)",
                "heart_rate_bpm": 88.0,
                "spo2_pct": 97.5,
                "steps": 300 + t * 3,
                "activity": "marche",
            },
        ]
        write_batch_json(events, in_dir, t)

    summary = run_wearable_streaming_consumer(
        spark=spark,
        input_dir=in_dir,
        checkpoint_dir=ckpt_dir,
        output_dir=out_dir,
        window_duration="30 seconds",
        slide_duration="10 seconds",
        available_now=True,
        reset_checkpoint=True,
        timeout_seconds=120,
    )
    assert summary["is_synthetic"] is True
    assert "SYNTHÉTIQUES" in summary["disclaimer"].upper()
    assert summary["stats"]["active_participants"] == 3
    assert summary["stats"]["active_windows"] >= 3
    assert summary["stats"]["active_alerts"] >= 1

    alert_ids = {a["participant_id"] for a in summary["alerts"]}
    assert "SIM-P02" in alert_ids
    assert "SIM-P01" not in alert_ids

    assert (out_dir / "wearable_latest.json").exists()
    assert (out_dir / "wearable_windows.csv").exists()
    assert (out_dir / "wearable_history.csv").exists()

    loaded = json.loads((out_dir / "wearable_latest.json").read_text(encoding="utf-8"))
    assert loaded["is_synthetic"] is True
