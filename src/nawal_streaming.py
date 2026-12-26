# -*- coding: utf-8 -*-
"""
Module D (Nawal) — Simulation locale avec Spark Structured Streaming.

IMPORTANT :
  - Tous les événements générés sont 100 % SYNTHÉTIQUES (local JSON micro-batches).
  - Ce module NE représente PAS un véritable flux médical ni des mesures de patients.
  - Conforme à la répartition finale : Kafka n'est pas retenu ; on utilise une source
    fichier JSON locale surveillée par `spark.readStream`.

Fonctionnalités :
  - Génération d'événements synthétiques horodatés (`event_timestamp`)
  - Lecture en flux via `spark.readStream.format("json").schema(...)`
  - Watermark et fenêtre temporelle glissante (`window("event_timestamp", "30 seconds", "10 seconds")`)
  - Agrégations actualisées par fenêtre et par tranche d'âge via `foreachBatch`
  - Export JSON/CSV lisible directement par l'onglet **Structured Streaming** du dashboard
  - Mode borné (`num_batches`) pour démonstrations/tests reproductibles sans blocage infini
"""

import argparse
import csv
import json
import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.nawal_config import (
    DISCLAIMER_STREAMING,
    LABELS_AGEG5YR,
    NAWAL_STREAMING_CHECKPOINT_DIR,
    NAWAL_STREAMING_INPUT_DIR,
    NAWAL_STREAMING_REPORTS_DIR,
    STREAMING_AGE_CSV,
    STREAMING_EVENTS_CSV,
    STREAMING_METRICS_JSON,
    STREAMING_WINDOWS_CSV,
    ensure_nawal_directories,
    get_nawal_spark_session,
)

STREAM_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_timestamp", TimestampType(), False),
    StructField("is_synthetic", BooleanType(), False),
    StructField("age_code", IntegerType(), True),
    StructField("age_group", StringType(), True),
    StructField("sex", StringType(), True),
    StructField("state_code", IntegerType(), True),
    StructField("bmi", DoubleType(), True),
    StructField("smoker", IntegerType(), True),
    StructField("sedentary", IntegerType(), True),
    StructField("hypertension", IntegerType(), True),
    StructField("heavy_alcohol", IntegerType(), True),
    StructField("simulated_risk_score", IntegerType(), True),
])

STATE_CODES = [6, 48, 12, 36, 17, 42, 39, 13, 37, 26]


def generate_synthetic_event_batch(
    batch_index: int,
    events_per_batch: int = 35,
    base_time: Optional[datetime] = None,
    spread_seconds: int = 8,
    seed: Optional[int] = None,
) -> List[dict]:
    """
    Génère un micro-lot d'événements synthétiques horodatés (format JSON dict).
    Chaque enregistrement porte explicitement `is_synthetic=True`.
    """
    rng = np.random.default_rng(seed if seed is not None else (1000 + batch_index))
    ts_base = base_time or datetime.now(timezone.utc)
    events: List[dict] = []

    for i in range(events_per_batch):
        offset_sec = float(rng.uniform(0.0, max(0.5, float(spread_seconds))))
        ev_time = ts_base + timedelta(seconds=offset_sec)
        age_code = int(rng.choice(list(LABELS_AGEG5YR.keys())))
        age_group = LABELS_AGEG5YR[age_code]
        sex = str(rng.choice(["Homme", "Femme"]))
        state_code = int(rng.choice(STATE_CODES))

        bmi = round(float(np.clip(rng.normal(27.0 + 0.35 * age_code, 4.8), 16.0, 52.0)), 2)
        smoker = int(rng.random() < 0.17)
        sedentary = int(rng.random() < (0.18 + 0.02 * age_code))
        hypertension = int(rng.random() < (0.12 + 0.04 * age_code + (0.12 if bmi >= 30 else 0.0)))
        heavy_alcohol = int(rng.random() < 0.08)
        obese = int(bmi >= 30.0)

        # Score cumulé purement indicatif (0-5), NON médical
        risk_score = int(smoker + sedentary + hypertension + heavy_alcohol + obese)

        events.append(
            {
                "event_id": f"SYNTH-B{batch_index:03d}-{i:04d}",
                "event_timestamp": ev_time.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                "is_synthetic": True,
                "age_code": age_code,
                "age_group": age_group,
                "sex": sex,
                "state_code": state_code,
                "bmi": bmi,
                "smoker": smoker,
                "sedentary": sedentary,
                "hypertension": hypertension,
                "heavy_alcohol": heavy_alcohol,
                "simulated_risk_score": risk_score,
            }
        )
    return events


def write_batch_json(events: List[dict], input_dir: Path, batch_index: int) -> Path:
    """Écrit un fichier JSON Lines atomiquement dans le répertoire surveillé."""
    input_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = input_dir / f".batch_{batch_index:04d}.tmp"
    final_path = input_dir / f"batch_{batch_index:04d}.json"
    with tmp_path.open("w", encoding="utf-8") as f:
        for ev in events:
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
    tmp_path.replace(final_path)
    return final_path


def _clean_directory(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path, ignore_errors=True)
    path.mkdir(parents=True, exist_ok=True)


def run_streaming_simulation(
    spark: Optional[SparkSession] = None,
    num_batches: int = 5,
    events_per_batch: int = 40,
    batch_interval_seconds: float = 0.8,
    window_duration: str = "30 seconds",
    slide_duration: str = "10 seconds",
    input_dir: Path = NAWAL_STREAMING_INPUT_DIR,
    checkpoint_dir: Path = NAWAL_STREAMING_CHECKPOINT_DIR,
    output_dir: Path = NAWAL_STREAMING_REPORTS_DIR,
    reset_state: bool = True,
    seed: int = 42,
) -> dict:
    """
    Exécute une simulation bornée Spark Structured Streaming :
      1. Génère `num_batches` fichiers JSON d'événements synthétiques horodatés.
      2. Traite le flux avec `readStream` + `withWatermark` + fenêtre glissante.
      3. Agrège les indicateurs en micro-batch et les sauvegarde pour Streamlit.
    """
    ensure_nawal_directories()
    output_dir.mkdir(parents=True, exist_ok=True)
    if reset_state:
        _clean_directory(input_dir)
        _clean_directory(checkpoint_dir)
    else:
        input_dir.mkdir(parents=True, exist_ok=True)
        checkpoint_dir.mkdir(parents=True, exist_ok=True)

    owns_spark = spark is None
    spark = spark or get_nawal_spark_session(
        app_name="HealthRisk_Nawal_Streaming",
        master="local[2]",
        driver_memory="2g",
        shuffle_partitions="2",
    )

    t0 = time.perf_counter()
    all_window_rows: List[dict] = []
    all_age_rows: List[dict] = []
    recent_events: List[dict] = []
    batch_history: List[dict] = []

    try:
        # Génération progressive (avant/pendant le flux) avec horodatages espacés de 10 s
        base_start = datetime.now(timezone.utc) - timedelta(seconds=num_batches * 10)
        for b in range(num_batches):
            batch_ts = base_start + timedelta(seconds=b * 10)
            events = generate_synthetic_event_batch(
                batch_index=b,
                events_per_batch=events_per_batch,
                base_time=batch_ts,
                spread_seconds=9,
                seed=seed + b,
            )
            write_batch_json(events, input_dir, b)
            recent_events.extend(events[-10:])

        # Lecture en flux structuré depuis le répertoire local JSON
        raw_stream = (
            spark.readStream
            .format("json")
            .schema(STREAM_EVENT_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .load(str(input_dir))
        )

        # Ajout de watermark + agrégations sur fenêtres temporelles glissantes
        windowed_stream = (
            raw_stream
            .withWatermark("event_timestamp", "60 seconds")
            .groupBy(F.window(F.col("event_timestamp"), window_duration, slide_duration))
            .agg(
                F.count("*").alias("event_count"),
                F.round(F.avg("bmi"), 2).alias("avg_bmi"),
                F.round(F.avg("smoker") * 100.0, 2).alias("pct_smoker"),
                F.round(F.avg("sedentary") * 100.0, 2).alias("pct_sedentary"),
                F.round(F.avg("hypertension") * 100.0, 2).alias("pct_hypertension"),
                F.round(F.avg("heavy_alcohol") * 100.0, 2).alias("pct_heavy_alcohol"),
                F.round(F.avg("simulated_risk_score"), 2).alias("avg_risk_score"),
                F.round(F.avg(F.when(F.col("simulated_risk_score") >= 3, 1.0).otherwise(0.0)) * 100.0, 2).alias("pct_high_risk_sim"),
            )
        )

        # Callback foreachBatch collectant les états actualisés
        def process_window_batch(batch_df: DataFrame, batch_id: int) -> None:
            rows = batch_df.orderBy(F.col("window.start")).collect()
            if not rows:
                return
            nonlocal all_window_rows
            snapshot = []
            for r in rows:
                snapshot.append(
                    {
                        "batch_id": int(batch_id),
                        "window_start": r["window"]["start"].isoformat(),
                        "window_end": r["window"]["end"].isoformat(),
                        "event_count": int(r["event_count"]),
                        "avg_bmi": float(r["avg_bmi"] or 0.0),
                        "pct_smoker": float(r["pct_smoker"] or 0.0),
                        "pct_sedentary": float(r["pct_sedentary"] or 0.0),
                        "pct_hypertension": float(r["pct_hypertension"] or 0.0),
                        "pct_heavy_alcohol": float(r["pct_heavy_alcohol"] or 0.0),
                        "avg_risk_score": float(r["avg_risk_score"] or 0.0),
                        "pct_high_risk_sim": float(r["pct_high_risk_sim"] or 0.0),
                    }
                )
            all_window_rows = snapshot
            batch_history.append(
                {
                    "batch_id": int(batch_id),
                    "active_windows": len(snapshot),
                    "processed_at_utc": datetime.now(timezone.utc).isoformat(),
                }
            )

        query = (
            windowed_stream.writeStream
            .outputMode("complete")
            .foreachBatch(process_window_batch)
            .option("checkpointLocation", str(checkpoint_dir))
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination(timeout=120)

        # Petit délai optionnel pour l'effet pédagogique si demandé en CLI
        if batch_interval_seconds > 0 and num_batches > 1:
            time.sleep(min(batch_interval_seconds, 1.0))

        # Agrégation complémentaire par tranche d'âge sur l'ensemble du flux ingéré
        static_ingested = spark.read.schema(STREAM_EVENT_SCHEMA).json(str(input_dir))
        total_events = int(static_ingested.count())
        global_row = static_ingested.agg(
            F.round(F.avg("bmi"), 2).alias("avg_bmi"),
            F.round(F.avg("smoker") * 100.0, 2).alias("pct_smoker"),
            F.round(F.avg("sedentary") * 100.0, 2).alias("pct_sedentary"),
            F.round(F.avg("hypertension") * 100.0, 2).alias("pct_hypertension"),
            F.round(F.avg("heavy_alcohol") * 100.0, 2).alias("pct_heavy_alcohol"),
            F.round(F.avg("simulated_risk_score"), 2).alias("avg_risk_score"),
            F.round(F.avg(F.when(F.col("simulated_risk_score") >= 3, 1.0).otherwise(0.0)) * 100.0, 2).alias("pct_high_risk_sim"),
        ).collect()[0].asDict()

        age_rows = (
            static_ingested.groupBy("age_code", "age_group")
            .agg(
                F.count("*").alias("event_count"),
                F.round(F.avg("bmi"), 2).alias("avg_bmi"),
                F.round(F.avg("simulated_risk_score"), 2).alias("avg_risk_score"),
                F.round(F.avg("hypertension") * 100.0, 2).alias("pct_hypertension"),
                F.round(F.avg("sedentary") * 100.0, 2).alias("pct_sedentary"),
            )
            .orderBy("age_code")
            .collect()
        )
        all_age_rows = [
            {
                "age_code": int(r["age_code"]),
                "age_group": str(r["age_group"]),
                "event_count": int(r["event_count"]),
                "avg_bmi": float(r["avg_bmi"] or 0.0),
                "avg_risk_score": float(r["avg_risk_score"] or 0.0),
                "pct_hypertension": float(r["pct_hypertension"] or 0.0),
                "pct_sedentary": float(r["pct_sedentary"] or 0.0),
            }
            for r in age_rows
        ]

        elapsed = round(time.perf_counter() - t0, 2)

        # Sauvegarde des CSV pour Plotly
        win_csv = output_dir / STREAMING_WINDOWS_CSV.name
        if all_window_rows:
            with win_csv.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=list(all_window_rows[0].keys()))
                writer.writeheader()
                writer.writerows(all_window_rows)

        age_csv = output_dir / STREAMING_AGE_CSV.name
        if all_age_rows:
            with age_csv.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=list(all_age_rows[0].keys()))
                writer.writeheader()
                writer.writerows(all_age_rows)

        ev_csv = output_dir / STREAMING_EVENTS_CSV.name
        if recent_events:
            with ev_csv.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=list(recent_events[0].keys()))
                writer.writeheader()
                writer.writerows(recent_events[-50:])

        summary = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "duration_seconds": elapsed,
            "engine": "Apache Spark Structured Streaming (JSON micro-batch local, sans Kafka)",
            "is_synthetic": True,
            "data_source_label": "Flux synthétique généré localement (simulation pédagogique)",
            "disclaimer": DISCLAIMER_STREAMING,
            "parameters": {
                "num_batches": num_batches,
                "events_per_batch": events_per_batch,
                "window_duration": window_duration,
                "slide_duration": slide_duration,
                "trigger": "availableNow=True",
            },
            "kpis": {
                "total_events_processed": total_events,
                "num_micro_batches_recorded": len(batch_history),
                "num_sliding_windows": len(all_window_rows),
                "avg_bmi": float(global_row["avg_bmi"] or 0.0),
                "pct_smoker": float(global_row["pct_smoker"] or 0.0),
                "pct_sedentary": float(global_row["pct_sedentary"] or 0.0),
                "pct_hypertension": float(global_row["pct_hypertension"] or 0.0),
                "pct_heavy_alcohol": float(global_row["pct_heavy_alcohol"] or 0.0),
                "avg_risk_score": float(global_row["avg_risk_score"] or 0.0),
                "pct_high_risk_sim": float(global_row["pct_high_risk_sim"] or 0.0),
            },
            "batch_history": batch_history,
            "windows_csv": str(win_csv),
            "age_csv": str(age_csv),
            "events_csv": str(ev_csv),
        }
        metrics_json = output_dir / STREAMING_METRICS_JSON.name
        metrics_json.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
        summary["metrics_json"] = str(metrics_json)
        return summary
    finally:
        if owns_spark:
            spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulation Spark Structured Streaming — Partie Nawal")
    parser.add_argument("--batches", type=int, default=5)
    parser.add_argument("--events-per-batch", type=int, default=40)
    parser.add_argument("--window", type=str, default="30 seconds")
    parser.add_argument("--slide", type=str, default="10 seconds")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    print("[INFO] Lancement de la simulation Spark Structured Streaming (ÉVÉNEMENTS SYNTHÉTIQUES)...")
    res = run_streaming_simulation(
        num_batches=args.batches,
        events_per_batch=args.events_per_batch,
        window_duration=args.window,
        slide_duration=args.slide,
        seed=args.seed,
    )
    print(
        f"[OK] Flux synthétique traité en {res['duration_seconds']:.2f} s | "
        f"Événements={res['kpis']['total_events_processed']} | "
        f"Fenêtres glissantes={res['kpis']['num_sliding_windows']}"
    )
    print(f"     Résultats : {res.get('metrics_json')}")


if __name__ == "__main__":
    main()
