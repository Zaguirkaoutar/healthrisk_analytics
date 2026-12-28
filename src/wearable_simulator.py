# -*- coding: utf-8 -*-
"""
Simulateur temps réel "Montre connectée" — Données 100 % SYNTHÉTIQUES (Hajar).

Chaque seconde (configurable), génère un événement JSON par participant fictif
(3 à 5 participants) dans `data/streaming/wearable_input/` en réutilisant
`write_batch_json()` et `_clean_directory()` de `src/streaming_pipeline.py`.

Champs écrits :
  - event_id
  - event_timestamp (ISO 8601 UTC)
  - is_synthetic (toujours True)
  - participant_id / participant_label
  - heart_rate_bpm (fréquence cardiaque réaliste + pics occasionnels)
  - spo2_pct (saturation SpO2 réaliste + baisses occasionnelles)
  - steps (compteur cumulatif de pas)
  - activity ("repos", "marche", "course")

IMPORTANT : Ces données sont artificielles et pédagogiques.
Elles NE représentent PAS des mesures réelles de patients ni un diagnostic médical.
"""

import argparse
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np

from src.advanced_config import (
    DISCLAIMER_WEARABLE,
    ADV_WEARABLE_INPUT_DIR,
    ensure_advanced_directories,
)
from src.streaming_pipeline import _clean_directory, write_batch_json

PARTICIPANT_PROFILES: List[Dict[str, object]] = [
    {"id": "SIM-P01", "label": "Participant 1 (fictif)", "base_hr": 68.0, "base_spo2": 98.2, "activity": "repos"},
    {"id": "SIM-P02", "label": "Participant 2 (fictif)", "base_hr": 92.0, "base_spo2": 97.6, "activity": "marche"},
    {"id": "SIM-P03", "label": "Participant 3 (fictif)", "base_hr": 112.0, "base_spo2": 97.1, "activity": "course"},
    {"id": "SIM-P04", "label": "Participant 4 (fictif)", "base_hr": 74.0, "base_spo2": 98.0, "activity": "marche"},
    {"id": "SIM-P05", "label": "Participant 5 (fictif)", "base_hr": 65.0, "base_spo2": 98.4, "activity": "repos"},
]

ACTIVITIES = ["repos", "marche", "course"]
ACTIVITY_HR_OFFSET = {"repos": 0.0, "marche": 22.0, "course": 46.0}
ACTIVITY_STEPS_PER_SEC = {"repos": (0, 1), "marche": (1, 3), "course": (2, 5)}


class WearableSimulatorState:
    """État synthétique interne des participants fictifs entre deux secondes."""

    def __init__(self, num_participants: int = 4, seed: int = 42) -> None:
        if not 3 <= num_participants <= 5:
            raise ValueError("num_participants doit être compris entre 3 et 5.")
        self.rng = np.random.default_rng(seed)
        self.participants: List[Dict[str, object]] = []
        for idx in range(num_participants):
            tpl = PARTICIPANT_PROFILES[idx]
            self.participants.append(
                {
                    "id": str(tpl["id"]),
                    "label": str(tpl["label"]),
                    "base_hr": float(tpl["base_hr"]),
                    "base_spo2": float(tpl["base_spo2"]),
                    "activity": str(tpl["activity"]),
                    "steps": int(self.rng.integers(250, 2500)),
                    "spike_ticks_left": 0,
                    "spike_type": None,
                }
            )

    def next_tick(self, tick_index: int, event_time: Optional[datetime] = None) -> List[dict]:
        """Génère un événement synthétique par participant pour la seconde courante."""
        ts = event_time or datetime.now(timezone.utc)
        ts_str = ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        events: List[dict] = []

        for p in self.participants:
            # Changement d'activité occasionnel
            if self.rng.random() < 0.06:
                p["activity"] = str(self.rng.choice(ACTIVITIES, p=[0.45, 0.35, 0.20]))

            activity = str(p["activity"])
            step_lo, step_hi = ACTIVITY_STEPS_PER_SEC[activity]
            p["steps"] = int(p["steps"]) + int(self.rng.integers(step_lo, step_hi))

            # Déclenchement occasionnel d'un pic cardiaque ou d'une baisse de SpO2
            if int(p["spike_ticks_left"]) <= 0 and self.rng.random() < 0.09:
                p["spike_type"] = str(self.rng.choice(["hr_high", "spo2_low", "hr_low"], p=[0.60, 0.30, 0.10]))
                p["spike_ticks_left"] = int(self.rng.integers(3, 6))

            hr = float(p["base_hr"]) + ACTIVITY_HR_OFFSET[activity] + float(self.rng.normal(0.0, 3.2))
            spo2 = float(p["base_spo2"]) + float(self.rng.normal(0.0, 0.35))

            if int(p["spike_ticks_left"]) > 0:
                spike_type = p["spike_type"]
                if spike_type == "hr_high":
                    hr = float(self.rng.uniform(128.0, 158.0))
                elif spike_type == "hr_low":
                    hr = float(self.rng.uniform(43.0, 48.0))
                elif spike_type == "spo2_low":
                    spo2 = float(self.rng.uniform(89.5, 93.2))
                p["spike_ticks_left"] = int(p["spike_ticks_left"]) - 1
                if int(p["spike_ticks_left"]) == 0:
                    p["spike_type"] = None

            hr = round(float(np.clip(hr, 40.0, 185.0)), 1)
            spo2 = round(float(np.clip(spo2, 85.0, 100.0)), 1)

            events.append(
                {
                    "event_id": f"WEAR-T{tick_index:05d}-{p['id']}",
                    "event_timestamp": ts_str,
                    "is_synthetic": True,
                    "participant_id": str(p["id"]),
                    "participant_label": str(p["label"]),
                    "heart_rate_bpm": hr,
                    "spo2_pct": spo2,
                    "steps": int(p["steps"]),
                    "activity": activity,
                }
            )
        return events


def run_wearable_simulator(
    num_participants: int = 4,
    interval_seconds: float = 1.0,
    max_ticks: Optional[int] = None,
    input_dir: Path = ADV_WEARABLE_INPUT_DIR,
    reset_input: bool = True,
    seed: int = 42,
) -> int:
    """
    Boucle de génération d'événements synthétiques "montre connectée".
    Utilise `write_batch_json()` de `src/streaming_pipeline.py`.
    """
    ensure_advanced_directories()
    if reset_input:
        _clean_directory(input_dir)
    else:
        input_dir.mkdir(parents=True, exist_ok=True)

    state = WearableSimulatorState(num_participants=num_participants, seed=seed)
    tick = 0
    total_events = 0

    print(f"[INFO] {DISCLAIMER_WEARABLE}")
    print(
        f"[INFO] Simulateur actif : {num_participants} participants fictifs | "
        f"intervalle={interval_seconds:.1f} s | dossier={input_dir}"
    )
    if max_ticks is None:
        print("[INFO] Arrêter avec Ctrl+C.")

    try:
        while max_ticks is None or tick < max_ticks:
            events = state.next_tick(tick)
            write_batch_json(events, input_dir, tick)
            total_events += len(events)

            peaks = [
                f"{e['participant_id']} FC={e['heart_rate_bpm']} SpO2={e['spo2_pct']}"
                for e in events
                if e["heart_rate_bpm"] > 120 or e["heart_rate_bpm"] < 50 or e["spo2_pct"] < 94
            ]
            peak_txt = (" | pics: " + ", ".join(peaks)) if peaks else ""
            print(f"[tick {tick:04d}] +{len(events)} événements synthétiques écrits (total={total_events}){peak_txt}")

            tick += 1
            if (max_ticks is None or tick < max_ticks) and interval_seconds > 0:
                time.sleep(interval_seconds)
    except KeyboardInterrupt:
        print(f"\n[INFO] Simulateur arrêté proprement ({total_events} événements générés).")

    return total_events


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Simulateur synthétique temps réel 'Montre connectée' (Hajar)"
    )
    parser.add_argument("--participants", type=int, default=4, choices=[3, 4, 5])
    parser.add_argument("--interval", type=float, default=1.0, help="Intervalle en secondes entre deux ticks")
    parser.add_argument("--max-ticks", type=int, default=None, help="Nombre max de secondes (None = continu)")
    parser.add_argument("--keep-existing", action="store_true", help="Ne pas vider le dossier d'entrée au démarrage")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    run_wearable_simulator(
        num_participants=args.participants,
        interval_seconds=args.interval,
        max_ticks=args.max_ticks,
        reset_input=not args.keep_existing,
        seed=args.seed,
    )


if __name__ == "__main__":
    main()
