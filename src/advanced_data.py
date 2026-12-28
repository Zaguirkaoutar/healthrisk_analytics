# -*- coding: utf-8 -*-
"""
Interface de chargement des données — Modules avancés (Nawal & Hajar).

Permet de travailler IMMÉDIATEMENT sans attendre le fichier Parquet de Kaoutar,
tout en étant 100 % prêt à charger le vrai jeu `data/processed/brfss2023_clean.parquet`
dès qu'il sera généré :
  - source="brfss"     : charge exclusivement `brfss2023_clean.parquet` (erreur explicite si absent).
  - source="synthetic" : génère en mémoire un jeu de données synthétique provisoire
                         respectant exactement le schéma nettoyé BRFSS 2023.
  - source="auto"      : charge le vrai Parquet s'il existe, sinon bascule vers le jeu synthétique
                         en le signalant clairement dans les métadonnées (`is_synthetic=True`).

IMPORTANT : aucun faux fichier `brfss2023_clean.parquet` n'est jamais créé sur disque.
"""

from pathlib import Path
from typing import Dict, Optional, Tuple

import numpy as np
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, IntegerType, StructField, StructType

from src.advanced_config import BRFSS_CLEAN_PARQUET


SYNTHETIC_SCHEMA = StructType([
    StructField("SEQNO", IntegerType(), False),
    StructField("_STATE", IntegerType(), True),
    StructField("_AGEG5YR", IntegerType(), True),
    StructField("_SEX", IntegerType(), True),
    StructField("_IMPRACE", IntegerType(), True),
    StructField("_EDUCAG", IntegerType(), True),
    StructField("_INCOMG1", IntegerType(), True),
    StructField("MARITAL", IntegerType(), True),
    StructField("GENHLTH", IntegerType(), True),
    StructField("PHYSHLTH", IntegerType(), True),
    StructField("MENTHLTH", IntegerType(), True),
    StructField("POORHLTH", IntegerType(), True),
    StructField("BMI", DoubleType(), True),
    StructField("_BMI5CAT", IntegerType(), True),
    StructField("DRINKS_PER_WEEK", DoubleType(), True),
    StructField("_SMOKER3", IntegerType(), True),
    StructField("_TOTINDA", IntegerType(), True),
    StructField("_RFDRHV8", IntegerType(), True),
    StructField("_RFBING6", IntegerType(), True),
    StructField("_RFHYPE6", IntegerType(), True),
    StructField("_RFCHOL3", IntegerType(), True),
    StructField("CHECKUP1", IntegerType(), True),
    StructField("MEDCOST1", IntegerType(), True),
    # Maladies chroniques (code CDC : 1=Oui, 2=Non ; DIABETE4 : 1=Oui, 3=Non)
    StructField("DIABETE4", IntegerType(), True),
    StructField("CVDINFR4", IntegerType(), True),
    StructField("CVDCRHD4", IntegerType(), True),
    StructField("CVDSTRK3", IntegerType(), True),
    StructField("_MICHD", IntegerType(), True),
    StructField("ASTHMA3", IntegerType(), True),
    StructField("CHCSCNC1", IntegerType(), True),
    StructField("CHCOCNC1", IntegerType(), True),
    StructField("CHCCOPD3", IntegerType(), True),
    StructField("HAVARTH4", IntegerType(), True),
    StructField("ADDEPEV3", IntegerType(), True),
    StructField("CHCKDNY2", IntegerType(), True),
    # Variables dérivées produites par src/clean_data.py
    StructField("DIABETES_BIN", IntegerType(), True),
    StructField("CHD_MI_BIN", IntegerType(), True),
    StructField("CHRONIC_COUNT", IntegerType(), True),
    StructField("ANY_CHRONIC", IntegerType(), True),
    StructField("MULTI_MORBIDITY", IntegerType(), True),
])


def is_brfss_parquet_available(parquet_path: Path = BRFSS_CLEAN_PARQUET) -> bool:
    """Indique si le vrai fichier Parquet nettoyé par Kaoutar est disponible."""
    if not parquet_path.exists():
        return False
    if parquet_path.is_file():
        return parquet_path.stat().st_size > 0
    return any(parquet_path.glob("*.parquet"))


def _sigmoid(x: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(x, -30.0, 30.0)))


def _inject_missing_int(arr: np.ndarray, rate: float, rng: np.random.Generator):
    out = arr.astype(object)
    mask = rng.random(len(out)) < rate
    out[mask] = None
    return [int(v) if v is not None else None for v in out]


def _inject_missing_float(arr: np.ndarray, rate: float, rng: np.random.Generator):
    out = arr.astype(object)
    mask = rng.random(len(out)) < rate
    out[mask] = None
    return [round(float(v), 2) if v is not None else None for v in out]


def generate_synthetic_brfss_df(
    spark: SparkSession,
    n_rows: int = 3000,
    seed: int = 42,
) -> DataFrame:
    """
    Génère EN MÉMOIRE un jeu de données synthétique respectant le schéma exact
    de `data/processed/brfss2023_clean.parquet`.

    Les corrélations simulées sont purement pédagogiques (pour vérifier que les
    modèles MLlib, K-Means et GraphX fonctionnent de bout en bout) et incluent
    volontairement des valeurs manquantes (NULL) pour tester l'imputation Spark.
    """
    rng = np.random.default_rng(seed)

    # Profils latents afin que K-Means identifie des groupes réalistes et bien séparables
    cluster_id = rng.choice([0, 1, 2, 3], size=n_rows, p=[0.30, 0.28, 0.24, 0.18])

    age = np.where(
        cluster_id == 0, rng.integers(1, 5, n_rows),
        np.where(
            cluster_id == 1, rng.integers(4, 9, n_rows),
            np.where(cluster_id == 2, rng.integers(8, 14, n_rows), rng.integers(5, 13, n_rows)),
        ),
    )
    bmi = np.where(
        cluster_id == 0, rng.normal(23.0, 2.8, n_rows),
        np.where(
            cluster_id == 1, rng.normal(27.5, 3.8, n_rows),
            np.where(cluster_id == 2, rng.normal(31.5, 4.5, n_rows), rng.normal(29.8, 5.0, n_rows)),
        ),
    )
    bmi = np.clip(bmi, 15.0, 58.0)

    physhlth = np.where(
        cluster_id == 0, rng.poisson(1.2, n_rows),
        np.where(
            cluster_id == 1, rng.poisson(2.5, n_rows),
            np.where(cluster_id == 2, rng.poisson(8.5, n_rows), rng.poisson(14.5, n_rows)),
        ),
    )
    physhlth = np.clip(physhlth, 0, 30)

    menthlth = np.where(
        cluster_id == 0, rng.poisson(2.2, n_rows),
        np.where(
            cluster_id == 1, rng.poisson(3.0, n_rows),
            np.where(cluster_id == 2, rng.poisson(4.5, n_rows), rng.poisson(13.5, n_rows)),
        ),
    )
    menthlth = np.clip(menthlth, 0, 30)

    poorhlth = np.clip(np.round((physhlth + menthlth) * rng.uniform(0.15, 0.55, n_rows)), 0, 30).astype(int)

    drinks = np.where(
        cluster_id == 0, rng.exponential(2.5, n_rows),
        np.where(cluster_id == 1, rng.exponential(4.0, n_rows), rng.exponential(1.8, n_rows)),
    )
    drinks = np.clip(drinks, 0.0, 45.0)

    sex = rng.choice([1, 2], size=n_rows, p=[0.47, 0.53])
    race = rng.choice([1, 2, 3, 4, 5, 6], size=n_rows, p=[0.68, 0.09, 0.04, 0.02, 0.12, 0.05])
    educ = np.where(
        cluster_id == 0, rng.choice([2, 3, 4], n_rows, p=[0.18, 0.30, 0.52]),
        np.where(cluster_id == 2, rng.choice([1, 2, 3, 4], n_rows, p=[0.15, 0.32, 0.28, 0.25]),
                 rng.choice([1, 2, 3, 4], n_rows, p=[0.08, 0.25, 0.29, 0.38])),
    )
    income = np.clip(educ + rng.integers(0, 4, n_rows), 1, 7)
    marital = rng.choice([1, 2, 3, 4, 5, 6], size=n_rows, p=[0.50, 0.13, 0.10, 0.02, 0.20, 0.05])

    smoker = np.where(
        cluster_id == 3, rng.choice([1, 2, 3, 4], n_rows, p=[0.28, 0.12, 0.30, 0.30]),
        np.where(cluster_id == 0, rng.choice([1, 2, 3, 4], n_rows, p=[0.06, 0.05, 0.14, 0.75]),
                 rng.choice([1, 2, 3, 4], n_rows, p=[0.12, 0.06, 0.29, 0.53])),
    )
    totinda = np.where(
        cluster_id == 0, rng.choice([1, 2], n_rows, p=[0.88, 0.12]),
        np.where(cluster_id == 2, rng.choice([1, 2], n_rows, p=[0.52, 0.48]),
                 np.where(cluster_id == 3, rng.choice([1, 2], n_rows, p=[0.42, 0.58]),
                          rng.choice([1, 2], n_rows, p=[0.74, 0.26]))),
    )

    genhlth_score = (
        1.4
        + 0.10 * age
        + 0.05 * (bmi - 22.0)
        + 0.07 * physhlth
        + 0.03 * menthlth
        + 0.35 * (totinda == 2)
        + rng.normal(0.0, 0.55, n_rows)
    )
    genhlth = np.clip(np.round(genhlth_score), 1, 5).astype(int)

    rfdrhv8 = np.where(drinks >= 10.0, 2, 1)
    rfbing6 = np.where((drinks >= 7.0) | (rng.random(n_rows) < 0.08), 2, 1)

    p_hype = _sigmoid(-3.1 + 0.24 * age + 0.11 * (bmi - 25.0) + 0.40 * (totinda == 2))
    rfhype6 = np.where(rng.random(n_rows) < p_hype, 2, 1)

    p_chol = _sigmoid(-2.4 + 0.17 * age + 0.07 * (bmi - 25.0) + 0.65 * (rfhype6 == 2))
    rfchol3 = np.where(rng.random(n_rows) < p_chol, 2, 1)

    checkup1 = rng.choice([1, 2, 3, 4], size=n_rows, p=[0.75, 0.12, 0.07, 0.06])
    medcost1 = np.where(rng.random(n_rows) < _sigmoid(-2.5 + 0.35 * (income <= 2) + 0.45 * (cluster_id == 3)), 1, 2)

    bmi_cat = np.where(bmi < 18.5, 1, np.where(bmi < 25.0, 2, np.where(bmi < 30.0, 3, 4)))

    # Maladies chroniques simulées (avec associations statistiques plausibles pour le test)
    p_diab = _sigmoid(
        -5.0
        + 0.22 * age
        + 0.14 * (bmi - 24.0)
        + 0.95 * (rfhype6 == 2)
        + 0.45 * (rfchol3 == 2)
        + 0.45 * (genhlth >= 4)
        + 0.35 * (totinda == 2)
        + 0.03 * physhlth
        - 0.18 * (educ >= 4)
    )
    diabetes_bin = (rng.random(n_rows) < p_diab).astype(int)
    # 1=Diabète, 3=Non (avec ~2% pré-diabète=4 -> DIABETES_BIN NULL comme dans clean_data.py)
    diabete4 = np.where(diabetes_bin == 1, 1, 3)
    borderline_mask = (diabetes_bin == 0) & (rng.random(n_rows) < 0.025)
    diabete4 = np.where(borderline_mask, 4, diabete4)
    diabetes_bin_obj = np.where(borderline_mask, None, diabetes_bin)

    p_mi = _sigmoid(-5.2 + 0.25 * age + 0.70 * (rfhype6 == 2) + 0.65 * (smoker <= 2) + 0.55 * (diabetes_bin == 1))
    cvdinfr4 = np.where(rng.random(n_rows) < p_mi, 1, 2)

    p_chd = _sigmoid(-5.0 + 0.23 * age + 0.65 * (rfhype6 == 2) + 0.60 * (rfchol3 == 2) + 0.65 * (diabetes_bin == 1))
    cvdcrhd4 = np.where(rng.random(n_rows) < p_chd, 1, 2)

    michd = np.where((cvdinfr4 == 1) | (cvdcrhd4 == 1), 1, 2)
    chd_mi_bin = np.where(michd == 1, 1, 0)

    cvdstrk3 = np.where(rng.random(n_rows) < _sigmoid(-5.3 + 0.22 * age + 0.6 * (rfhype6 == 2) + 0.5 * (cvdcrhd4 == 1)), 1, 2)
    asthma3 = np.where(rng.random(n_rows) < _sigmoid(-2.1 + 0.35 * (smoker <= 2) + 0.35 * (bmi >= 30)), 1, 2)
    chcscnc1 = np.where(rng.random(n_rows) < _sigmoid(-4.5 + 0.24 * age + 0.4 * (race == 1)), 1, 2)
    chcocnc1 = np.where(rng.random(n_rows) < _sigmoid(-4.6 + 0.25 * age), 1, 2)
    chccopd3 = np.where(rng.random(n_rows) < _sigmoid(-4.4 + 0.16 * age + 1.25 * (smoker <= 2) + 0.45 * (asthma3 == 1)), 1, 2)
    havarth4 = np.where(rng.random(n_rows) < _sigmoid(-3.0 + 0.25 * age + 0.05 * (bmi - 24.0) + 0.30 * (sex == 2)), 1, 2)
    addepev3 = np.where(rng.random(n_rows) < _sigmoid(-2.3 + 0.11 * menthlth + 0.35 * (sex == 2) + 0.35 * (medcost1 == 1)), 1, 2)
    chckdny2 = np.where(rng.random(n_rows) < _sigmoid(-5.2 + 0.20 * age + 0.90 * (diabetes_bin == 1) + 0.65 * (rfhype6 == 2)), 1, 2)

    # Comptage maladies chroniques cohérent avec src/clean_data.py
    chronic_count = (
        np.where(diabete4 == 1, 1, 0)
        + np.where(cvdinfr4 == 1, 1, 0)
        + np.where(cvdcrhd4 == 1, 1, 0)
        + np.where(cvdstrk3 == 1, 1, 0)
        + np.where(asthma3 == 1, 1, 0)
        + np.where(chcscnc1 == 1, 1, 0)
        + np.where(chcocnc1 == 1, 1, 0)
        + np.where(chccopd3 == 1, 1, 0)
        + np.where(havarth4 == 1, 1, 0)
        + np.where(addepev3 == 1, 1, 0)
        + np.where(chckdny2 == 1, 1, 0)
    ).astype(int)
    any_chronic = (chronic_count >= 1).astype(int)
    multi_morbidity = (chronic_count >= 2).astype(int)

    fips_codes = np.array([6, 48, 12, 36, 17, 42, 39, 13, 37, 26, 51, 53])
    states = rng.choice(fips_codes, size=n_rows)

    # Injection réaliste de valeurs manquantes sur quelques features (jamais sur SEQNO)
    records = list(zip(
        [int(i) for i in range(1, n_rows + 1)],
        [int(v) for v in states],
        _inject_missing_int(age, 0.02, rng),
        [int(v) for v in sex],
        _inject_missing_int(race, 0.02, rng),
        _inject_missing_int(educ, 0.02, rng),
        _inject_missing_int(income, 0.08, rng),
        _inject_missing_int(marital, 0.02, rng),
        _inject_missing_int(genhlth, 0.01, rng),
        _inject_missing_int(physhlth, 0.03, rng),
        _inject_missing_int(menthlth, 0.03, rng),
        _inject_missing_int(poorhlth, 0.06, rng),
        _inject_missing_float(bmi, 0.05, rng),
        _inject_missing_int(bmi_cat, 0.05, rng),
        _inject_missing_float(drinks, 0.04, rng),
        _inject_missing_int(smoker, 0.03, rng),
        _inject_missing_int(totinda, 0.02, rng),
        _inject_missing_int(rfdrhv8, 0.04, rng),
        _inject_missing_int(rfbing6, 0.04, rng),
        _inject_missing_int(rfhype6, 0.02, rng),
        _inject_missing_int(rfchol3, 0.05, rng),
        _inject_missing_int(checkup1, 0.02, rng),
        _inject_missing_int(medcost1, 0.02, rng),
        [int(v) for v in diabete4],
        [int(v) for v in cvdinfr4],
        [int(v) for v in cvdcrhd4],
        [int(v) for v in cvdstrk3],
        [int(v) for v in michd],
        [int(v) for v in asthma3],
        [int(v) for v in chcscnc1],
        [int(v) for v in chcocnc1],
        [int(v) for v in chccopd3],
        [int(v) for v in havarth4],
        [int(v) for v in addepev3],
        [int(v) for v in chckdny2],
        [int(v) if v is not None else None for v in diabetes_bin_obj],
        [int(v) for v in chd_mi_bin],
        [int(v) for v in chronic_count],
        [int(v) for v in any_chronic],
        [int(v) for v in multi_morbidity],
    ))

    # NOTE : on crée un RDD / liste de tuples directement (évite l'incompatibilité
    # PySpark 3.5.10 + pandas 3.1.2 sur createDataFrame(pandas_df) si iteritems est absent).
    return spark.createDataFrame(records, schema=SYNTHETIC_SCHEMA)


def load_dataset(
    spark: SparkSession,
    source: str = "auto",
    parquet_path: Path = BRFSS_CLEAN_PARQUET,
    n_synthetic: int = 3000,
    seed: int = 42,
) -> Tuple[DataFrame, Dict[str, object]]:
    """
    Charge le jeu de données selon le mode choisi :
      - "brfss"     : exige `data/processed/brfss2023_clean.parquet`.
      - "synthetic" : génère un jeu synthétique provisoire en mémoire.
      - "auto"      : utilise le Parquet réel s'il est présent, sinon le synthétique.

    Retourne `(df, metadata)`.
    """
    if source not in {"auto", "synthetic", "brfss"}:
        raise ValueError(f"Mode source invalide : {source!r}. Attendu : 'auto', 'synthetic' ou 'brfss'.")

    brfss_ready = is_brfss_parquet_available(parquet_path)

    if source == "brfss":
        if not brfss_ready:
            raise FileNotFoundError(
                f"Le fichier Parquet BRFSS réel n'est pas encore disponible : {parquet_path}\n"
                "Kaoutar n'a pas encore exécuté le pipeline de nettoyage.\n"
                "Utilisez source='synthetic' pour tester les modules immédiatement."
            )
        df = spark.read.parquet(str(parquet_path))
        row_count = int(df.count())
        return df, {
            "source_tag": "brfss",
            "is_synthetic": False,
            "data_source_label": "CDC BRFSS 2023 (Parquet nettoyé réel)",
            "parquet_path": str(parquet_path),
            "row_count": row_count,
            "column_count": len(df.columns),
        }

    if source == "auto" and brfss_ready:
        df = spark.read.parquet(str(parquet_path))
        row_count = int(df.count())
        return df, {
            "source_tag": "brfss",
            "is_synthetic": False,
            "data_source_label": "CDC BRFSS 2023 (Parquet nettoyé réel)",
            "parquet_path": str(parquet_path),
            "row_count": row_count,
            "column_count": len(df.columns),
        }

    df = generate_synthetic_brfss_df(spark, n_rows=n_synthetic, seed=seed)
    return df, {
        "source_tag": "synthetic",
        "is_synthetic": True,
        "data_source_label": f"Jeu synthétique provisoire de démonstration ({n_synthetic} lignes)",
        "parquet_path": None,
        "row_count": int(n_synthetic),
        "column_count": len(df.columns),
        "seed": seed,
    }
