# -*- coding: utf-8 -*-
"""
Étape 3 (Kaoutar) : Manipulations distribuées avec l'API RDD d'Apache Spark.

Opérations RDD démontrées explicitement (conformément au cahier des charges) :
  - map, filter, flatMap, mapValues
  - reduceByKey, groupByKey (comparé avec reduceByKey), join, sortBy
  - count, take, aggregate, distinct, collectAsMap

Analyses calculées via RDD sur les données nettoyées :
  1. Distribution de la santé générale (GENHLTH_LABEL) via map + reduceByKey
  2. Prévalence du diabète déclaré par tranche d'âge via mapValues + reduceByKey
  3. Co-occurrences de paires de maladies chroniques via flatMap + combinations + reduceByKey
  4. Top 10 États par nombre de répondants via RDD join avec le référentiel FIPS
  5. Statistiques globales sur l'IMC via aggregate (calcul mono-passe somme/somme²/compte/min/max)
  6. Croisement Tabagisme x Diabète via RDD
"""

import itertools
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession

from src.cleaning_config import (
    CHRONIC_BINARY_VARS,
    CLEAN_PARQUET_PATH,
    FIPS_STATE_NAMES,
    LABELS_AGEG5YR,
    LABELS_SMOKER3,
    RDD_RESULTS_JSON,
    ensure_directories,
)
from src.spark_session import get_spark_session


def run_rdd_analyses_on_df(df: DataFrame, spark: SparkSession) -> dict:
    """Exécute la suite complète d'analyses RDD sur le DataFrame nettoyé."""
    sc = spark.sparkContext
    t0 = time.perf_counter()

    # Projection légère avant passage en RDD pour limiter la sérialisation Python/JVM
    needed_cols = [
        c for c in (
            ["_STATE", "GENHLTH_LABEL", "_AGEG5YR", "BMI", "DIABETES_BIN", "_SMOKER3"]
            + list(CHRONIC_BINARY_VARS.keys())
        )
        if c in df.columns
    ]
    rdd = df.select(*needed_cols).rdd.cache()
    total_records = rdd.count()

    # 1. Distribution de la santé générale : filter -> map -> reduceByKey -> sortBy
    genhlth_dist = []
    if "GENHLTH_LABEL" in needed_cols:
        genhlth_counts = (
            rdd.filter(lambda r: r["GENHLTH_LABEL"] is not None)
            .map(lambda r: (r["GENHLTH_LABEL"], 1))
            .reduceByKey(lambda a, b: a + b)
            .sortBy(lambda kv: kv[1], ascending=False)
            .collect()
        )
        genhlth_dist = [
            {"categorie": k, "effectif": int(v), "pct": round((v / total_records) * 100, 2)}
            for k, v in genhlth_counts
        ]

    # 2. Prévalence du diabète par tranche d'âge : map -> reduceByKey -> mapValues
    diabetes_by_age = []
    if "_AGEG5YR" in needed_cols and "DIABETES_BIN" in needed_cols:
        age_rdd = (
            rdd.filter(lambda r: r["_AGEG5YR"] is not None and r["DIABETES_BIN"] is not None)
            .map(lambda r: (int(r["_AGEG5YR"]), (int(r["DIABETES_BIN"]), 1)))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
            .mapValues(lambda sv: {"positifs": sv[0], "total": sv[1], "taux_pct": round((sv[0] / sv[1]) * 100, 2)})
            .sortByKey()
            .collect()
        )
        diabetes_by_age = [
            {
                "code_age": code,
                "tranche_age": LABELS_AGEG5YR.get(code, f"Code {code}"),
                **stats,
            }
            for code, stats in age_rdd
        ]

    # 3. Co-occurrences de paires de maladies chroniques : flatMap + reduceByKey
    chronic_cols_present = [c for c in CHRONIC_BINARY_VARS if c in needed_cols]
    has_diab = "DIABETES_BIN" in needed_cols

    def extract_chronic_pairs(row):
        conditions = []
        if has_diab and row["DIABETES_BIN"] == 1:
            conditions.append("Diabète")
        for col_name in chronic_cols_present:
            if row[col_name] == 1:
                conditions.append(CHRONIC_BINARY_VARS[col_name])
        conditions = sorted(set(conditions))
        if len(conditions) < 2:
            return []
        return [((c1, c2), 1) for c1, c2 in itertools.combinations(conditions, 2)]

    top_pairs = (
        rdd.flatMap(extract_chronic_pairs)
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda kv: kv[1], ascending=False)
        .take(15)
    )
    cooccurrence_pairs = [
        {
            "maladie_1": pair[0],
            "maladie_2": pair[1],
            "cooccurrences": int(cnt),
            "pct_population": round((cnt / total_records) * 100, 2) if total_records > 0 else 0.0,
        }
        for pair, cnt in top_pairs
    ]

    # 4. Top 10 États via RDD join avec le référentiel FIPS
    top_states = []
    if "_STATE" in needed_cols:
        fips_rdd = sc.parallelize(list(FIPS_STATE_NAMES.items()))
        state_counts_rdd = (
            rdd.filter(lambda r: r["_STATE"] is not None)
            .map(lambda r: (int(r["_STATE"]), 1))
            .reduceByKey(lambda a, b: a + b)
        )
        # Démonstration de join RDD : (code_fips, (effectif, nom_etat))
        joined_states = (
            state_counts_rdd.join(fips_rdd)
            .map(lambda kv: {"code_fips": kv[0], "etat": kv[1][1], "effectif": int(kv[1][0])})
            .sortBy(lambda d: d["effectif"], ascending=False)
            .take(15)
        )
        distinct_states_count = state_counts_rdd.keys().distinct().count()
        top_states = joined_states
    else:
        distinct_states_count = 0

    # 5. Statistiques globales IMC en une seule passe via aggregate()
    bmi_stats = {}
    if "BMI" in needed_cols:
        bmi_rdd = rdd.filter(lambda r: r["BMI"] is not None).map(lambda r: float(r["BMI"]))
        # Accumulateur : (count, sum, sum_sq, min, max)
        zero_val = (0, 0.0, 0.0, float("inf"), float("-inf"))

        def seq_op(acc, val):
            return (
                acc[0] + 1,
                acc[1] + val,
                acc[2] + val * val,
                min(acc[3], val),
                max(acc[4], val),
            )

        def comb_op(a, b):
            return (
                a[0] + b[0],
                a[1] + b[1],
                a[2] + b[2],
                min(a[3], b[3]),
                max(a[4], b[4]),
            )

        cnt, s, s2, mn, mx = bmi_rdd.aggregate(zero_val, seq_op, comb_op)
        if cnt > 0:
            mean = s / cnt
            variance = max(0.0, (s2 / cnt) - (mean * mean))
            bmi_stats = {
                "count": int(cnt),
                "mean": round(mean, 2),
                "std": round(variance ** 0.5, 2),
                "min": round(mn, 2),
                "max": round(mx, 2),
            }

    # 6. Croisement Tabagisme x Diabète via mapValues + reduceByKey
    smoking_diabetes = []
    if "_SMOKER3" in needed_cols and "DIABETES_BIN" in needed_cols:
        smk_rdd = (
            rdd.filter(lambda r: r["_SMOKER3"] is not None and r["DIABETES_BIN"] is not None)
            .map(lambda r: (int(r["_SMOKER3"]), (int(r["DIABETES_BIN"]), 1)))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
            .sortByKey()
            .collectAsMap()
        )
        smoking_diabetes = [
            {
                "code_tabac": code,
                "statut_tabac": LABELS_SMOKER3.get(code, f"Code {code}"),
                "diabetiques": int(pos),
                "total": int(tot),
                "taux_pct": round((pos / tot) * 100, 2),
            }
            for code, (pos, tot) in smk_rdd.items()
        ]

    # 7. Benchmark pédagogique reduceByKey vs groupByKey sur la clé _STATE
    perf_note = {}
    if "_STATE" in needed_cols:
        pair_rdd = rdd.filter(lambda r: r["_STATE"] is not None).map(lambda r: (int(r["_STATE"]), 1))
        t1 = time.perf_counter()
        _ = pair_rdd.reduceByKey(lambda a, b: a + b).count()
        t_reduce = time.perf_counter() - t1

        t2 = time.perf_counter()
        _ = pair_rdd.groupByKey().mapValues(sum).count()
        t_group = time.perf_counter() - t2

        perf_note = {
            "reduceByKey_seconds": round(t_reduce, 3),
            "groupByKey_seconds": round(t_group, 3),
            "explanation": (
                "reduceByKey agrège localement sur chaque partition avant le shuffle réseau, "
                "contrairement à groupByKey qui transfère toutes les valeurs."
            ),
        }

    rdd.unpersist()
    elapsed = round(time.perf_counter() - t0, 2)

    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": elapsed,
        "total_records": int(total_records),
        "distinct_states_count": int(distinct_states_count),
        "operations_demonstrated": [
            "map", "filter", "flatMap", "mapValues",
            "reduceByKey", "groupByKey", "join", "sortBy",
            "sortByKey", "distinct", "aggregate", "count", "take", "collectAsMap",
        ],
        "genhlth_distribution": genhlth_dist,
        "diabetes_by_age_rdd": diabetes_by_age,
        "chronic_cooccurrence_pairs": cooccurrence_pairs,
        "top_states_rdd_join": top_states,
        "bmi_stats_aggregate": bmi_stats,
        "smoking_diabetes_rdd": smoking_diabetes,
        "reduceByKey_vs_groupByKey": perf_note,
    }


def run_rdd_pipeline(
    input_path: Path = CLEAN_PARQUET_PATH,
    spark: Optional[SparkSession] = None,
) -> dict:
    """Point d'entrée exécutable pour l'analyse RDD."""
    ensure_directories()
    owns_spark = spark is None
    spark = spark or get_spark_session(app_name="HealthRisk_RDD")

    try:
        if not input_path.exists():
            raise FileNotFoundError(
                f"Parquet nettoyé introuvable : {input_path}\n"
                f"Lancez d'abord : python -m src.clean_data"
            )
        print(f"[INFO] Lecture du Parquet nettoyé pour analyses RDD : {input_path}")
        df = spark.read.parquet(str(input_path))
        results = run_rdd_analyses_on_df(df, spark)

        RDD_RESULTS_JSON.write_text(json.dumps(results, indent=2, ensure_ascii=False), encoding="utf-8")
        print(
            f"[OK] Analyses RDD terminées en {results['duration_seconds']:.2f} s\n"
            f"     Paires de co-occurrence calculées : {len(results['chronic_cooccurrence_pairs'])}\n"
            f"     Résultats : {RDD_RESULTS_JSON}"
        )
        return results
    finally:
        if owns_spark:
            spark.stop()


if __name__ == "__main__":
    run_rdd_pipeline()
