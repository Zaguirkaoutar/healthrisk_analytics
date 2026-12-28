# -*- coding: utf-8 -*-
"""
Étape 2 & 3 (Kaoutar) : Nettoyage, prétraitement, traçabilité des règles
et sauvegarde optimisée en Parquet local (prêt pour EDA et handoff ML Nawal).

Règles conformes au codebook officiel CDC BRFSS 2023 :
  - Conversion des codes spéciaux : 88 -> 0 jours (PHYSHLTH, MENTHLTH, POORHLTH)
  - Remplacement des non-réponses (7, 9, 14, 77, 99, 777, 999, 7777, 9999) par NULL
  - Détection et neutralisation des valeurs incohérentes (jours hors [0,30],
    verres/semaine _DRNKWK2 hors [0,98999], IMC hors [10.0, 90.0])
  - Normalisation de _BMI5 (divisé par 100.0 -> IMC réel kg/m²)
  - Déduplication sur SEQNO si des doublons existent
  - Création d'indicateurs analytiques et de libellés français
  - Export d'un journal d'audit JSON + Markdown documentant chaque règle appliquée
"""

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

from src.cleaning_config import (
    CALC_MISSING_9,
    CAT_MISSING_7_9,
    CHRONIC_BINARY_VARS,
    CLEANING_AUDIT_JSON,
    CLEANING_AUDIT_MD,
    CLEAN_PARQUET_PATH,
    DAY_COUNT_VARS,
    LABELS_AGEG5YR,
    LABELS_BMI5CAT,
    LABELS_DIABETE4,
    LABELS_EDUCAG,
    LABELS_GENHLTH,
    LABELS_IMPRACE,
    LABELS_INCOMG1,
    LABELS_RFBING6,
    LABELS_RFDRHV8,
    LABELS_SEX,
    LABELS_SMOKER3,
    LABELS_TOTINDA,
    LABELS_YES_NO_RISK,
    NUMERIC_RANGE_VARS,
    RAW_PARQUET_PATH,
    SPECIAL_MISSING_CODES,
    STORAGE_BENCHMARK_JSON,
    ensure_directories,
)
from src.inspect_data import resolve_variable_mapping
from src.spark_session import get_spark_session


def map_code_to_label(col_name: str, mapping: Dict[int, str], default_label: Optional[str] = None) -> Column:
    """Construit une expression Spark WHEN/OTHERWISE sans UDF Python (100% JVM)."""
    expr = None
    for code, label in mapping.items():
        cond = F.col(col_name) == code
        expr = F.when(cond, F.lit(label)) if expr is None else expr.when(cond, F.lit(label))
    if default_label is not None:
        return expr.otherwise(F.lit(default_label)) if expr is not None else F.lit(default_label)
    return expr.otherwise(F.lit(None)) if expr is not None else F.lit(None)


def count_condition(df: DataFrame, expr: Column) -> int:
    """Compte rapidement les lignes vérifiant une condition Spark."""
    return int(df.agg(F.sum(F.when(expr, 1).otherwise(0))).collect()[0][0] or 0)


def _folder_size_mb(path: Path) -> float:
    """Calcule la taille totale d'un fichier ou dossier Parquet en Mo."""
    if not path.exists():
        return 0.0
    if path.is_file():
        return path.stat().st_size / (1024 * 1024)
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file()) / (1024 * 1024)


def clean_brfss_dataframe(raw_df: DataFrame) -> tuple[DataFrame, dict]:
    """
    Applique toutes les règles de nettoyage BRFSS 2023 sur un DataFrame Spark
    et retourne (df_clean, audit_log).
    """
    t0 = time.perf_counter()
    rows_before = raw_df.count()
    cols_before = len(raw_df.columns)

    var_mapping = resolve_variable_mapping(raw_df.columns)
    present_mapping = {logical: actual for logical, actual in var_mapping.items() if actual is not None}
    missing_vars = [logical for logical, actual in var_mapping.items() if actual is None]

    # Projection sur les variables sélectionnées + renommage vers les noms logiques canoniques
    select_exprs = [F.col(actual).alias(logical) for logical, actual in present_mapping.items()]
    df = raw_df.select(*select_exprs)

    audit_rules: List[dict] = []

    def record_rule(column: str, rule_type: str, description: str, affected_rows: int) -> None:
        audit_rules.append(
            {
                "column": column,
                "rule_type": rule_type,
                "description": description,
                "affected_rows": int(affected_rows),
                "affected_pct": round((affected_rows / rows_before) * 100, 3) if rows_before > 0 else 0.0,
            }
        )

    # 1. Déduplication éventuelle sur la clé composite (_STATE, SEQNO)
    #    Note CDC BRFSS 2023 : SEQNO repart à 1 dans chaque État (_STATE),
    #    il n'est donc pas unique globalement.
    duplicates_removed = 0
    if "SEQNO" in df.columns:
        dedup_keys = ["_STATE", "SEQNO"] if "_STATE" in df.columns else ["SEQNO"]
        distinct_count = df.select(*dedup_keys).distinct().count()
        duplicates_removed = rows_before - distinct_count
        if duplicates_removed > 0:
            df = df.dropDuplicates(dedup_keys)
        key_label = "(" + ", ".join(dedup_keys) + ")"
        record_rule(
            key_label,
            "deduplication",
            f"Suppression des doublons éventuels sur {key_label}",
            duplicates_removed,
        )

    # Normalisation NaN -> NULL sur toutes les colonnes numériques
    for c_name, c_type in df.dtypes:
        if c_type in ("double", "float"):
            df = df.withColumn(c_name, F.when(F.isnan(F.col(c_name)), F.lit(None)).otherwise(F.col(c_name)))

    # 2. Variables de comptage en jours (PHYSHLTH, MENTHLTH, POORHLTH)
    #    88 -> 0 jour ; 77/99 -> NULL ; hors [0, 30] -> NULL (incohérent)
    for col_name, cfg in DAY_COUNT_VARS.items():
        if col_name not in df.columns:
            continue
        c = F.col(col_name).cast(IntegerType())
        zero_cnt = count_condition(df, c.isin(cfg["zero_codes"]))
        miss_cnt = count_condition(df, c.isin(cfg["missing_codes"]))
        incoh_expr = (
            c.isNotNull()
            & ~c.isin(cfg["zero_codes"])
            & ~c.isin(cfg["missing_codes"])
            & ((c < cfg["valid_min"]) | (c > cfg["valid_max"]))
        )
        incoh_cnt = count_condition(df, incoh_expr)

        df = df.withColumn(
            col_name,
            F.when(c.isin(cfg["zero_codes"]), F.lit(0))
            .when(c.isin(cfg["missing_codes"]), F.lit(None).cast(IntegerType()))
            .when((c < cfg["valid_min"]) | (c > cfg["valid_max"]), F.lit(None).cast(IntegerType()))
            .otherwise(c),
        )
        record_rule(col_name, "special_code_zero", "Code 88 (Aucun jour) recodé en 0", zero_cnt)
        record_rule(col_name, "special_code_null", "Codes 77 (NSP) / 99 (Refus) recodés en NULL", miss_cnt)
        record_rule(col_name, "outlier_incoherent", f"Valeurs hors [{cfg['valid_min']}, {cfg['valid_max']}] -> NULL", incoh_cnt)

    # 3. Variables numériques à plage valide (_DRNKWK2 : 0..98999, 99900 = manquant)
    for col_name, cfg in NUMERIC_RANGE_VARS.items():
        if col_name not in df.columns:
            continue
        c = F.col(col_name).cast(DoubleType())
        miss_cnt = count_condition(df, c.isin(cfg["missing_codes"]))
        incoh_expr = (
            c.isNotNull()
            & ~c.isin(cfg["missing_codes"])
            & ((c < cfg["valid_min"]) | (c > cfg["valid_max"]))
        )
        incoh_cnt = count_condition(df, incoh_expr)

        df = df.withColumn(
            col_name,
            F.when(c.isin(cfg["missing_codes"]), F.lit(None).cast(DoubleType()))
            .when((c < cfg["valid_min"]) | (c > cfg["valid_max"]), F.lit(None).cast(DoubleType()))
            .otherwise(c),
        )
        record_rule(col_name, "special_code_null", f"Codes {cfg['missing_codes']} recodés en NULL", miss_cnt)
        record_rule(col_name, "outlier_incoherent", f"Valeurs hors [{cfg['valid_min']}, {cfg['valid_max']}] -> NULL", incoh_cnt)

    # Conversion _DRNKWK2 -> DRINKS_PER_WEEK (2 décimales implicites CDC)
    if "_DRNKWK2" in df.columns:
        drinks_raw = F.col("_DRNKWK2").cast(DoubleType()) / F.lit(100.0)
        df = df.withColumn("DRINKS_PER_WEEK", F.round(drinks_raw, 2))
        record_rule("_DRNKWK2 -> DRINKS_PER_WEEK", "scaling", "Division par 100.0 (2 décimales implicites CDC)", 0)

    # 4. Variables catégorielles 1 chiffre : codes 7 (NSP) et 9 (Refus) -> NULL
    for col_name in CAT_MISSING_7_9:
        if col_name not in df.columns:
            continue
        c = F.col(col_name).cast(IntegerType())
        miss_cnt = count_condition(df, c.isin([7, 9]))
        df = df.withColumn(
            col_name,
            F.when(c.isin([7, 9]), F.lit(None).cast(IntegerType())).otherwise(c),
        )
        record_rule(col_name, "special_code_null", "Codes 7 (Ne sait pas) / 9 (Refus) -> NULL", miss_cnt)

    # 5. Variables calculées CDC : code 9 -> NULL
    for col_name in CALC_MISSING_9:
        if col_name not in df.columns:
            continue
        c = F.col(col_name).cast(IntegerType())
        miss_cnt = count_condition(df, c == 9)
        df = df.withColumn(
            col_name,
            F.when(c == 9, F.lit(None).cast(IntegerType())).otherwise(c),
        )
        record_rule(col_name, "special_code_null", "Code 9 (NSP / Refus / Manquant) -> NULL", miss_cnt)

    # 6. Codes spéciaux spécifiques (_AGEG5YR=14, PRIMINS1=77/99, etc.)
    for col_name, codes in SPECIAL_MISSING_CODES.items():
        if col_name not in df.columns or col_name in CAT_MISSING_7_9:
            continue
        c = F.col(col_name).cast(IntegerType())
        miss_cnt = count_condition(df, c.isin(codes))
        df = df.withColumn(
            col_name,
            F.when(c.isin(codes), F.lit(None).cast(IntegerType())).otherwise(c),
        )
        record_rule(col_name, "special_code_null", f"Codes spéciaux {codes} -> NULL", miss_cnt)

    # 7. _BMI5 -> BMI (2 décimales implicites dans le codebook CDC : division par 100.0)
    if "_BMI5" in df.columns:
        bmi_raw = F.col("_BMI5").cast(DoubleType()) / F.lit(100.0)
        bmi_incoh_cnt = count_condition(df, bmi_raw.isNotNull() & ((bmi_raw < 10.0) | (bmi_raw > 90.0)))
        df = df.withColumn(
            "BMI",
            F.when((bmi_raw < 10.0) | (bmi_raw > 90.0), F.lit(None).cast(DoubleType()))
            .otherwise(F.round(bmi_raw, 2)),
        )
        record_rule("_BMI5 -> BMI", "scaling_and_outlier", "Division par 100.0 ; IMC hors [10.0, 90.0] -> NULL", bmi_incoh_cnt)

    # Cast propre des variables clés entières
    for int_col in ["_STATE", "_AGEG5YR", "_SEX", "_IMPRACE", "_BMI5CAT"]:
        if int_col in df.columns:
            df = df.withColumn(int_col, F.col(int_col).cast(IntegerType()))

    # 8. Variables dérivées analytiques & prêtes pour le ML (handoff Nawal)
    if "DIABETE4" in df.columns:
        # 1 = Oui (diabète), 3 = Non ; 2 (grossesse seule) et 4 (pré-diabète) exclus de la cible binaire stricte
        df = df.withColumn(
            "DIABETES_BIN",
            F.when(F.col("DIABETE4") == 1, F.lit(1))
            .when(F.col("DIABETE4") == 3, F.lit(0))
            .otherwise(F.lit(None).cast(IntegerType())),
        )
        df = df.withColumn("DIABETES_LABEL", map_code_to_label("DIABETE4", LABELS_DIABETE4))

    if "_MICHD" in df.columns:
        df = df.withColumn(
            "CHD_MI_BIN",
            F.when(F.col("_MICHD") == 1, F.lit(1))
            .when(F.col("_MICHD") == 2, F.lit(0))
            .otherwise(F.lit(None).cast(IntegerType())),
        )

    # Comptage des maladies chroniques déclarées (y compris diabète confirmé = 1)
    chronic_terms = []
    if "DIABETES_BIN" in df.columns:
        chronic_terms.append(F.when(F.col("DIABETES_BIN") == 1, 1).otherwise(0))
    for cv in CHRONIC_BINARY_VARS:
        if cv in df.columns:
            chronic_terms.append(F.when(F.col(cv) == 1, 1).otherwise(0))

    if chronic_terms:
        total_expr = chronic_terms[0]
        for term in chronic_terms[1:]:
            total_expr = total_expr + term
        df = df.withColumn("CHRONIC_COUNT", total_expr.cast(IntegerType()))
        df = df.withColumn("ANY_CHRONIC", F.when(F.col("CHRONIC_COUNT") >= 1, 1).otherwise(0).cast(IntegerType()))
        df = df.withColumn("MULTI_MORBIDITY", F.when(F.col("CHRONIC_COUNT") >= 2, 1).otherwise(0).cast(IntegerType()))

    # Indicateur de score de comportements / facteurs à risque (0 à 5)
    # 1. Tabagisme actif, 2. Sédentarité, 3. Alcool excessif, 4. Obésité, 5. Hypertension déclarée
    risk_terms = []
    if "_SMOKER3" in df.columns:
        risk_terms.append(F.when(F.col("_SMOKER3").isin([1, 2]), 1).otherwise(0))
    if "_TOTINDA" in df.columns:
        risk_terms.append(F.when(F.col("_TOTINDA") == 2, 1).otherwise(0))
    if "_RFDRHV8" in df.columns:
        risk_terms.append(F.when(F.col("_RFDRHV8") == 2, 1).otherwise(0))
    if "_BMI5CAT" in df.columns:
        risk_terms.append(F.when(F.col("_BMI5CAT") == 4, 1).otherwise(0))
    if "_RFHYPE6" in df.columns:
        risk_terms.append(F.when(F.col("_RFHYPE6") == 2, 1).otherwise(0))

    if risk_terms:
        r_expr = risk_terms[0]
        for term in risk_terms[1:]:
            r_expr = r_expr + term
        df = df.withColumn("LIFESTYLE_RISK_SCORE", r_expr.cast(IntegerType()))

    # 9. Libellés français pour la visualisation et l'interprétation
    label_specs = [
        ("GENHLTH", "GENHLTH_LABEL", LABELS_GENHLTH),
        ("_SEX", "SEX_LABEL", LABELS_SEX),
        ("_AGEG5YR", "AGE_GROUP_LABEL", LABELS_AGEG5YR),
        ("_EDUCAG", "EDUCATION_LABEL", LABELS_EDUCAG),
        ("_INCOMG1", "INCOME_LABEL", LABELS_INCOMG1),
        ("_IMPRACE", "RACE_LABEL", LABELS_IMPRACE),
        ("_BMI5CAT", "BMI_CAT_LABEL", LABELS_BMI5CAT),
        ("_SMOKER3", "SMOKER_LABEL", LABELS_SMOKER3),
        ("_TOTINDA", "EXER_LABEL", LABELS_TOTINDA),
        ("_RFDRHV8", "HEAVY_DRINK_LABEL", LABELS_RFDRHV8),
        ("_RFBING6", "BINGE_DRINK_LABEL", LABELS_RFBING6),
        ("_RFHYPE6", "HYPERTENSION_LABEL", LABELS_YES_NO_RISK),
        ("_RFCHOL3", "CHOLESTEROL_LABEL", LABELS_YES_NO_RISK),
    ]
    for src_col, target_col, lbl_map in label_specs:
        if src_col in df.columns:
            df = df.withColumn(target_col, map_code_to_label(src_col, lbl_map))

    # Indicateur de qualité après nettoyage
    rows_after = df.count()
    cols_after = len(df.columns)

    # Taux de NULL final sur les variables clés
    null_after_exprs = [
        F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in df.columns
        if not c.endswith("_LABEL")
    ]
    null_after_row = df.agg(*null_after_exprs).collect()[0].asDict()
    null_after_summary = [
        {
            "column": col,
            "null_count": int(cnt or 0),
            "null_pct": round((int(cnt or 0) / rows_after) * 100, 2) if rows_after > 0 else 0.0,
        }
        for col, cnt in null_after_row.items()
    ]
    null_after_summary.sort(key=lambda x: x["null_pct"], reverse=True)

    elapsed_sec = round(time.perf_counter() - t0, 2)

    audit_log = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": elapsed_sec,
        "rows_before": rows_before,
        "rows_after": rows_after,
        "duplicates_removed": duplicates_removed,
        "columns_before": cols_before,
        "columns_after": cols_after,
        "missing_expected_variables": missing_vars,
        "rules_applied": audit_rules,
        "null_summary_after": null_after_summary,
    }
    return df, audit_log


def write_cleaning_audit_markdown(audit_log: dict, output_path: Path = CLEANING_AUDIT_MD) -> None:
    """Rédige le journal de nettoyage au format Markdown pour le rapport."""
    lines = [
        "# Journal de nettoyage et prétraitement — BRFSS 2023",
        "",
        f"- **Date (UTC)** : `{audit_log['generated_at_utc']}`",
        f"- **Durée d'exécution Spark** : {audit_log['duration_seconds']:.2f} s",
        f"- **Lignes avant / après** : {audit_log['rows_before']:,} → **{audit_log['rows_after']:,}** "
        f"(doublons retirés : {audit_log['duplicates_removed']:,})",
        f"- **Colonnes brutes / préparées** : {audit_log['columns_before']} → **{audit_log['columns_after']}**",
        "",
        "> **Précaution méthodologique** : Les codes spéciaux CDC (7/9, 77/99, 14, etc.) sont convertis "
        "en `NULL` et ne sont jamais imputés arbitrairement à 0 (seul le code `88` des questions de durée "
        "sur 30 jours signifie explicitement *0 jour* selon le codebook officiel).",
        "",
        "## Trace des règles appliquées",
        "",
        "| Variable | Type de règle | Description | Lignes affectées | % du dataset |",
        "|---|---|---|---|---|",
    ]
    for r in audit_log["rules_applied"]:
        lines.append(
            f"| `{r['column']}` | `{r['rule_type']}` | {r['description']} | "
            f"{r['affected_rows']:,} | {r['affected_pct']:.3f}% |"
        )

    lines.extend(
        [
            "",
            "## Taux de valeurs manquantes après nettoyage",
            "",
            "| Variable | NULL après nettoyage | % Manquant |",
            "|---|---|---|",
        ]
    )
    for item in audit_log["null_summary_after"][:30]:
        lines.append(f"| `{item['column']}` | {item['null_count']:,} | {item['null_pct']:.2f}% |")

    output_path.write_text("\n".join(lines), encoding="utf-8")


def run_cleaning_pipeline(
    input_path: Path = RAW_PARQUET_PATH,
    output_path: Path = CLEAN_PARQUET_PATH,
    spark: Optional[SparkSession] = None,
) -> dict:
    """Exécute le pipeline complet de nettoyage Spark et écrit le Parquet final."""
    ensure_directories()
    owns_spark = spark is None
    spark = spark or get_spark_session(app_name="HealthRisk_Cleaning")

    try:
        if not input_path.exists():
            raise FileNotFoundError(
                f"Parquet brut introuvable : {input_path}\n"
                f"Lancez d'abord : python -m src.download_data"
            )
        print(f"[INFO] Lecture du dataset brut : {input_path}")
        raw_df = spark.read.parquet(str(input_path))

        print("[INFO] Application des règles de nettoyage BRFSS 2023...")
        clean_df, audit_log = clean_brfss_dataframe(raw_df)

        print(f"[INFO] Écriture Parquet Snappy optimisé : {output_path}")
        t_write = time.perf_counter()
        (
            clean_df
            .coalesce(4)
            .write
            .mode("overwrite")
            .option("compression", "snappy")
            .parquet(str(output_path))
        )
        write_sec = round(time.perf_counter() - t_write, 2)

        # Benchmark simple de stockage & lecture
        t_read_clean = time.perf_counter()
        _ = spark.read.parquet(str(output_path)).count()
        read_clean_sec = round(time.perf_counter() - t_read_clean, 2)

        raw_mb = _folder_size_mb(input_path)
        clean_mb = _folder_size_mb(output_path)
        benchmark = {
            "raw_parquet_size_mb": round(raw_mb, 2),
            "clean_parquet_size_mb": round(clean_mb, 2),
            "size_reduction_pct": round((1 - clean_mb / raw_mb) * 100, 2) if raw_mb > 0 else 0.0,
            "parquet_write_seconds": write_sec,
            "clean_parquet_count_seconds": read_clean_sec,
        }

        CLEANING_AUDIT_JSON.write_text(json.dumps(audit_log, indent=2, ensure_ascii=False), encoding="utf-8")
        STORAGE_BENCHMARK_JSON.write_text(json.dumps(benchmark, indent=2, ensure_ascii=False), encoding="utf-8")
        write_cleaning_audit_markdown(audit_log, CLEANING_AUDIT_MD)

        print(
            f"[OK] Nettoyage terminé en {audit_log['duration_seconds']:.2f} s\n"
            f"     Parquet final : {output_path} ({clean_mb:.1f} Mo, gain vs brut: {benchmark['size_reduction_pct']:.1f}%)\n"
            f"     Audit         : {CLEANING_AUDIT_JSON} & {CLEANING_AUDIT_MD}"
        )
        return audit_log
    finally:
        if owns_spark:
            spark.stop()


if __name__ == "__main__":
    run_cleaning_pipeline()
