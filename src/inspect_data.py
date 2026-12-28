# -*- coding: utf-8 -*-
"""
Étape 1 (suite — Kaoutar) : Inspection distribuée du jeu de données brut
BRFSS 2023 avec Apache Spark / PySpark.

Vérifie :
  - Dimensions exactes (lignes x colonnes) vs volume annoncé (433 323 x ~345)
  - Schéma et types Spark de toutes les colonnes
  - Présence des variables clés du codebook BRFSS 2023 (avec gestion d'alias)
  - Taux de valeurs manquantes (NULL/NaN) sur les variables sélectionnées
  - Exporte un rapport JSON et Markdown dans reports/
"""

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.cleaning_config import (
    EXPECTED_COLS_MIN,
    EXPECTED_ROWS,
    INSPECTION_JSON,
    INSPECTION_MD,
    RAW_PARQUET_PATH,
    SELECTED_VARIABLES,
    VARIABLE_ALIASES,
    ensure_directories,
)
from src.spark_session import get_spark_session


def resolve_variable_mapping(available_cols: List[str]) -> Dict[str, Optional[str]]:
    """
    Associe chaque nom logique du projet à la colonne réellement présente
    dans le fichier BRFSS 2023 (gère les légères variations de nommage CDC).
    """
    available_upper = {c.upper(): c for c in available_cols}
    mapping: Dict[str, Optional[str]] = {}

    for logical_name in SELECTED_VARIABLES:
        candidates = VARIABLE_ALIASES.get(logical_name, [logical_name])
        matched = None
        for cand in candidates:
            if cand.upper() in available_upper:
                matched = available_upper[cand.upper()]
                break
        mapping[logical_name] = matched

    return mapping


def inspect_dataframe(df: DataFrame, source_label: str = str(RAW_PARQUET_PATH)) -> dict:
    """Calcule le rapport complet d'inspection d'un DataFrame Spark BRFSS."""
    total_rows = df.count()
    cols = df.columns
    total_cols = len(cols)
    schema_list = [
        {"name": field.name, "type": field.dataType.simpleString(), "nullable": field.nullable}
        for field in df.schema.fields
    ]

    # Résolution des variables sélectionnées
    var_mapping = resolve_variable_mapping(cols)
    found_vars = {k: v for k, v in var_mapping.items() if v is not None}
    missing_vars = [k for k, v in var_mapping.items() if v is None]

    # Calcul distribué des NULL / NaN en un seul passage Spark
    agg_exprs = []
    for logical, actual in found_vars.items():
        dtype = dict(df.dtypes)[actual]
        if dtype in ("double", "float"):
            null_expr = F.sum(F.when(F.col(actual).isNull() | F.isnan(F.col(actual)), 1).otherwise(0))
        else:
            null_expr = F.sum(F.when(F.col(actual).isNull(), 1).otherwise(0))
        agg_exprs.append(null_expr.alias(logical))

    null_counts_row = df.agg(*agg_exprs).collect()[0].asDict() if agg_exprs else {}

    null_summary = []
    for logical, actual in found_vars.items():
        n_null = int(null_counts_row.get(logical, 0) or 0)
        pct_null = round((n_null / total_rows) * 100, 2) if total_rows > 0 else 0.0
        null_summary.append(
            {
                "logical_name": logical,
                "actual_column": actual,
                "spark_type": dict(df.dtypes)[actual],
                "null_count": n_null,
                "null_pct": pct_null,
            }
        )

    # Tri par taux de valeurs manquantes décroissant
    null_summary.sort(key=lambda x: x["null_pct"], reverse=True)

    # Détection de doublons éventuels sur la clé composite (_STATE, SEQNO)
    # Note CDC BRFSS 2023 : SEQNO repart à 1 dans chaque État (_STATE).
    duplicate_seqno = None
    duplicate_seqno_only = None
    dedup_key_label = "SEQNO"
    if var_mapping.get("SEQNO"):
        seq_col = var_mapping["SEQNO"]
        distinct_seq_only = df.select(seq_col).distinct().count()
        duplicate_seqno_only = total_rows - distinct_seq_only
        if var_mapping.get("_STATE"):
            state_col = var_mapping["_STATE"]
            distinct_composite = df.select(state_col, seq_col).distinct().count()
            duplicate_seqno = total_rows - distinct_composite
            dedup_key_label = f"({state_col}, {seq_col})"
        else:
            duplicate_seqno = duplicate_seqno_only

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": source_label,
        "dimensions": {
            "rows": total_rows,
            "columns": total_cols,
            "expected_rows_cdc": EXPECTED_ROWS,
            "matches_expected_rows": total_rows == EXPECTED_ROWS,
            "meets_min_cols": total_cols >= EXPECTED_COLS_MIN,
        },
        "dedup_key": dedup_key_label,
        "duplicate_seqno_count": duplicate_seqno,
        "duplicate_seqno_only_count": duplicate_seqno_only,
        "selected_variables_found_count": len(found_vars),
        "selected_variables_missing": missing_vars,
        "variable_mapping": var_mapping,
        "null_summary_selected": null_summary,
        "full_schema": schema_list,
    }
    return report


def write_inspection_markdown(report: dict, output_path: Path = INSPECTION_MD) -> None:
    """Génère un résumé lisible en Markdown du rapport d'inspection."""
    dims = report["dimensions"]
    lines = [
        "# Rapport d'inspection — CDC BRFSS 2023 (données brutes)",
        "",
        f"- **Date (UTC)** : `{report['generated_at_utc']}`",
        f"- **Source** : `{report['source']}`",
        f"- **Observations (lignes)** : **{dims['rows']:,}** (attendu CDC : {dims['expected_rows_cdc']:,})",
        f"- **Variables (colonnes)** : **{dims['columns']}**",
        f"- **Doublons sur `{report.get('dedup_key', 'SEQNO')}`** : {report['duplicate_seqno_count']}",
        f"- *(Info : collisions `SEQNO` seul inter-États = {report.get('duplicate_seqno_only_count', 'N/A')})*",
        f"- **Variables sélectionnées trouvées** : {report['selected_variables_found_count']} / "
        f"{len(report['variable_mapping'])}",
    ]

    if report["selected_variables_missing"]:
        lines.append(
            f"- **Variables absentes / à vérifier** : `{', '.join(report['selected_variables_missing'])}`"
        )

    lines.extend(
        [
            "",
            "## Taux de valeurs manquantes brutes (variables sélectionnées)",
            "",
            "| Variable logique | Colonne source | Type Spark | NULL / NaN | % Manquant |",
            "|---|---|---|---|---|",
        ]
    )

    for item in report["null_summary_selected"]:
        lines.append(
            f"| `{item['logical_name']}` | `{item['actual_column']}` | "
            f"`{item['spark_type']}` | {item['null_count']:,} | {item['null_pct']:.2f}% |"
        )

    output_path.write_text("\n".join(lines), encoding="utf-8")


def run_inspection(
    input_path: Path = RAW_PARQUET_PATH,
    spark: Optional[SparkSession] = None,
) -> dict:
    """Point d'entrée exécutable pour l'inspection Spark."""
    ensure_directories()
    owns_spark = spark is None
    spark = spark or get_spark_session(app_name="HealthRisk_Inspection")

    try:
        if not input_path.exists():
            raise FileNotFoundError(
                f"Parquet brut introuvable : {input_path}\n"
                f"Lancez d'abord : python -m src.download_data"
            )
        print(f"[INFO] Lecture Spark du fichier brut : {input_path}")
        df = spark.read.parquet(str(input_path))
        report = inspect_dataframe(df, source_label=str(input_path))

        INSPECTION_JSON.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        write_inspection_markdown(report, INSPECTION_MD)

        dims = report["dimensions"]
        print(
            f"[OK] Inspection terminée : {dims['rows']:,} lignes x {dims['columns']} colonnes.\n"
            f"     Variables clés trouvées : {report['selected_variables_found_count']}/{len(report['variable_mapping'])}\n"
            f"     Rapports : {INSPECTION_JSON} & {INSPECTION_MD}"
        )
        return report
    finally:
        if owns_spark:
            spark.stop()


if __name__ == "__main__":
    run_inspection()
