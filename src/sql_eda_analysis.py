
# -*- coding: utf-8 -*-
"""
Étape 4 (Kaoutar) : Analyses statistiques descriptives, requêtes Spark SQL
et analyse exploratoire (EDA).

Exporte les tables agrégées en CSV sous reports/eda/
et un fichier reports/sql_eda_summary.json.

Précaution : les analyses décrivent des associations statistiques
sur des données d'enquête déclaratives (aucune causalité ni diagnostic).
"""

import json
import time
from decimal import Decimal
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.cleaning_config import (
    CHRONIC_BINARY_VARS,
    CLEAN_PARQUET_PATH,
    EDA_DIR,
    FIPS_STATE_NAMES,
    SQL_SUMMARY_JSON,
    ensure_directories,
)
from src.spark_session import get_spark_session


def _json_converter(obj):
    """Convertit les types non sérialisables en JSON."""
    if isinstance(obj, Decimal):
        return float(obj)
    if hasattr(obj, "item"):
        return obj.item()
    if isinstance(obj, Path):
        return str(obj)
    return str(obj)


def _save_query_result(
    df_res: DataFrame,
    name: str,
    output_dir: Path
) -> pd.DataFrame:
    """Convertit un résultat agrégé Spark en CSV UTF-8."""
    pdf = df_res.toPandas()
    csv_path = output_dir / f"{name}.csv"
    pdf.to_csv(csv_path, index=False, encoding="utf-8")
    return pdf


def run_sql_eda_on_df(
    df: DataFrame,
    spark: SparkSession,
    output_dir: Path = EDA_DIR
) -> dict:
    """Enregistre la vue temporaire brfss et exécute les requêtes SQL."""

    output_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()

    df.createOrReplaceTempView("brfss")
    cols = set(df.columns)

    queries_catalog: List[dict] = []

    def exec_sql(
        name: str,
        title: str,
        description: str,
        sql_query: str
    ) -> Optional[pd.DataFrame]:

        print(f"  - Requête SQL [{name}] : {title}")

        res_df = spark.sql(sql_query)
        pdf = _save_query_result(res_df, name, output_dir)

        queries_catalog.append({
            "id": name,
            "title": title,
            "description": description,
            "sql": sql_query.strip(),
            "rows": int(len(pdf)),
            "csv_file": f"{name}.csv",
        })

        return pdf

    # 1. KPI globaux

    drinks_expr = (
        "ROUND(AVG(DRINKS_PER_WEEK), 2)"
        if "DRINKS_PER_WEEK" in cols
        else "CAST(NULL AS DOUBLE)"
    )

    kpi_sql = f"""
    SELECT
        COUNT(*) AS total_repondants,
        ROUND(AVG(BMI), 2) AS imc_moyen,
        ROUND(AVG(PHYSHLTH), 2) AS jours_sante_physique_moy,
        ROUND(AVG(MENTHLTH), 2) AS jours_sante_mentale_moy,
        {drinks_expr} AS verres_alcool_semaine_moy,
        ROUND(AVG(CHRONIC_COUNT), 2) AS nb_moyen_maladies_chroniques,
        ROUND(100.0 * AVG(CAST(ANY_CHRONIC AS DOUBLE)), 2) AS pct_au_moins_1_maladie,
        ROUND(100.0 * AVG(CAST(MULTI_MORBIDITY AS DOUBLE)), 2) AS pct_multimorbidite,
        ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
        ROUND(100.0 * AVG(CAST(CHD_MI_BIN AS DOUBLE)), 2) AS pct_maladie_cardiovasculaire,
        ROUND(100.0 * AVG(CASE WHEN _TOTINDA = 2 THEN 1.0 ELSE 0.0 END), 2) AS pct_sedentarite,
        ROUND(100.0 * AVG(CASE WHEN _SMOKER3 IN (1, 2) THEN 1.0 ELSE 0.0 END), 2) AS pct_fumeurs_actuels
    FROM brfss
    """

    kpi_pdf = exec_sql(
        "kpi_globaux",
        "Indicateurs clés globaux (KPI)",
        "Vue synthétique de l'échantillon BRFSS 2023 après nettoyage.",
        kpi_sql,
    )

    kpis = (
        kpi_pdf.iloc[0].to_dict()
        if kpi_pdf is not None and not kpi_pdf.empty
        else {}
    )

    # 2. Distribution de la santé générale

    if "GENHLTH" in cols:
        exec_sql(
            "dist_genhlth",
            "Distribution de l'état de santé général déclaré",
            "Répartition des répondants selon la perception de leur santé.",
            """
            SELECT
                GENHLTH AS code_sante,
                GENHLTH_LABEL AS sante_generale,
                COUNT(*) AS effectif,
                ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pourcentage,
                ROUND(AVG(BMI), 2) AS imc_moyen,
                ROUND(AVG(PHYSHLTH), 2) AS jours_phys_moy
            FROM brfss
            WHERE GENHLTH IS NOT NULL
            GROUP BY GENHLTH, GENHLTH_LABEL
            ORDER BY GENHLTH
            """,
        )

    # 3. Prévalence des maladies chroniques

    chronic_union_parts = []

    if "DIABETES_BIN" in cols:
        chronic_union_parts.append(
            "SELECT 'Diabète déclaré' AS maladie, "
            "'DIABETE4' AS variable_cdc, "
            "SUM(CASE WHEN DIABETES_BIN = 1 THEN 1 ELSE 0 END) AS cas_oui, "
            "COUNT(DIABETES_BIN) AS reponses_valides, "
            "ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) "
            "AS prevalence_pct FROM brfss"
        )

    for col_name, fr_label in CHRONIC_BINARY_VARS.items():
        if col_name in cols:
            chronic_union_parts.append(
                f"SELECT '{fr_label}' AS maladie, "
                f"'{col_name}' AS variable_cdc, "
                f"SUM(CASE WHEN {col_name} = 1 THEN 1 ELSE 0 END) AS cas_oui, "
                f"SUM(CASE WHEN {col_name} IN (1, 2) THEN 1 ELSE 0 END) "
                f"AS reponses_valides, "
                f"ROUND(100.0 * SUM(CASE WHEN {col_name} = 1 THEN 1 ELSE 0 END) / "
                f"NULLIF(SUM(CASE WHEN {col_name} IN (1, 2) THEN 1 ELSE 0 END), 0), 2) "
                f"AS prevalence_pct FROM brfss"
            )

    if chronic_union_parts:
        exec_sql(
            "prevalence_maladies",
            "Prévalence des maladies chroniques déclarées",
            "Comparaison des fréquences déclarées pour les principales maladies chroniques.",
            "SELECT * FROM (\n"
            + "\nUNION ALL\n".join(chronic_union_parts)
            + "\n) ORDER BY prevalence_pct DESC",
        )

    # 4. Indicateurs par tranche d'âge

    if "_AGEG5YR" in cols:
        exec_sql(
            "eda_par_age",
            "Indicateurs de santé par tranche d'âge",
            "Évolution des indicateurs de santé selon l'âge.",
            """
            SELECT
                _AGEG5YR AS code_age,
                AGE_GROUP_LABEL AS tranche_age,
                COUNT(*) AS effectif,
                ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
                ROUND(100.0 * AVG(CAST(CHD_MI_BIN AS DOUBLE)), 2) AS pct_cardiovasculaire,
                ROUND(100.0 * AVG(CASE WHEN HAVARTH4 = 1 THEN 1.0 WHEN HAVARTH4 = 2 THEN 0.0 END), 2) AS pct_arthrite,
                ROUND(100.0 * AVG(CASE WHEN ADDEPEV3 = 1 THEN 1.0 WHEN ADDEPEV3 = 2 THEN 0.0 END), 2) AS pct_depression,
                ROUND(100.0 * AVG(CAST(MULTI_MORBIDITY AS DOUBLE)), 2) AS pct_multimorbidite,
                ROUND(AVG(BMI), 2) AS imc_moyen
            FROM brfss
            WHERE _AGEG5YR IS NOT NULL
            GROUP BY _AGEG5YR, AGE_GROUP_LABEL
            ORDER BY _AGEG5YR
            """,
        )

    # 5. Indicateurs par sexe

    if "_SEX" in cols:
        exec_sql(
            "eda_par_sexe",
            "Comparaison démographique par sexe",
            "Comparaison descriptive des indicateurs de santé et habitudes de vie.",
            """
            SELECT
                _SEX AS code_sexe,
                SEX_LABEL AS sexe,
                COUNT(*) AS effectif,
                ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
                ROUND(100.0 * AVG(CAST(CHD_MI_BIN AS DOUBLE)), 2) AS pct_cardiovasculaire,
                ROUND(100.0 * AVG(CASE WHEN ASTHMA3 = 1 THEN 1.0 WHEN ASTHMA3 = 2 THEN 0.0 END), 2) AS pct_asthme,
                ROUND(100.0 * AVG(CASE WHEN ADDEPEV3 = 1 THEN 1.0 WHEN ADDEPEV3 = 2 THEN 0.0 END), 2) AS pct_depression,
                ROUND(100.0 * AVG(CASE WHEN HAVARTH4 = 1 THEN 1.0 WHEN HAVARTH4 = 2 THEN 0.0 END), 2) AS pct_arthrite,
                ROUND(100.0 * AVG(CASE WHEN _TOTINDA = 2 THEN 1.0 WHEN _TOTINDA = 1 THEN 0.0 END), 2) AS pct_sedentaire,
                ROUND(AVG(BMI), 2) AS imc_moyen,
                ROUND(AVG(MENTHLTH), 2) AS jours_mentaux_moy
            FROM brfss
            WHERE _SEX IS NOT NULL
            GROUP BY _SEX, SEX_LABEL
            ORDER BY _SEX
            """,
        )

    # 6. Indicateurs par niveau d'éducation

    if "_EDUCAG" in cols:
        exec_sql(
            "eda_par_education",
            "Association niveau d'éducation et indicateurs de santé",
            "Comparaison descriptive sans interprétation causale.",
            """
            SELECT
                _EDUCAG AS code_education,
                EDUCATION_LABEL AS niveau_education,
                COUNT(*) AS effectif,
                ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
                ROUND(100.0 * AVG(CAST(MULTI_MORBIDITY AS DOUBLE)), 2) AS pct_multimorbidite,
                ROUND(100.0 * AVG(CASE WHEN GENHLTH IN (4, 5) THEN 1.0 WHEN GENHLTH BETWEEN 1 AND 3 THEN 0.0 END), 2) AS pct_sante_passable_mauvaise,
                ROUND(100.0 * AVG(CASE WHEN _SMOKER3 IN (1, 2) THEN 1.0 WHEN _SMOKER3 IN (3, 4) THEN 0.0 END), 2) AS pct_fumeurs,
                ROUND(AVG(BMI), 2) AS imc_moyen
            FROM brfss
            WHERE _EDUCAG IS NOT NULL
            GROUP BY _EDUCAG, EDUCATION_LABEL
            ORDER BY _EDUCAG
            """,
        )

    # 7. Indicateurs par tranche de revenu

    if "_INCOMG1" in cols:
        medcost_expr = (
            "ROUND(100.0 * AVG(CASE WHEN MEDCOST1 = 1 THEN 1.0 WHEN MEDCOST1 = 2 THEN 0.0 END), 2)"
            if "MEDCOST1" in cols
            else "CAST(NULL AS DOUBLE)"
        )

        exec_sql(
            "eda_par_revenu",
            "Association tranche de revenu et indicateurs de santé",
            "Répartition descriptive selon le revenu annuel du foyer.",
            f"""
            SELECT
                _INCOMG1 AS code_revenu,
                INCOME_LABEL AS tranche_revenu,
                COUNT(*) AS effectif,
                ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
                ROUND(100.0 * AVG(CAST(MULTI_MORBIDITY AS DOUBLE)), 2) AS pct_multimorbidite,
                {medcost_expr} AS pct_renoncement_cout,
                ROUND(100.0 * AVG(CASE WHEN GENHLTH IN (4, 5) THEN 1.0 WHEN GENHLTH BETWEEN 1 AND 3 THEN 0.0 END), 2) AS pct_sante_passable_mauvaise,
                ROUND(AVG(MENTHLTH), 2) AS jours_mentaux_moy
            FROM brfss
            WHERE _INCOMG1 IS NOT NULL
            GROUP BY _INCOMG1, INCOME_LABEL
            ORDER BY _INCOMG1
            """,
        )

    # 8. Indicateurs par statut tabagique

    if "_SMOKER3" in cols:
        exec_sql(
            "eda_tabagisme",
            "Associations entre statut tabagique et maladies chroniques",
            "Taux observés selon le statut tabagique.",
            """
            SELECT
                _SMOKER3 AS code_tabac,
                SMOKER_LABEL AS statut_tabac,
                COUNT(*) AS effectif,
                ROUND(100.0 * AVG(CASE WHEN CHCCOPD3 = 1 THEN 1.0 WHEN CHCCOPD3 = 2 THEN 0.0 END), 2) AS pct_bpco,
                ROUND(100.0 * AVG(CAST(CHD_MI_BIN AS DOUBLE)), 2) AS pct_cardiovasculaire,
                ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
                ROUND(100.0 * AVG(CASE WHEN ADDEPEV3 = 1 THEN 1.0 WHEN ADDEPEV3 = 2 THEN 0.0 END), 2) AS pct_depression,
                ROUND(AVG(CHRONIC_COUNT), 2) AS nb_maladies_moy
            FROM brfss
            WHERE _SMOKER3 IS NOT NULL
            GROUP BY _SMOKER3, SMOKER_LABEL
            ORDER BY _SMOKER3
            """,
        )

    # 9. Indicateurs par activité physique

    if "_TOTINDA" in cols:
        exec_sql(
            "eda_activite_physique",
            "Associations entre activité physique et indicateurs de santé",
            "Comparaison descriptive des répondants actifs et sédentaires.",
            """
            SELECT
                _TOTINDA AS code_activite,
                EXER_LABEL AS activite_physique,
                COUNT(*) AS effectif,
                ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
                ROUND(100.0 * AVG(CAST(CHD_MI_BIN AS DOUBLE)), 2) AS pct_cardiovasculaire,
                ROUND(100.0 * AVG(CASE WHEN ADDEPEV3 = 1 THEN 1.0 WHEN ADDEPEV3 = 2 THEN 0.0 END), 2) AS pct_depression,
                ROUND(100.0 * AVG(CASE WHEN GENHLTH IN (4, 5) THEN 1.0 WHEN GENHLTH BETWEEN 1 AND 3 THEN 0.0 END), 2) AS pct_sante_passable_mauvaise,
                ROUND(AVG(BMI), 2) AS imc_moyen,
                ROUND(AVG(PHYSHLTH), 2) AS jours_phys_moy
            FROM brfss
            WHERE _TOTINDA IS NOT NULL
            GROUP BY _TOTINDA, EXER_LABEL
            ORDER BY _TOTINDA
            """,
        )

    # 10. Binge drinking

    if "_RFBING6" in cols:
        exec_sql(
            "eda_alcool_binge",
            "Associations entre binge drinking et indicateurs déclarés",
            "Comparaison descriptive selon la déclaration de binge drinking.",
            """
            SELECT
                _RFBING6 AS code_binge,
                BINGE_DRINK_LABEL AS binge_drinking,
                COUNT(*) AS effectif,
                ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
                ROUND(100.0 * AVG(CASE WHEN ADDEPEV3 = 1 THEN 1.0 WHEN ADDEPEV3 = 2 THEN 0.0 END), 2) AS pct_depression,
                ROUND(100.0 * AVG(CASE WHEN _SMOKER3 IN (1, 2) THEN 1.0 WHEN _SMOKER3 IN (3, 4) THEN 0.0 END), 2) AS pct_fumeurs,
                ROUND(AVG(MENTHLTH), 2) AS jours_mentaux_moy,
                ROUND(AVG(PHYSHLTH), 2) AS jours_phys_moy,
                ROUND(AVG(CHRONIC_COUNT), 2) AS nb_maladies_moy
            FROM brfss
            WHERE _RFBING6 IS NOT NULL
            GROUP BY _RFBING6, BINGE_DRINK_LABEL
            ORDER BY _RFBING6
            """,
        )

    # 11. Catégories d'IMC

    if "_BMI5CAT" in cols:
        hype_expr = (
            "ROUND(100.0 * AVG(CASE WHEN _RFHYPE6 = 2 THEN 1.0 WHEN _RFHYPE6 = 1 THEN 0.0 END), 2)"
            if "_RFHYPE6" in cols
            else "CAST(NULL AS DOUBLE)"
        )

        exec_sql(
            "eda_bmi_categories",
            "Associations entre catégorie d'IMC et maladies chroniques",
            "Taux observés selon les catégories d'IMC.",
            f"""
            SELECT
                _BMI5CAT AS code_imc,
                BMI_CAT_LABEL AS categorie_imc,
                COUNT(*) AS effectif,
                ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pourcentage,
                ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
                ROUND(100.0 * AVG(CAST(CHD_MI_BIN AS DOUBLE)), 2) AS pct_cardiovasculaire,
                {hype_expr} AS pct_hypertension,
                ROUND(AVG(CHRONIC_COUNT), 2) AS nb_maladies_moy
            FROM brfss
            WHERE _BMI5CAT IS NOT NULL
            GROUP BY _BMI5CAT, BMI_CAT_LABEL
            ORDER BY _BMI5CAT
            """,
        )

    # 12. Analyse géographique par État

    if "_STATE" in cols:
        state_pdf = exec_sql(
            "eda_par_etat",
            "Répartition et prévalences déclarées par État / territoire",
            "Agrégation par code FIPS pour cartographie et comparaisons territoriales.",
            """
            SELECT
                _STATE AS code_fips,
                COUNT(*) AS effectif,
                ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
                ROUND(100.0 * AVG(CAST(MULTI_MORBIDITY AS DOUBLE)), 2) AS pct_multimorbidite,
                ROUND(100.0 * AVG(CASE WHEN _BMI5CAT = 4 THEN 1.0 WHEN _BMI5CAT BETWEEN 1 AND 3 THEN 0.0 END), 2) AS pct_obesite,
                ROUND(100.0 * AVG(CASE WHEN _TOTINDA = 2 THEN 1.0 WHEN _TOTINDA = 1 THEN 0.0 END), 2) AS pct_sedentarite,
                ROUND(AVG(BMI), 2) AS imc_moyen
            FROM brfss
            WHERE _STATE IS NOT NULL
            GROUP BY _STATE
            ORDER BY effectif DESC
            """,
        )

        if state_pdf is not None and not state_pdf.empty:
            state_pdf["etat"] = state_pdf["code_fips"].map(
                lambda c: FIPS_STATE_NAMES.get(int(c), f"FIPS {int(c)}")
            )
            state_pdf.to_csv(
                output_dir / "eda_par_etat.csv",
                index=False,
                encoding="utf-8"
            )

    # 13. Score des facteurs de risque

    if "LIFESTYLE_RISK_SCORE" in cols:
        exec_sql(
            "eda_score_risque_mode_vie",
            "Score cumulé de facteurs de risque et multimorbidité",
            "Somme indicative des facteurs de risque comportementaux.",
            """
            SELECT
                LIFESTYLE_RISK_SCORE AS score_risque,
                COUNT(*) AS effectif,
                ROUND(100.0 * AVG(CAST(DIABETES_BIN AS DOUBLE)), 2) AS pct_diabete,
                ROUND(100.0 * AVG(CAST(ANY_CHRONIC AS DOUBLE)), 2) AS pct_au_moins_1_maladie,
                ROUND(100.0 * AVG(CAST(MULTI_MORBIDITY AS DOUBLE)), 2) AS pct_multimorbidite,
                ROUND(AVG(CHRONIC_COUNT), 2) AS nb_maladies_moy,
                ROUND(AVG(PHYSHLTH), 2) AS jours_phys_moy
            FROM brfss
            GROUP BY LIFESTYLE_RISK_SCORE
            ORDER BY LIFESTYLE_RISK_SCORE
            """,
        )

    # Statistiques descriptives

    num_cols = [
        c for c in [
            "BMI", "PHYSHLTH", "MENTHLTH", "POORHLTH",
            "DRINKS_PER_WEEK", "CHRONIC_COUNT",
            "LIFESTYLE_RISK_SCORE"
        ]
        if c in cols
    ]

    if num_cols:
        print("  - Calcul des statistiques descriptives...")
        desc_pdf = df.select(*num_cols).summary(
            "count", "mean", "stddev", "min",
            "25%", "50%", "75%", "max"
        ).toPandas()

        desc_pdf.to_csv(
            output_dir / "stats_descriptives.csv",
            index=False,
            encoding="utf-8"
        )

    # Matrice de corrélation de Pearson

    corr_cols = [
        c for c in [
            "BMI", "PHYSHLTH", "MENTHLTH", "POORHLTH",
            "DRINKS_PER_WEEK", "GENHLTH", "_AGEG5YR",
            "CHRONIC_COUNT", "DIABETES_BIN", "CHD_MI_BIN"
        ]
        if c in cols
    ]

    corr_matrix: Dict[str, Dict[str, float]] = {}

    if len(corr_cols) >= 2:
        print("  - Calcul de la matrice de corrélation de Pearson...")

        for c1 in corr_cols:
            corr_matrix[c1] = {}

            for c2 in corr_cols:
                if c1 == c2:
                    corr_matrix[c1][c2] = 1.0

                elif c2 in corr_matrix and c1 in corr_matrix[c2]:
                    corr_matrix[c1][c2] = corr_matrix[c2][c1]

                else:
                    val = df.stat.corr(c1, c2)
                    corr_matrix[c1][c2] = (
                        round(float(val), 3)
                        if val is not None and val == val
                        else 0.0
                    )

        corr_df = pd.DataFrame(corr_matrix)
        corr_df.to_csv(
            output_dir / "correlation_matrix.csv",
            encoding="utf-8"
        )

    # Échantillon pour visualisation

    if "BMI" in cols and "SEX_LABEL" in cols:
        sample_cols = [
            c for c in [
                "BMI", "SEX_LABEL", "AGE_GROUP_LABEL",
                "GENHLTH_LABEL", "BMI_CAT_LABEL",
                "DIABETES_LABEL", "CHRONIC_COUNT"
            ]
            if c in cols
        ]

        total = df.count()
        frac = min(1.0, 40000 / max(total, 1))

        sample_pdf = (
            df.select(*sample_cols)
            .sample(withReplacement=False, fraction=frac, seed=42)
            .toPandas()
        )

        sample_pdf.to_csv(
            output_dir / "eda_sample_viz.csv",
            index=False,
            encoding="utf-8"
        )

    # Synthèse

    elapsed = round(time.perf_counter() - t0, 2)

    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": elapsed,
        "kpis": kpis,
        "queries_executed": queries_catalog,
        "numeric_columns_described": num_cols,
        "correlation_columns": corr_cols,
        "correlation_matrix": corr_matrix,
        "methodological_note": (
            "Données d'enquête déclaratives CDC BRFSS 2023. "
            "Les résultats représentent des associations statistiques "
            "au sein de la population répondante et ne constituent "
            "ni des liens de causalité ni des diagnostics médicaux."
        ),
    }

    return summary


def run_sql_eda_pipeline(
    input_path: Path = CLEAN_PARQUET_PATH,
    output_dir: Path = EDA_DIR,
    spark: Optional[SparkSession] = None,
) -> dict:
    """Point d'entrée exécutable pour l'EDA Spark SQL."""

    ensure_directories()

    owns_spark = spark is None
    spark = spark or get_spark_session(
        app_name="HealthRisk_SQL_EDA"
    )

    df = None

    try:
        if not input_path.exists():
            raise FileNotFoundError(
                f"Parquet nettoyé introuvable : {input_path}\n"
                "Lancez d'abord : python -m src.clean_data"
            )

        print(
            f"[INFO] Lecture du Parquet nettoyé pour Spark SQL & EDA : "
            f"{input_path}"
        )

        df = spark.read.parquet(str(input_path)).cache()

        summary = run_sql_eda_on_df(
            df,
            spark,
            output_dir=output_dir
        )

        # CORRECTION : gestion des Decimal lors de la conversion JSON
        SQL_SUMMARY_JSON.write_text(
            json.dumps(
                summary,
                indent=2,
                ensure_ascii=False,
                default=_json_converter
            ),
            encoding="utf-8"
        )

        print(
            f"[OK] Analyses Spark SQL & EDA terminées en "
            f"{summary['duration_seconds']:.2f} s\n"
            f"     {len(summary['queries_executed'])} requêtes SQL exécutées\n"
            f"     CSV exportés dans : {output_dir}\n"
            f"     Synthèse : {SQL_SUMMARY_JSON}"
        )

        return summary

    finally:
        if df is not None:
            df.unpersist()

        if owns_spark:
            spark.stop()


if __name__ == "__main__":
    run_sql_eda_pipeline()
