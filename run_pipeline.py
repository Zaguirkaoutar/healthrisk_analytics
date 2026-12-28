# -*- coding: utf-8 -*-
"""
Orchestrateur du pipeline complet de KAWTAR — HealthRisk Analytics (EMSI 2026/2027)

Exécute successivement :
  1. Téléchargement CDC BRFSS 2023 + conversion XPT -> Parquet brut
  2. Inspection distribuée Spark (schéma, dimensions, NULLs, doublons)
  3. Nettoyage / prétraitement + journal d'audit + sauvegarde Parquet optimisé
  4. Analyses distribuées Spark RDD (map, filter, flatMap, reduceByKey, join, aggregate...)
  5. Analyses statistiques Spark SQL & EDA (12 requêtes + corrélations + exports dashboard)

Exemples d'utilisation :
  python run_pipeline.py
  python run_pipeline.py --skip-download
  python run_pipeline.py --input-xpt chemin/vers/LLCP2023.XPT
  python run_pipeline.py --from-step clean
"""

import argparse
import time
from pathlib import Path

from src.clean_data import run_cleaning_pipeline
from src.cleaning_config import RAW_PARQUET_PATH, RAW_XPT_PATH, RAW_ZIP_PATH, ensure_directories
from src.download_data import convert_xpt_to_parquet, download_file, extract_codebook, extract_xpt_from_zip
from src.inspect_data import run_inspection
from src.rdd_analysis import run_rdd_pipeline
from src.spark_session import get_spark_session
from src.sql_eda_analysis import run_sql_eda_pipeline
from src.cleaning_config import (
    CDC_BRFSS_2023_CODEBOOK_ZIP_URL,
    CDC_BRFSS_2023_XPT_ZIP_URL,
    CODEBOOK_ZIP_PATH,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Pipeline complet HealthRisk Analytics (Partie Kaoutar)")
    parser.add_argument("--skip-download", action="store_true", help="Utilise le fichier local déjà téléchargé.")
    parser.add_argument("--with-codebook", action="store_true", help="Télécharge aussi le codebook officiel CDC.")
    parser.add_argument("--input-xpt", type=Path, default=None, help="Chemin vers un LLCP2023.XPT existant.")
    parser.add_argument(
        "--from-step",
        choices=["download", "inspect", "clean", "rdd", "sql"],
        default="download",
        help="Reprendre le pipeline à partir d'une étape précise.",
    )
    args = parser.parse_args()

    ensure_directories()
    t_start = time.perf_counter()
    steps_order = ["download", "inspect", "clean", "rdd", "sql"]
    start_idx = steps_order.index(args.from_step)

    print("=" * 72)
    print("  HEALTHRISK ANALYTICS — PIPELINE KAWTAR (DONNÉES & BIG DATA)")
    print("=" * 72)

    # Étape 1 : Téléchargement et conversion XPT -> Parquet brut
    if start_idx <= 0:
        print("\n[ÉTAPE 1/5] Importation CDC BRFSS 2023 & conversion Parquet brut")
        xpt_path = args.input_xpt or RAW_XPT_PATH
        if not args.skip_download and args.input_xpt is None:
            if not RAW_XPT_PATH.exists():
                if not RAW_ZIP_PATH.exists():
                    download_file(CDC_BRFSS_2023_XPT_ZIP_URL, RAW_ZIP_PATH)
                xpt_path = extract_xpt_from_zip(RAW_ZIP_PATH)
            if args.with_codebook and not CODEBOOK_ZIP_PATH.exists():
                try:
                    download_file(CDC_BRFSS_2023_CODEBOOK_ZIP_URL, CODEBOOK_ZIP_PATH)
                    extract_codebook(CODEBOOK_ZIP_PATH)
                except Exception as exc:
                    print(f"[WARN] Codebook ignoré : {exc}")
        elif not xpt_path.exists() and RAW_ZIP_PATH.exists():
            xpt_path = extract_xpt_from_zip(RAW_ZIP_PATH)

        if not RAW_PARQUET_PATH.exists() or args.input_xpt is not None:
            convert_xpt_to_parquet(xpt_path=xpt_path, parquet_path=RAW_PARQUET_PATH)
        else:
            print(f"[INFO] Parquet brut déjà présent : {RAW_PARQUET_PATH} (conversion ignorée)")

    # Partage d'une seule SparkSession pour les étapes Spark (plus rapide !)
    spark = get_spark_session(app_name="HealthRiskAnalytics_Kaoutar_Pipeline")
    try:
        if start_idx <= 1:
            print("\n[ÉTAPE 2/5] Inspection distribuée Spark")
            run_inspection(spark=spark)

        if start_idx <= 2:
            print("\n[ÉTAPE 3/5] Nettoyage, audit des règles & export Parquet final")
            run_cleaning_pipeline(spark=spark)

        if start_idx <= 3:
            print("\n[ÉTAPE 4/5] Traitements distribués Apache Spark RDD")
            run_rdd_pipeline(spark=spark)

        if start_idx <= 4:
            print("\n[ÉTAPE 5/5] Analyses statistiques Spark SQL & EDA")
            run_sql_eda_pipeline(spark=spark)
    finally:
        spark.stop()

    elapsed = time.perf_counter() - t_start
    print("\n" + "=" * 72)
    print(f"  PIPELINE TERMINÉ AVEC SUCCÈS EN {elapsed:.1f} s !")
    print("  Lancez maintenant le tableau de bord :")
    print("    streamlit run dashboard/app.py")
    print("=" * 72)


if __name__ == "__main__":
    main()
