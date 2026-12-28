# -*- coding: utf-8 -*-
"""
Tests unitaires de la logique de nettoyage, RDD et Spark SQL de Kaoutar.
Utilise un mini jeu de test synthétique EN MÉMOIRE uniquement (strictement
réservé aux tests automatisés pytest, jamais sauvegardé comme donnée réelle).

Exécution :
    pytest -v
"""

import pytest
import src.advanced_config  # noqa: F401 — active le shim distutils (Python 3.12 + PySpark 3.5)
from pyspark.sql import SparkSession

from src.clean_data import clean_brfss_dataframe
from src.rdd_analysis import run_rdd_analyses_on_df
from src.sql_eda_analysis import run_sql_eda_on_df


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("HealthRisk_UnitTests")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_cleaning_rules_and_derived_columns(spark):
    # Mini jeu de test synthétique (4 lignes dont 1 doublon SEQNO et des codes spéciaux CDC)
    rows = [
        # (SEQNO, _STATE, GENHLTH, PHYSHLTH, MENTHLTH, POORHLTH, DIABETE4, CVDINFR4, CVDCRHD4, _MICHD,
        #  ASTHMA3, CHCCOPD3, HAVARTH4, ADDEPEV3, _SMOKER3, _TOTINDA, _DRNKWK2, _RFDRHV8, _RFBING6,
        #  _BMI5, _BMI5CAT, _AGEG5YR, _SEX, _EDUCAG, _INCOMG1, MEDCOST1, _RFHYPE6)
        (1, 6, 2, 88, 77, 99, 1, 2, 2, 2, 2, 2, 1, 2, 4, 1, 0, 1, 1, 2650, 3, 7, 1, 4, 5, 2, 1),
        (2, 48, 4, 10, 5, 35, 3, 1, 2, 1, 1, 1, 1, 1, 1, 2, 99900, 2, 2, 3200, 4, 10, 2, 2, 2, 1, 2),
        (3, 6, 9, 0, 88, 88, 2, 2, 2, 2, 2, 2, 2, 2, 9, 2, 350, 1, 1, 9500, 4, 14, 2, 3, 9, 2, 9),
        # Même SEQNO=1 mais dans un AUTRE État (_STATE=48) -> DOIT être conservé !
        (1, 48, 3, 2, 0, 0, 3, 2, 2, 2, 2, 2, 2, 2, 4, 1, 100, 1, 1, 2500, 3, 6, 2, 4, 5, 2, 1),
        # Doublon exact sur (_STATE=6, SEQNO=1) -> DOIT être supprimé
        (1, 6, 2, 88, 77, 99, 1, 2, 2, 2, 2, 2, 1, 2, 4, 1, 0, 1, 1, 2650, 3, 7, 1, 4, 5, 2, 1),
    ]
    cols = [
        "SEQNO", "_STATE", "GENHLTH", "PHYSHLTH", "MENTHLTH", "POORHLTH",
        "DIABETE4", "CVDINFR4", "CVDCRHD4", "_MICHD", "ASTHMA3", "CHCCOPD3",
        "HAVARTH4", "ADDEPEV3", "_SMOKER3", "_TOTINDA", "_DRNKWK2", "_RFDRHV8", "_RFBING6",
        "_BMI5", "_BMI5CAT", "_AGEG5YR", "_SEX", "_EDUCAG", "_INCOMG1", "MEDCOST1", "_RFHYPE6",
    ]
    raw_df = spark.createDataFrame(rows, schema=cols)
    clean_df, audit = clean_brfss_dataframe(raw_df)

    # Doublon exact (_STATE=6, SEQNO=1) supprimé : 5 -> 4 lignes (SEQNO=1/_STATE=48 conservé)
    assert audit["rows_before"] == 5
    assert audit["rows_after"] == 4
    assert audit["duplicates_removed"] == 1

    data = {(r["_STATE"], r["SEQNO"]): r.asDict() for r in clean_df.collect()}

    # Vérifie que SEQNO=1 existe bien pour les deux États (6 et 48)
    assert (6, 1) in data
    assert (48, 1) in data

    # Vérifie recodage 88 -> 0, 77/99 -> NULL, BMI/100, DIABETES_BIN
    assert data[(6, 1)]["PHYSHLTH"] == 0
    assert data[(6, 1)]["MENTHLTH"] is None
    assert data[(6, 1)]["POORHLTH"] is None
    assert data[(6, 1)]["BMI"] == 26.5
    assert data[(6, 1)]["DIABETES_BIN"] == 1
    assert data[(6, 1)]["CHRONIC_COUNT"] == 2  # diabète + arthrite
    assert data[(6, 1)]["MULTI_MORBIDITY"] == 1

    # Vérifie valeurs incohérentes / codes spéciaux : POORHLTH=35 -> NULL, _DRNKWK2=99900 -> NULL
    assert data[(48, 2)]["POORHLTH"] is None
    assert data[(48, 2)]["_DRNKWK2"] is None
    assert data[(48, 2)]["DRINKS_PER_WEEK"] is None
    assert data[(48, 2)]["DIABETES_BIN"] == 0
    assert data[(48, 2)]["CHD_MI_BIN"] == 1

    # Vérifie conversion _DRNKWK2 -> DRINKS_PER_WEEK (350 / 100 = 3.5)
    assert data[(6, 3)]["DRINKS_PER_WEEK"] == 3.5

    # Vérifie codes spéciaux : GENHLTH=9, _SMOKER3=9, _AGEG5YR=14, _INCOMG1=9, BMI=95 -> NULL
    assert data[(6, 3)]["GENHLTH"] is None
    assert data[(6, 3)]["_SMOKER3"] is None
    assert data[(6, 3)]["_AGEG5YR"] is None
    assert data[(6, 3)]["_INCOMG1"] is None
    assert data[(6, 3)]["BMI"] is None
    assert data[(6, 3)]["DIABETES_BIN"] is None  # grossesse seule exclue de la cible binaire


def test_rdd_and_sql_pipelines(spark, tmp_path):
    rows = [
        (1, 6, 2, 0, 2, 0, 1, 2, 2, 2, 2, 2, 1, 2, 4, 1, 0, 1, 1, 2400, 2, 5, 1, 4, 5, 2, 1),
        (2, 48, 4, 12, 8, 5, 3, 1, 2, 1, 1, 1, 1, 1, 1, 2, 1400, 2, 2, 3300, 4, 10, 2, 2, 2, 1, 2),
        (3, 6, 3, 3, 0, 0, 3, 2, 2, 2, 2, 2, 2, 2, 3, 1, 200, 1, 1, 2700, 3, 8, 2, 3, 4, 2, 1),
    ]
    cols = [
        "SEQNO", "_STATE", "GENHLTH", "PHYSHLTH", "MENTHLTH", "POORHLTH",
        "DIABETE4", "CVDINFR4", "CVDCRHD4", "_MICHD", "ASTHMA3", "CHCCOPD3",
        "HAVARTH4", "ADDEPEV3", "_SMOKER3", "_TOTINDA", "_DRNKWK2", "_RFDRHV8", "_RFBING6",
        "_BMI5", "_BMI5CAT", "_AGEG5YR", "_SEX", "_EDUCAG", "_INCOMG1",
        "MEDCOST1", "_RFHYPE6",
    ]
    clean_df, _ = clean_brfss_dataframe(spark.createDataFrame(rows, schema=cols))

    rdd_res = run_rdd_analyses_on_df(clean_df, spark)
    assert rdd_res["total_records"] == 3
    assert rdd_res["distinct_states_count"] == 2
    assert len(rdd_res["chronic_cooccurrence_pairs"]) >= 1
    assert rdd_res["bmi_stats_aggregate"]["count"] == 3

    sql_res = run_sql_eda_on_df(clean_df, spark, output_dir=tmp_path)
    assert sql_res["kpis"]["total_repondants"] == 3
    assert len(sql_res["queries_executed"]) >= 10
    assert (tmp_path / "kpi_globaux.csv").exists()
    assert (tmp_path / "correlation_matrix.csv").exists()
