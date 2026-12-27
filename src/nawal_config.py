# -*- coding: utf-8 -*-
"""
Configuration centralisée — Partie NAWAL (MLlib, Clustering, GraphX, Streaming).

Ce module est totalement indépendant des scripts de Kawtar :
  - Ne modifie aucun fichier existant de Kawtar.
  - Gère le choix explicite entre :
      * "synthetic" : données synthétiques provisoires (en mémoire, jamais enregistrées
        comme vrai fichier BRFSS).
      * "brfss"     : fichier Parquet réel produit par Kawtar
        (`data/processed/brfss2023_clean.parquet`).
  - Centralise les règles anti-fuite de données (data leakage) par variable cible.
  - Centralise la configuration Spark locale compatible Windows 11 / Python 3.12 /
    PySpark 3.5.10 / Java 17 (correction du hostname avec underscore et conflit SPARK_HOME).
"""

import os
import sys
import types
from pathlib import Path
from typing import Dict, List, Set


def ensure_distutils_compat() -> None:
    """
    Python 3.12 a retiré `distutils` de la bibliothèque standard, alors que
    PySpark 3.5.10 importe `from distutils.version import LooseVersion` dans
    `pyspark.ml.image`. On fournit un shim minimal basé sur `packaging.version`
    (déjà installé dans .venv) uniquement si `distutils` est absent.
    """
    try:
        import distutils.version  # noqa: F401
        return
    except ModuleNotFoundError:
        pass

    from packaging.version import Version as _PkgVersion

    class _LooseVersion:
        def __init__(self, vstring: str = ""):
            self.vstring = str(vstring)
            self._ver = _PkgVersion(self.vstring)

        def __repr__(self) -> str:
            return f"LooseVersion ('{self.vstring}')"

        def __eq__(self, other) -> bool:
            return self._ver == (other._ver if isinstance(other, _LooseVersion) else _PkgVersion(str(other)))

        def __lt__(self, other) -> bool:
            return self._ver < (other._ver if isinstance(other, _LooseVersion) else _PkgVersion(str(other)))

        def __le__(self, other) -> bool:
            return self._ver <= (other._ver if isinstance(other, _LooseVersion) else _PkgVersion(str(other)))

        def __gt__(self, other) -> bool:
            return self._ver > (other._ver if isinstance(other, _LooseVersion) else _PkgVersion(str(other)))

        def __ge__(self, other) -> bool:
            return self._ver >= (other._ver if isinstance(other, _LooseVersion) else _PkgVersion(str(other)))

    distutils_mod = types.ModuleType("distutils")
    version_mod = types.ModuleType("distutils.version")
    version_mod.LooseVersion = _LooseVersion
    distutils_mod.version = version_mod
    sys.modules.setdefault("distutils", distutils_mod)
    sys.modules.setdefault("distutils.version", version_mod)


# Activé automatiquement dès l'import de nawal_config sur Python 3.12+
ensure_distutils_compat()

# ---------------------------------------------------------------------------
# Chemins du projet (dérivés dynamiquement, pas de chemins codés en dur)
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = PROJECT_ROOT / "data"
PROCESSED_DIR = DATA_DIR / "processed"
BRFSS_CLEAN_PARQUET = PROCESSED_DIR / "brfss2023_clean.parquet"

REPORTS_DIR = PROJECT_ROOT / "reports"
NAWAL_REPORTS_DIR = REPORTS_DIR / "nawal"
NAWAL_GRAPHX_INPUT_BASE = NAWAL_REPORTS_DIR / "graphx_input"
NAWAL_GRAPHX_OUTPUT_BASE = NAWAL_REPORTS_DIR / "graphx_output"
NAWAL_STREAMING_REPORTS_DIR = NAWAL_REPORTS_DIR / "streaming"

NAWAL_STREAMING_DATA_DIR = DATA_DIR / "nawal_streaming"
NAWAL_STREAMING_INPUT_DIR = NAWAL_STREAMING_DATA_DIR / "input"
NAWAL_STREAMING_CHECKPOINT_DIR = NAWAL_STREAMING_DATA_DIR / "checkpoint"

NAWAL_GRAPHX_MODULE_DIR = PROJECT_ROOT / "src" / "nawal_graphx"

# Artefacts JSON/CSV nommés avec le suffixe de la source (`synthetic` ou `brfss`)
# afin de ne jamais mélanger ni confondre résultats de test et résultats réels.
def get_ml_report_path(source_tag: str, target_col: str = "DIABETES_BIN") -> Path:
    return NAWAL_REPORTS_DIR / f"ml_results_{target_col.lower()}_{source_tag}.json"


def get_clustering_report_path(source_tag: str) -> Path:
    return NAWAL_REPORTS_DIR / f"clustering_results_{source_tag}.json"


def get_graphx_input_dir(source_tag: str) -> Path:
    return NAWAL_GRAPHX_INPUT_BASE / source_tag


def get_graphx_output_dir(source_tag: str) -> Path:
    return NAWAL_GRAPHX_OUTPUT_BASE / source_tag


STREAMING_METRICS_JSON = NAWAL_STREAMING_REPORTS_DIR / "streaming_metrics.json"
STREAMING_WINDOWS_CSV = NAWAL_STREAMING_REPORTS_DIR / "streaming_windows.csv"
STREAMING_AGE_CSV = NAWAL_STREAMING_REPORTS_DIR / "streaming_by_age.csv"
STREAMING_EVENTS_CSV = NAWAL_STREAMING_REPORTS_DIR / "streaming_recent_events.csv"

# Démo temps réel "Montre connectée" (données synthétiques locales, sans Kafka)
NAWAL_WEARABLE_INPUT_DIR = NAWAL_STREAMING_DATA_DIR / "wearable_input"
NAWAL_WEARABLE_CHECKPOINT_DIR = NAWAL_STREAMING_DATA_DIR / "wearable_checkpoint"
WEARABLE_LATEST_JSON = NAWAL_STREAMING_REPORTS_DIR / "wearable_latest.json"
WEARABLE_WINDOWS_CSV = NAWAL_STREAMING_REPORTS_DIR / "wearable_windows.csv"
WEARABLE_HISTORY_CSV = NAWAL_STREAMING_REPORTS_DIR / "wearable_history.csv"


def ensure_nawal_directories() -> None:
    """Crée les répertoires de travail propres à Nawal (ne touche pas à data/processed)."""
    for folder in [
        NAWAL_REPORTS_DIR,
        NAWAL_GRAPHX_INPUT_BASE,
        NAWAL_GRAPHX_OUTPUT_BASE,
        NAWAL_STREAMING_REPORTS_DIR,
        NAWAL_STREAMING_DATA_DIR,
        NAWAL_STREAMING_INPUT_DIR,
        NAWAL_STREAMING_CHECKPOINT_DIR,
        NAWAL_WEARABLE_INPUT_DIR,
        NAWAL_WEARABLE_CHECKPOINT_DIR,
    ]:
        folder.mkdir(parents=True, exist_ok=True)


# ---------------------------------------------------------------------------
# Variables candidates & cibles ML (conformes au codebook CDC BRFSS 2023
# et à docs/handoff_nawal.md)
# ---------------------------------------------------------------------------
DEFAULT_TARGET_COL = "DIABETES_BIN"

SUPPORTED_TARGETS: Dict[str, str] = {
    "DIABETES_BIN": "Diabète déclaré (binaire strict : 1=Oui, 0=Non ; grossesse/pré-diabète exclus)",
    "CHD_MI_BIN": "Maladie coronarienne / infarctus (_MICHD : 1=Oui, 0=Non)",
    "MULTI_MORBIDITY": "Multimorbidité déclarée (1 = ≥ 2 maladies chroniques, 0 = 0 ou 1)",
}

# Variables explicatives numériques et catégorielles recommandées
DEFAULT_NUMERIC_FEATURES: List[str] = [
    "BMI",
    "PHYSHLTH",
    "MENTHLTH",
    "POORHLTH",
    "DRINKS_PER_WEEK",
]

DEFAULT_CATEGORICAL_FEATURES: List[str] = [
    "_AGEG5YR",
    "_SEX",
    "_IMPRACE",
    "_EDUCAG",
    "_INCOMG1",
    "GENHLTH",
    "_SMOKER3",
    "_TOTINDA",
    "_RFDRHV8",
    "_RFBING6",
    "_RFHYPE6",
    "_RFCHOL3",
    "CHECKUP1",
    "MEDCOST1",
    "MARITAL",
]

# Variables pour le clustering K-Means (exploration de profils comportementaux & santé)
# NB : on exclut volontairement les labels diagnostiques cibles pour l'ajustement
# des clusters ; ils ne sont résumés qu'a posteriori à titre descriptif.
DEFAULT_CLUSTERING_FEATURES: List[str] = [
    "BMI",
    "PHYSHLTH",
    "MENTHLTH",
    "POORHLTH",
    "DRINKS_PER_WEEK",
    "_AGEG5YR",
    "GENHLTH",
    "_SMOKER3",
    "_TOTINDA",
]

# Colonnes de maladies chroniques binaires (pour analyse de graphe de co-occurrences)
CHRONIC_CONDITION_COLS: Dict[str, str] = {
    "DIABETES_BIN": "Diabète",
    "CVDINFR4": "Infarctus du myocarde",
    "CVDCRHD4": "Maladie coronarienne",
    "CVDSTRK3": "AVC",
    "ASTHMA3": "Asthme",
    "CHCSCNC1": "Cancer de la peau",
    "CHCOCNC1": "Autre cancer",
    "CHCCOPD3": "BPCO / Bronchite chronique",
    "HAVARTH4": "Arthrite",
    "ADDEPEV3": "Trouble dépressif",
    "CHCKDNY2": "Maladie rénale",
}

# Facteurs de risque binaires additionnels pouvant enrichir le graphe
RISK_FACTOR_NODES: Dict[str, tuple] = {
    "_RFHYPE6": (2, "Hypertension déclarée"),
    "_RFCHOL3": (2, "Cholestérol élevé déclaré"),
    "_TOTINDA": (2, "Sédentarité (aucun exercice 30j)"),
    "_BMI5CAT": (4, "Obésité (IMC ≥ 30)"),
    "_RFDRHV8": (2, "Alcool excessif"),
    "_RFBING6": (2, "Binge drinking"),
}

# ---------------------------------------------------------------------------
# Règles strictes anti-fuite de données (data leakage) par cible
# ---------------------------------------------------------------------------
LEAKAGE_EXCLUSIONS: Dict[str, Set[str]] = {
    "DIABETES_BIN": {
        "DIABETES_BIN",
        "DIABETE4",
        "DIABETES_LABEL",
        "CHRONIC_COUNT",
        "ANY_CHRONIC",
        "MULTI_MORBIDITY",
    },
    "CHD_MI_BIN": {
        "CHD_MI_BIN",
        "_MICHD",
        "CVDINFR4",
        "CVDCRHD4",
        "CHRONIC_COUNT",
        "ANY_CHRONIC",
        "MULTI_MORBIDITY",
    },
    "MULTI_MORBIDITY": {
        "MULTI_MORBIDITY",
        "CHRONIC_COUNT",
        "ANY_CHRONIC",
        "DIABETES_BIN",
        "DIABETE4",
        "DIABETES_LABEL",
        "CHD_MI_BIN",
        "_MICHD",
        "CVDINFR4",
        "CVDCRHD4",
        "CVDSTRK3",
        "ASTHMA3",
        "CHCSCNC1",
        "CHCOCNC1",
        "CHCCOPD3",
        "HAVARTH4",
        "ADDEPEV3",
        "CHCKDNY2",
    },
}

# Identifiants / pondérations / métadonnées jamais utilisés comme features ML
NON_FEATURE_COLS: Set[str] = {
    "SEQNO",
    "_STATE",
    "IMONTH",
    "IDAY",
    "IYEAR",
    "DISPCODE",
    "_LLCPWT",
    "_BMI5",
    "_BMI5CAT",
    "_DRNKWK2",
    "LIFESTYLE_RISK_SCORE",  # Dérivée de _SMOKER3/_TOTINDA/_RFDRHV8/_BMI5CAT/_RFHYPE6
}

# Dictionnaires de libellés français (réutilisés pour le dashboard et le streaming)
LABELS_AGEG5YR: Dict[int, str] = {
    1: "18-24 ans",
    2: "25-29 ans",
    3: "30-34 ans",
    4: "35-39 ans",
    5: "40-44 ans",
    6: "45-49 ans",
    7: "50-54 ans",
    8: "55-59 ans",
    9: "60-64 ans",
    10: "65-69 ans",
    11: "70-74 ans",
    12: "75-79 ans",
    13: "80 ans et +",
}

LABELS_GENHLTH: Dict[int, str] = {
    1: "Excellente",
    2: "Très bonne",
    3: "Bonne",
    4: "Passable",
    5: "Mauvaise",
}

FEATURE_LABELS_FR: Dict[str, str] = {
    "BMI": "IMC (kg/m²)",
    "PHYSHLTH": "Jours mauvaise santé physique",
    "MENTHLTH": "Jours mauvaise santé mentale",
    "POORHLTH": "Jours activités limitées",
    "DRINKS_PER_WEEK": "Verres d'alcool / semaine",
    "_AGEG5YR": "Tranche d'âge",
    "_SEX": "Sexe",
    "_IMPRACE": "Catégorie ethno-raciale",
    "_EDUCAG": "Niveau d'éducation",
    "_INCOMG1": "Tranche de revenu",
    "GENHLTH": "Santé générale perçue",
    "_SMOKER3": "Statut tabagique",
    "_TOTINDA": "Activité physique (30j)",
    "_RFDRHV8": "Consommation excessive d'alcool",
    "_RFBING6": "Binge drinking",
    "_RFHYPE6": "Hypertension déclarée",
    "_RFCHOL3": "Cholestérol élevé déclaré",
    "CHECKUP1": "Dernier bilan de santé",
    "MEDCOST1": "Renoncement pour coût médical",
    "MARITAL": "Statut marital",
}

# ---------------------------------------------------------------------------
# Avertissements méthodologiques standardisés
# ---------------------------------------------------------------------------
DISCLAIMER_SURVEY = (
    "Données d'enquête déclarative (CDC BRFSS 2023) : les résultats décrivent des "
    "associations statistiques expérimentales. Ils ne prouvent aucune causalité et "
    "ne constituent ni un diagnostic médical ni une recommandation clinique."
)

DISCLAIMER_SYNTHETIC = (
    "DONNÉES SYNTHÉTIQUES DE DÉMONSTRATION : ces résultats ont été calculés sur un "
    "jeu de données synthétique provisoire (utilisé uniquement pour développer et tester "
    "les algorithmes avant la livraison du fichier Parquet BRFSS 2023 de Kawtar). "
    "Ils ne représentent PAS des résultats réels de l'enquête CDC BRFSS."
)

DISCLAIMER_STREAMING = (
    "FLUX SYNTHÉTIQUE SIMULÉ : les événements traités par Spark Structured Streaming "
    "sont générés artificiellement en local à des fins pédagogiques. Il ne s'agit "
    "en aucun cas d'un flux médical réel ni de mesures de patients."
)

DISCLAIMER_WEARABLE = (
    "DONNÉES 100 % SYNTHÉTIQUES (SIMULATION MONTRE CONNECTÉE) : les fréquences cardiaques, "
    "taux de SpO2, pas et activités sont générés artificiellement pour des participants fictifs. "
    "Les alertes de seuil sont purement pédagogiques et NE constituent PAS un diagnostic médical."
)

# ---------------------------------------------------------------------------
# Création sécurisée de SparkSession pour Nawal (sans modifier src/spark_session.py)
# ---------------------------------------------------------------------------
KNOWN_JDK17_PATHS = [
    r"C:\Users\huawe\AppData\Local\Programs\Eclipse Adoptium\jdk-17.0.17.10-hotspot",
    r"C:\Program Files\Eclipse Adoptium\jdk-17",
    r"C:\Program Files\Java\jdk-17",
]


def _ensure_compatible_runtime_env() -> None:
    """
    Prépare les variables d'environnement locales du processus courant pour PySpark 3.5.10 :
      - Force PYSPARK_PYTHON et PYSPARK_DRIVER_PYTHON vers sys.executable (.venv).
      - Détecte si SPARK_HOME pointe vers une autre version majeure (ex. Spark 4.x) et la
        neutralise dans le processus courant pour utiliser le PySpark 3.5.10 du .venv.
      - Bascule JAVA_HOME vers un JDK 17 existant si le JAVA_HOME actif est Java 8.
    """
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark_home = os.environ.get("SPARK_HOME", "")
    if spark_home and ("spark-4" in spark_home.lower() or not Path(spark_home).exists()):
        os.environ.pop("SPARK_HOME", None)

    java_home = os.environ.get("JAVA_HOME", "")
    if "jdk-8" in java_home.lower() or "1.8" in java_home:
        for candidate in KNOWN_JDK17_PATHS:
            if Path(candidate, "bin", "java.exe").exists():
                os.environ["JAVA_HOME"] = candidate
                os.environ["PATH"] = f"{Path(candidate, 'bin')};{os.environ.get('PATH', '')}"
                break


def get_nawal_spark_session(
    app_name: str = "HealthRiskAnalytics_Nawal",
    master: str = "local[2]",
    driver_memory: str = "2g",
    shuffle_partitions: str = "8",
):
    """
    Crée ou récupère une SparkSession locale stable sous Windows 11.
    Inclut `spark.driver.host=127.0.0.1` et `spark.driver.bindAddress=127.0.0.1`
    pour éviter l'erreur `Invalid Spark URL` lorsque le nom d'hôte Windows
    contient un caractère underscore (`_`).
    """
    _ensure_compatible_runtime_env()
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
