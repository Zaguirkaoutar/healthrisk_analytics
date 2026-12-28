# -*- coding: utf-8 -*-
"""
Configuration centralisée du projet HealthRisk Analytics (Partie Kaoutar).
Référence officielle : CDC BRFSS 2023 (LLCP2023.XPT)
https://www.cdc.gov/brfss/annual_data/annual_2023.html
"""

from pathlib import Path

# ---------------------------------------------------------------------------
# Chemins du projet (stockage local — HDFS non retenu dans la version finale)
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
INTERMEDIATE_DIR = DATA_DIR / "intermediate"
PROCESSED_DIR = DATA_DIR / "processed"
REPORTS_DIR = PROJECT_ROOT / "reports"
EDA_DIR = REPORTS_DIR / "eda"
DOCS_DIR = PROJECT_ROOT / "docs"

# Fichiers clés
RAW_ZIP_PATH = RAW_DIR / "LLCP2023XPT.zip"
RAW_XPT_PATH = RAW_DIR / "LLCP2023.XPT"
CODEBOOK_ZIP_PATH = RAW_DIR / "codebook23_llcp-v2-508.zip"
RAW_PARQUET_PATH = INTERMEDIATE_DIR / "brfss2023_raw.parquet"
CLEAN_PARQUET_PATH = PROCESSED_DIR / "brfss2023_clean.parquet"

INSPECTION_JSON = REPORTS_DIR / "inspection_report.json"
INSPECTION_MD = REPORTS_DIR / "inspection_summary.md"
CLEANING_AUDIT_JSON = REPORTS_DIR / "cleaning_audit_log.json"
CLEANING_AUDIT_MD = REPORTS_DIR / "cleaning_audit_log.md"
RDD_RESULTS_JSON = REPORTS_DIR / "rdd_results.json"
SQL_SUMMARY_JSON = REPORTS_DIR / "sql_eda_summary.json"
STORAGE_BENCHMARK_JSON = REPORTS_DIR / "storage_benchmark.json"

# ---------------------------------------------------------------------------
# Source officielle CDC BRFSS 2023
# ---------------------------------------------------------------------------
CDC_BRFSS_2023_PAGE = "https://www.cdc.gov/brfss/annual_data/annual_2023.html"
CDC_BRFSS_2023_XPT_ZIP_URL = (
    "https://www.cdc.gov/brfss/annual_data/2023/files/LLCP2023XPT.zip"
)
CDC_BRFSS_2023_CODEBOOK_ZIP_URL = (
    "https://www.cdc.gov/brfss/annual_data/2023/zip/codebook23_llcp-v2-508.zip"
)

# Volume annoncé dans le cahier des charges / CDC
EXPECTED_ROWS = 433_323
EXPECTED_COLS_MIN = 340  # ~345-350 selon la version du fichier LLCP2023

# ---------------------------------------------------------------------------
# Sélection et règles de nettoyage basées sur le Codebook CDC BRFSS 2023
# ---------------------------------------------------------------------------
# Chaque entrée peut accepter des noms alternatifs si le fichier varie légèrement
VARIABLE_ALIASES = {
    "PRIMINS1": ["PRIMINS1", "PRIMINSR"],
    "CHCSCNC1": ["CHCSCNC1", "CHCSCNCR"],
    "CHCOCNC1": ["CHCOCNC1", "CHCOCNCR"],
    "HAVARTH4": ["HAVARTH4", "HAVARTH5"],
    "CHCKDNY2": ["CHCKDNY2", "CHCKDNY1"],
    "DIABETE4": ["DIABETE4", "DIABETE3"],
    "_RFDRHV8": ["_RFDRHV8", "_RFDRHV7"],
    "_RFHYPE6": ["_RFHYPE6", "_RFHYPE5"],
    "_RFCHOL3": ["_RFCHOL3", "_RFCHOL2"],
    "_INCOMG1": ["_INCOMG1", "_INCOMG"],
    "_SEX": ["_SEX", "SEXVAR"],
}

# Colonnes sélectionnées pour l'analyse décisionnelle et le handoff ML (Nawal)
SELECTED_VARIABLES = [
    # Identifiants, temps, géographie et pondération
    "_STATE",
    "SEQNO",
    "IMONTH",
    "IDAY",
    "IYEAR",
    "DISPCODE",
    "_LLCPWT",
    # État de santé général et jours de mauvaise santé (30 derniers jours)
    "GENHLTH",
    "PHYSHLTH",
    "MENTHLTH",
    "POORHLTH",
    # Maladies chroniques déclarées (variables de base et calculées)
    "DIABETE4",
    "CVDINFR4",
    "CVDCRHD4",
    "CVDSTRK3",
    "_MICHD",
    "ASTHMA3",
    "CHCSCNC1",
    "CHCOCNC1",
    "CHCCOPD3",
    "HAVARTH4",
    "ADDEPEV3",
    "CHCKDNY2",
    "_RFHYPE6",
    "_RFCHOL3",
    # Mode de vie et comportements de santé
    "_SMOKER3",
    "SMOKE100",
    "USENOW3",
    "EXERANY2",
    "_TOTINDA",
    "ALCDAY4",
    "_DRNKWK2",
    "_RFDRHV8",
    "_RFBING6",
    # Anthropométrie
    "_BMI5",
    "_BMI5CAT",
    "WEIGHT2",
    "HEIGHT3",
    # Démographie et accès aux soins
    "_AGEG5YR",
    "_SEX",
    "_IMPRACE",
    "_EDUCAG",
    "_INCOMG1",
    "MARITAL",
    "PRIMINS1",
    "CHECKUP1",
    "MEDCOST1",
    "PERSDOC3",
]

# Variables de comptage en jours (0-30) où 88 = Aucun jour (0), 77 = Ne sait pas, 99 = Refus
DAY_COUNT_VARS = {
    "PHYSHLTH": {"zero_codes": [88], "missing_codes": [77, 99], "valid_min": 0, "valid_max": 30},
    "MENTHLTH": {"zero_codes": [88], "missing_codes": [77, 99], "valid_min": 0, "valid_max": 30},
    "POORHLTH": {"zero_codes": [88], "missing_codes": [77, 99], "valid_min": 0, "valid_max": 30},
}

# Variables numériques continues avec codes spéciaux / plages de validité
# Note : SLEPTIM1 n'est pas présent dans le tronc commun CDC BRFSS 2023.
# _DRNKWK2 comporte 2 décimales implicites (divisé par 100.0 -> DRINKS_PER_WEEK).
NUMERIC_RANGE_VARS = {
    "_DRNKWK2": {"missing_codes": [99900], "valid_min": 0, "valid_max": 98999},
}

# Variables catégorielles à 1 chiffre où 7 = Ne sait pas, 9 = Refus
CAT_MISSING_7_9 = [
    "GENHLTH",
    "DIABETE4",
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
    "SMOKE100",
    "USENOW3",
    "EXERANY2",
    "CHECKUP1",
    "MEDCOST1",
    "PERSDOC3",
    "MARITAL",
]

# Variables calculées (préfixe _) où 9 = Ne sait pas / Refus / Manquant
CALC_MISSING_9 = [
    "_RFHYPE6",
    "_RFCHOL3",
    "_SMOKER3",
    "_TOTINDA",
    "_RFDRHV8",
    "_RFBING6",
    "_EDUCAG",
    "_INCOMG1",
]

# Variables avec codes spéciaux spécifiques
SPECIAL_MISSING_CODES = {
    "_AGEG5YR": [14],      # 14 = Don't know / Refused / Missing
    "_MICHD": [7, 9],      # Calculée : 1 = Oui (MI ou CHD), 2 = Non
    "PRIMINS1": [77, 99],  # 77 = Ne sait pas, 99 = Refus
    "ALCDAY4": [777, 999], # 888 = Aucun verre (traité séparément)
    "WEIGHT2": [7777, 9999],
    "HEIGHT3": [7777, 9999],
    "CHECKUP1": [7, 9],
}

# Variables maladies chroniques binaires (1 = Oui, 2 = Non) utilisées pour le score de multimorbidité
CHRONIC_BINARY_VARS = {
    "CVDINFR4": "Infarctus du myocarde",
    "CVDCRHD4": "Maladie coronarienne / Angine",
    "CVDSTRK3": "AVC",
    "ASTHMA3": "Asthme",
    "CHCSCNC1": "Cancer de la peau",
    "CHCOCNC1": "Autre cancer",
    "CHCCOPD3": "BPCO / Bronchite chronique",
    "HAVARTH4": "Arthrite",
    "ADDEPEV3": "Trouble dépressif",
    "CHCKDNY2": "Maladie rénale",
}

# ---------------------------------------------------------------------------
# Dictionnaires de libellés français pour le tableau de bord et l'EDA
# ---------------------------------------------------------------------------
LABELS_GENHLTH = {
    1: "Excellente",
    2: "Très bonne",
    3: "Bonne",
    4: "Passable",
    5: "Mauvaise",
}

LABELS_SEX = {
    1: "Homme",
    2: "Femme",
}

LABELS_AGEG5YR = {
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

LABELS_EDUCAG = {
    1: "Sans diplôme secondaire",
    2: "Diplôme secondaire (Lycée)",
    3: "Études supérieures partielles",
    4: "Diplômé universitaire / technique",
}

LABELS_INCOMG1 = {
    1: "< 15 000 $",
    2: "15 000 - < 25 000 $",
    3: "25 000 - < 35 000 $",
    4: "35 000 - < 50 000 $",
    5: "50 000 - < 100 000 $",
    6: "100 000 - < 200 000 $",
    7: "200 000 $ et +",
}

LABELS_IMPRACE = {
    1: "Blanc (non hispanique)",
    2: "Noir (non hispanique)",
    3: "Asiatique (non hispanique)",
    4: "Amérindien / Natif d'Alaska",
    5: "Hispanique",
    6: "Autre / Multiracial",
}

LABELS_BMI5CAT = {
    1: "Insuffisance pondérale (< 18.5)",
    2: "Poids normal (18.5 - 24.9)",
    3: "Surpoids (25.0 - 29.9)",
    4: "Obésité (>= 30.0)",
}

LABELS_SMOKER3 = {
    1: "Fumeur quotidien",
    2: "Fumeur occasionnel",
    3: "Ancien fumeur",
    4: "Non-fumeur",
}

LABELS_TOTINDA = {
    1: "Actif (exercice 30j)",
    2: "Sédentaire (aucun exercice)",
}

LABELS_DIABETE4 = {
    1: "Oui (diabète)",
    2: "Oui (grossesse uniquement)",
    3: "Non",
    4: "Pré-diabète / limite",
}

LABELS_RFDRHV8 = {
    1: "Non (pas d'alcool excessif)",
    2: "Oui (consommation excessive)",
}

LABELS_RFBING6 = {
    1: "Non (pas de binge drinking)",
    2: "Oui (binge drinking)",
}

LABELS_YES_NO_RISK = {
    1: "Non",
    2: "Oui",
}

# Codes FIPS États et territoires américains (BRFSS _STATE)
FIPS_STATE_NAMES = {
    1: "Alabama", 2: "Alaska", 4: "Arizona", 5: "Arkansas", 6: "Californie",
    8: "Colorado", 9: "Connecticut", 10: "Delaware", 11: "District of Columbia",
    12: "Floride", 13: "Géorgie", 15: "Hawaï", 16: "Idaho", 17: "Illinois",
    18: "Indiana", 19: "Iowa", 20: "Kansas", 21: "Kentucky", 22: "Louisiane",
    23: "Maine", 24: "Maryland", 25: "Massachusetts", 26: "Michigan",
    27: "Minnesota", 28: "Mississippi", 29: "Missouri", 30: "Montana",
    31: "Nebraska", 32: "Nevada", 33: "New Hampshire", 34: "New Jersey",
    35: "Nouveau-Mexique", 36: "New York", 37: "Caroline du Nord",
    38: "Dakota du Nord", 39: "Ohio", 40: "Oklahoma", 41: "Oregon",
    42: "Pennsylvanie", 44: "Rhode Island", 45: "Caroline du Sud",
    46: "Dakota du Sud", 47: "Tennessee", 48: "Texas", 49: "Utah",
    50: "Vermont", 51: "Virginie", 53: "Washington", 54: "Virginie-Occidentale",
    55: "Wisconsin", 56: "Wyoming", 66: "Guam", 72: "Porto Rico",
    78: "Îles Vierges US",
}

# ---------------------------------------------------------------------------
# Paramètres Spark locaux
# ---------------------------------------------------------------------------
SPARK_APP_NAME = "HealthRiskAnalytics_Kaoutar"
SPARK_MASTER = "local[2]"
SPARK_DRIVER_MEMORY = "2g"
SPARK_SHUFFLE_PARTITIONS = "8"

def ensure_directories() -> None:
    """Crée les dossiers du projet s'ils n'existent pas encore."""
    for folder in [
        RAW_DIR,
        INTERMEDIATE_DIR,
        PROCESSED_DIR,
        REPORTS_DIR,
        EDA_DIR,
        DOCS_DIR,
    ]:
        folder.mkdir(parents=True, exist_ok=True)
