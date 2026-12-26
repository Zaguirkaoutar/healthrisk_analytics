# Guide technique — Partie Nawal (HealthRisk Analytics)

Ce document décrit les modules développés par **Nawal** pour le projet **HealthRisk Analytics** (EMSI, 2026/2027), en totale autonomie vis-à-vis du pipeline de nettoyage de **Kawtar**.

## 1. Précautions méthodologiques obligatoires

- **Pas de diagnostic médical** : BRFSS 2023 est une enquête de santé déclarative. Les résultats décrivent uniquement des **associations statistiques**, jamais des liens de causalité.
- **Séparation synthétique vs réel** : tant que le fichier `data/processed/brfss2023_clean.parquet` produit par Kawtar n'est pas disponible, les modules tournent sur un **jeu de données synthétique provisoire en mémoire**. Aucun faux fichier final BRFSS n'est créé. Les artefacts de sortie portent explicitement le suffixe `_synthetic` ou `_brfss`.
- **Flux streaming synthétique** : le module Structured Streaming traite exclusivement des événements **générés localement et étiquetés synthétiques** (sans Kafka, sans flux patient réel).

## 2. Architecture des modules créés

| Module | Rôle |
|---|---|
| `src/nawal_config.py` | Chemins, cibles ML, règles anti-fuite (*data leakage*), configuration Spark Windows (JDK 17 + `127.0.0.1`) |
| `src/nawal_data.py` | Interface unifiée `load_dataset()` (`auto` / `synthetic` / `brfss`) + générateur synthétique en mémoire |
| `src/nawal_ml.py` | Spark MLlib : `LogisticRegression` & `RandomForestClassifier`, métriques, matrices de confusion, courbes ROC |
| `src/nawal_clustering.py` | Spark MLlib : `KMeans`, `StandardScaler`, Silhouette Score, méthode du coude, PCA 2D |
| `src/nawal_graphx_export.py` | Préparation Spark des fichiers `vertices.csv` & `edges.csv` (co-occurrences, Lift, Jaccard) pour Scala |
| `src/nawal_graphx/` | Module indépendant **Scala / Apache Spark GraphX** (degrés, composantes connexes, communautés LPA, PageRank, triangles) |
| `src/nawal_streaming.py` | Spark Structured Streaming (JSON micro-batch local, watermark, fenêtres glissantes) |
| `dashboard/nawal_section.py` | Intégration Streamlit (5 onglets Plotly) via `render_nawal_section()` |
| `tests/test_nawal_*.py` | Tests automatisés `pytest` pour chaque module |

## 3. Règles anti-fuite de données (*data leakage*)

- Cible **`DIABETES_BIN`** *(recommandée)* : exclusion stricte de `DIABETE4`, `DIABETES_LABEL`, `CHRONIC_COUNT`, `ANY_CHRONIC`, `MULTI_MORBIDITY`.
- Cible **`CHD_MI_BIN`** : exclusion de `_MICHD`, `CVDINFR4`, `CVDCRHD4`, `CHRONIC_COUNT`, `ANY_CHRONIC`, `MULTI_MORBIDITY`.
- Cible **`MULTI_MORBIDITY`** : exclusion de toutes les variables de maladies chroniques individuelles et compteurs agrégés.

L'imputation médiane (`Imputer`), l'encodage (`StringIndexer` + `OneHotEncoder`) et la standardisation (`StandardScaler`) sont intégrés **dans le `Pipeline` Spark** afin d'être ajustés uniquement sur les données d'entraînement.

## 4. Compatibilité environnement Windows 11 détectée

Deux particularités de l'environnement local ont été identifiées et gérées automatiquement dans `src/nawal_config.py` (sans modifier les fichiers de Kawtar) :

1. **Conflit `JAVA_HOME` / `SPARK_HOME`** : la session shell par défaut pointe vers Java 8 (`C:\Java\jdk-8.0.514.1-hotspot`) et Spark 4.2.1 (`C:\spark\spark-4.2.1-bin-hadoop3`), alors que le `.venv` utilise **PySpark 3.5.10** et **JDK 17** (`C:\Users\huawe\AppData\Local\Programs\Eclipse Adoptium\jdk-17.0.17.10-hotspot`).
2. **Nom d'hôte Windows avec underscore (`laptop_huawei`)** : Spark/Java refuse `spark://...@laptop_huawei:...`. `get_nawal_spark_session()` force `spark.driver.host=127.0.0.1` et `spark.driver.bindAddress=127.0.0.1`.
3. **Python 3.12 et `distutils`** : PySpark 3.5.10 importe `from distutils.version import LooseVersion` dans `pyspark.ml.image`, alors que `distutils` a été retiré de Python 3.12. `src/nawal_config.py` active un shim minimal basé sur `packaging.version` (déjà installé dans `.venv`) sans modifier `requirements.txt`.

## 5. Commandes exactes sous Windows CMD

### A. Tests unitaires

```cmd
.venv\Scripts\python.exe -m pytest tests\test_nawal_ml.py tests\test_nawal_clustering.py tests\test_nawal_graphx.py tests\test_nawal_streaming.py -v
```

### B. Exécution sur données synthétiques provisoires

```cmd
.venv\Scripts\python.exe -m src.nawal_ml --source synthetic --target DIABETES_BIN
.venv\Scripts\python.exe -m src.nawal_clustering --source synthetic
.venv\Scripts\python.exe -m src.nawal_graphx_export --source synthetic
.venv\Scripts\python.exe -m src.nawal_streaming --batches 5 --events-per-batch 40
```

### C. Exécution sur les vraies données BRFSS (dès livraison de Kawtar)

Lorsque `data\processed\brfss2023_clean.parquet` existera :

```cmd
.venv\Scripts\python.exe -m src.nawal_ml --source brfss --target DIABETES_BIN
.venv\Scripts\python.exe -m src.nawal_clustering --source brfss
.venv\Scripts\python.exe -m src.nawal_graphx_export --source brfss
```

### D. Compilation et exécution GraphX (Scala)

Voir [src/nawal_graphx/README.md](../src/nawal_graphx/README.md).

### E. Lancement du tableau de bord Streamlit

```cmd
.venv\Scripts\streamlit.exe run dashboard\app.py
```

Ouvrir ensuite la section **6. Espace Nawal (ML / GraphX / Stream)** dans la barre latérale.
