# Guide technique — MLlib, GraphX & Streaming (Nawal & Hajar)

Ce document décrit les modules avancés développés en trinôme pour **HealthRisk Analytics** (EMSI, 2026/2027) :
- **Nawal** : Machine Learning Spark MLlib (*Logistic Regression*, *Random Forest*) et Clustering *K-Means* (`ml_classification.py`, `clustering_kmeans.py`).
- **Hajar** : Analyse de graphes *GraphX (Scala)* et *Structured Streaming* synthétique + démo *Montre en direct* (`graphx_export.py`, `graphx/`, `streaming_pipeline.py`, `wearable_simulator.py`).
- **Kaoutar** : Chaîne de données BRFSS 2023, nettoyage, RDD, Spark SQL et EDA (`download_data.py`, `inspect_data.py`, `clean_data.py`, `rdd_analysis.py`, `sql_eda_analysis.py`).

> *Tous les fichiers utilisent désormais des noms neutres et fonctionnels (`ml_classification.py`, `clustering_kmeans.py`, `src/graphx/`, `streaming_pipeline.py`, `wearable_simulator.py`, `advanced_section.py`, `reports/advanced/`).*

## 1. Précautions méthodologiques obligatoires

- **Pas de diagnostic médical** : BRFSS 2023 est une enquête de santé déclarative. Les résultats décrivent uniquement des **associations statistiques**, jamais des liens de causalité.
- **Séparation synthétique vs réel** : tant que le fichier `data/processed/brfss2023_clean.parquet` produit par Kaoutar n'est pas disponible, les modules tournent sur un **jeu de données synthétique provisoire en mémoire**. Aucun faux fichier final BRFSS n'est créé. Les artefacts de sortie portent explicitement le suffixe `_synthetic` ou `_brfss`.
- **Flux streaming synthétique** : le module Structured Streaming traite exclusivement des événements **générés localement et étiquetés synthétiques** (sans Kafka, sans flux patient réel).

## 2. Architecture des modules créés

| Module | Rôle |
|---|---|
| `src/advanced_config.py` | Chemins, cibles ML, règles anti-fuite (*data leakage*), configuration Spark Windows (JDK 17 + `127.0.0.1`) |
| `src/advanced_data.py` | Interface unifiée `load_dataset()` (`auto` / `synthetic` / `brfss`) + générateur synthétique en mémoire |
| `src/ml_classification.py` | Spark MLlib : `LogisticRegression` & `RandomForestClassifier`, métriques, matrices de confusion, courbes ROC |
| `src/clustering_kmeans.py` | Spark MLlib : `KMeans`, `StandardScaler`, Silhouette Score, méthode du coude, PCA 2D |
| `src/graphx_export.py` | Préparation Spark des fichiers `vertices.csv` & `edges.csv` (co-occurrences, Lift, Jaccard) pour Scala |
| `src/graphx/` | Module indépendant **Scala / Apache Spark GraphX** (degrés, composantes connexes, communautés LPA, PageRank, triangles) |
| `src/streaming_pipeline.py` | Spark Structured Streaming (JSON micro-batch local, watermark, fenêtres glissantes) |
| `dashboard/advanced_section.py` | Intégration Streamlit (6 onglets Plotly : ML, Comparaison, K-Means, GraphX, Streaming, Montre en direct) via `render_advanced_section()` |
| `tests/test_*.py` | Tests automatisés `pytest` pour chaque module |

## 3. Règles anti-fuite de données (*data leakage*)

- Cible **`DIABETES_BIN`** *(recommandée)* : exclusion stricte de `DIABETE4`, `DIABETES_LABEL`, `CHRONIC_COUNT`, `ANY_CHRONIC`, `MULTI_MORBIDITY`.
- Cible **`CHD_MI_BIN`** : exclusion de `_MICHD`, `CVDINFR4`, `CVDCRHD4`, `CHRONIC_COUNT`, `ANY_CHRONIC`, `MULTI_MORBIDITY`.
- Cible **`MULTI_MORBIDITY`** : exclusion de toutes les variables de maladies chroniques individuelles et compteurs agrégés.

L'imputation médiane (`Imputer`), l'encodage (`StringIndexer` + `OneHotEncoder`) et la standardisation (`StandardScaler`) sont intégrés **dans le `Pipeline` Spark** afin d'être ajustés uniquement sur les données d'entraînement.

## 4. Compatibilité environnement Windows 11 détectée

Deux particularités de l'environnement local ont été identifiées et gérées automatiquement dans `src/advanced_config.py` (sans modifier les fichiers de Kaoutar) :

1. **Conflit `JAVA_HOME` / `SPARK_HOME`** : la session shell par défaut pointe vers Java 8 (`C:\Java\jdk-8.0.514.1-hotspot`) et Spark 4.2.1 (`C:\spark\spark-4.2.1-bin-hadoop3`), alors que le `.venv` utilise **PySpark 3.5.10** et **JDK 17** (`C:\Users\huawe\AppData\Local\Programs\Eclipse Adoptium\jdk-17.0.17.10-hotspot`).
2. **Nom d'hôte Windows avec underscore (`laptop_huawei`)** : Spark/Java refuse `spark://...@laptop_huawei:...`. `get_spark_session_adv()` force `spark.driver.host=127.0.0.1` et `spark.driver.bindAddress=127.0.0.1`.
3. **Python 3.12 et `distutils`** : PySpark 3.5.10 importe `from distutils.version import LooseVersion` dans `pyspark.ml.image`, alors que `distutils` a été retiré de Python 3.12. `src/advanced_config.py` active un shim minimal basé sur `packaging.version` (déjà installé dans `.venv`) sans modifier `requirements.txt`.

## 5. Commandes exactes sous Windows CMD

### A. Tests unitaires

```cmd
.venv\Scripts\python.exe -m pytest tests\test_ml_classification.py tests\test_clustering_kmeans.py tests\test_graphx_export.py tests\test_streaming_pipeline.py -v
```

### B. Exécution sur données synthétiques provisoires

```cmd
.venv\Scripts\python.exe -m src.ml_classification --source synthetic --target DIABETES_BIN
.venv\Scripts\python.exe -m src.clustering_kmeans --source synthetic
.venv\Scripts\python.exe -m src.graphx_export --source synthetic
.venv\Scripts\python.exe -m src.streaming_pipeline --batches 5 --events-per-batch 40
```

### C. Exécution sur les vraies données BRFSS (dès livraison de Kaoutar)

Lorsque `data\processed\brfss2023_clean.parquet` existera :

```cmd
.venv\Scripts\python.exe -m src.ml_classification --source brfss --target DIABETES_BIN
.venv\Scripts\python.exe -m src.clustering_kmeans --source brfss
.venv\Scripts\python.exe -m src.graphx_export --source brfss
```

### D. Compilation et exécution GraphX (Scala)

Voir [src/graphx/README.md](../src/graphx/README.md).

### E. Lancement du tableau de bord Streamlit

```cmd
.venv\Scripts\streamlit.exe run dashboard\app.py
```

Ouvrir ensuite la section **6. MLlib, GraphX & Streaming (Nawal & Hajar)** dans la barre latérale.
