# HealthRisk Analytics — Plateforme Big Data (Kaoutar, Nawal & Hajar)

Plateforme Big Data d'analyse des facteurs associés aux maladies chroniques basée sur **Apache Spark / PySpark** et le jeu de données public **CDC BRFSS 2023** (`LLCP2023.XPT`).

- **Établissement** : École Marocaine des Sciences de l'Ingénieur (EMSI) — 2026/2027
- **Module** : Processus décisionnel Big Data
- **Encadrante** : Pr. BENHADDI Meriem
- **Équipe (trinôme)** :
  - **Kaoutar** : Ingestion, nettoyage traçable, Parquet Snappy, Spark RDD, Spark SQL / EDA & Dashboard (sections 1 à 5)
  - **Nawal** : Machine Learning Spark MLlib (*Logistic Regression*, *Random Forest*) & Clustering *K-Means* (onglets ML, Comparaison, K-Means)
  - **Hajar** : Analyse de graphes *GraphX (Scala)* & *Structured Streaming* (onglets GraphX, Streaming, Montre en direct)

> **Précaution méthodologique** : BRFSS 2023 est une enquête de santé déclarative. Les résultats décrivent uniquement des **associations statistiques** et ne constituent ni des liens de causalité ni des diagnostics médicaux.

---

## Architecture du projet

```text
healthrisk_analytics/
├── run_pipeline.py              # Orchestrateur complet (étapes 1 à 5)
├── requirements.txt             # Dépendances Python / PySpark / Streamlit
├── setup_windows.ps1            # Aide à l'installation Windows (Python 3.11 + JDK 17)
├── src/
│   ├── cleaning_config.py       # Chemins, variables BRFSS 2023, codes spéciaux, libellés FR
│   ├── spark_session.py         # Configuration locale Apache Spark (sans HDFS)
│   ├── download_data.py         # Téléchargement CDC + conversion XPT -> Parquet par blocs
│   ├── inspect_data.py          # Inspection distribuée Spark (schéma, NULLs, doublons)
│   ├── clean_data.py            # Nettoyage, règles CDC, variables dérivées, audit + Parquet
│   ├── rdd_analysis.py          # Traitements Spark RDD (map, flatMap, reduceByKey, join...)
│   └── sql_eda_analysis.py      # 12 requêtes Spark SQL, corrélations & exports EDA CSV
│   ├── advanced_config.py          # Config commune ML/GraphX/Streaming & env Spark Windows
│   ├── advanced_data.py            # Chargeur BRFSS / synthétique provisoire
│   ├── ml_classification.py              # Nawal : Classification Spark MLlib (LR & RF)
│   ├── clustering_kmeans.py      # Nawal : Clustering K-Means + Silhouette + PCA 2D
│   ├── graphx_export.py   # Hajar : Export sommets/arêtes pour Scala GraphX
│   ├── graphx/            # Hajar : Module Scala Apache Spark GraphX
│   ├── streaming_pipeline.py       # Hajar : Structured Streaming (batch + wearable)
│   └── wearable_simulator.py # Hajar : Simulateur montre connectée (synthétique)
├── dashboard/
│   ├── app.py                   # Tableau de bord Streamlit / Plotly (sections 1 à 5 : Kaoutar)
│   └── advanced_section.py         # Section 6 avancée (Nawal : ML/K-Means ; Hajar : GraphX/Streaming)
├── tests/
│   └── test_cleaning.py         # Tests unitaires pytest (nettoyage, RDD, SQL)
├── docs/
│   ├── regles_nettoyage.md      # Trace documentaire des règles CDC BRFSS 2023
│   ├── handoff_pipeline.md         # Contrat d'interface vers MLlib / GraphX / Streaming
│   └── guide_ml_graphx_streaming.md# Guide technique MLlib / GraphX / Streaming
├── data/                        # raw/ -> intermediate/ -> processed/brfss2023_clean.parquet
└── reports/                     # Rapports JSON/MD + tables agrégées reports/eda/*.csv
```

*(Conformément à la répartition finale : **Hadoop / HDFS** et **Kafka** ne sont pas retenus ; tout le stockage s'effectue en local au format **Parquet Snappy**.)*

---

## Lancement clé en main (PC avec Python & Java déjà installés)

Les fichiers officiels **CDC BRFSS 2023** (`LLCP2023XPT.zip` + codebook `USCODE23_LLCP_021924.HTML`) sont **déjà inclus dans `data/raw/`**.

Après avoir copié le dossier `healthrisk_analytics` sur ton PC :
- Double-clique simplement sur **`lancer_sur_mon_pc.bat`** (ou exécute `.\lancer_sur_mon_pc.ps1` dans PowerShell).
- Le script crée `.venv`, installe `requirements.txt`, lance `pytest -v`, exécute **`run_pipeline.py --skip-download`** (avec extraction automatique de `LLCP2023.XPT`) puis ouvre le dashboard Streamlit !

---

## Installation manuelle (Windows)

PySpark 3.5 nécessite **Python 3.10 ou 3.11** et **Java JDK 17** (Eclipse Temurin recommandé).

1. **Installer Python 3.11 et JDK 17** (ou lancer `.\setup_windows.ps1` dans PowerShell).
2. **Créer l'environnement virtuel et installer les dépendances** :
   ```powershell
   py -3.11 -m venv .venv
   .\.venv\Scripts\Activate.ps1
   python -m pip install --upgrade pip
   pip install -r requirements.txt
   ```

---

## Exécution du pipeline complet de Kaoutar

```powershell
# Télécharge LLCP2023XPT.zip + codebook officiel CDC et exécute toutes les étapes :
python run_pipeline.py --with-codebook
```

Options utiles :
```powershell
# Si vous avez déjà téléchargé LLCP2023XPT.zip ou LLCP2023.XPT dans data/raw/ :
python run_pipeline.py --skip-download

# Si votre fichier XPT se trouve ailleurs :
python run_pipeline.py --input-xpt "C:\chemin\vers\LLCP2023.XPT"

# Reprendre à partir d'une étape (download, inspect, clean, rdd, sql) :
python run_pipeline.py --from-step sql
```

---

## Lancement du tableau de bord Streamlit

```powershell
streamlit run dashboard/app.py
```

Le tableau de bord comprend :
1. **Vue d'ensemble & KPIs** (volumes, diabète, multimorbidité, maladies chroniques, États)
2. **Qualité & Nettoyage** (avant/après, compression Parquet Snappy, règles appliquées, NULLs)
3. **Spark RDD & SQL** (co-occurrences, benchmark `reduceByKey` vs `groupByKey`, 12 requêtes SQL affichables)
4. **Profils Démographiques (EDA)** (âge, sexe, éducation, revenu)
5. **Mode de vie & Corrélations** (tabac, activité physique, alcool/binge drinking, IMC, score cumulé, heatmap Pearson)
6. **MLlib, GraphX & Streaming** (Nawal : ML, Comparaison, K-Means ; Hajar : GraphX, Streaming, Montre en direct)

---

## Tests unitaires

```powershell
pytest -v
```
