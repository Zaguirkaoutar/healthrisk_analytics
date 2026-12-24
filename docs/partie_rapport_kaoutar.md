# Partie technique du rapport — Données et traitement Big Data (Kawtar)

> Ce texte constitue une base rédigée pour la section technique de **Kawtar** dans le rapport final *HealthRisk Analytics* (EMSI, 2026/2027). Les valeurs numériques exactes (`[À COMPLÉTER]`) doivent être remplacées par les chiffres produits automatiquement dans `reports/inspection_summary.md`, `reports/cleaning_audit_log.md`, `reports/rdd_results.json` et `reports/sql_eda_summary.json` après l'exécution du pipeline sur `LLCP2023.XPT`.

## 1. Source des données et contexte méthodologique

Le projet **HealthRisk Analytics** s'appuie sur le jeu de données public **Behavioral Risk Factor Surveillance System (BRFSS) 2023**, publié par les *Centers for Disease Control and Prevention* (CDC) des États-Unis (`https://www.cdc.gov/brfss/annual_data/annual_2023.html`). Ce jeu de données rassemble un volume annoncé de **433 323 observations** et environ **345 variables** au format SAS Transport (`LLCP2023.XPT`), accompagnées d'un codebook officiel détaillant la signification de chaque code.

Conformément au cahier des charges, ces données proviennent d'une **enquête déclarative** menée par téléphone auprès d'adultes et non de dossiers médicaux hospitaliers. Par conséquent, toutes les analyses présentées visent à mettre en évidence des **associations statistiques** et des tendances populationnelles, sans conclure à une causalité ni formuler de diagnostic médical.

## 2. Architecture locale retenue

Dans la version finale du projet validée en binôme :
- **Stockage distribué HDFS** : non retenu ; les fichiers sont stockés localement au format colonnaire compressé **Parquet (Snappy)**, directement exploitable par Apache Spark (`local[*]`).
- **Apache Kafka** : non retenu dans la version simplifiée (module streaming géré par Nawal via une source synthétique compatible *Structured Streaming*).
- **Chaîne de traitement (Kawtar)** : Python / PySpark → conversion optimisée par blocs `.XPT` → Parquet brut → inspection distribuée → nettoyage traçable → Parquet final → analyses **RDD**, **Spark SQL** et **EDA** → **Streamlit / Plotly**.

## 3. Importation, conversion et inspection initiale

Le fichier `LLCP2023.XPT` étant volumineux au format SAS Transport, une conversion en flux par blocs de 50 000 lignes (`pyreadstat` + `pyarrow`) génère un fichier intermédiaire `data/intermediate/brfss2023_raw.parquet`. Cette approche limite fortement l'empreinte mémoire et accélère les lectures Spark ultérieures.

L'inspection distribuée (`src/inspect_data.py`) vérifie :
- Dimensions exactes : `[À COMPLÉTER]` lignes × `[À COMPLÉTER]` colonnes.
- Doublons éventuels sur l'identifiant d'enquête `SEQNO` : `[À COMPLÉTER]`.
- Schéma Spark et taux de valeurs manquantes brutes sur les variables clés sélectionnées à partir du codebook CDC 2023.

## 4. Nettoyage, prétraitement et traçabilité

Le module `src/clean_data.py` applique et journalise automatiquement chaque règle de transformation :
- Recodage des codes de durée `88` (*aucun jour*) en `0` pour `PHYSHLTH`, `MENTHLTH` et `POORHLTH`.
- Conversion des non-réponses CDC (`7`, `9`, `14`, `77`, `99`, `777`, `999`, `7777`, `9999`) en `NULL` afin d'éviter tout biais statistique.
- Détection et neutralisation des valeurs incohérentes (jours hors `[0, 30]`, `_DRNKWK2` hors `[0, 98999]`, IMC hors `[10, 90]`).
- Mise à l'échelle de `_BMI5` (division par `100.0`) et `_DRNKWK2` (division par `100.0` → `DRINKS_PER_WEEK`).
- Création des variables analytiques et cibles prêtes pour Nawal (`DIABETES_BIN`, `CHD_MI_BIN`, `CHRONIC_COUNT`, `MULTI_MORBIDITY`, `LIFESTYLE_RISK_SCORE`).

L'ensemble des règles et du volume de lignes impactées est consultable dans `reports/cleaning_audit_log.md`. Le stockage final en **Parquet Snappy** (`data/processed/brfss2023_clean.parquet`) réduit la taille de `[À COMPLÉTER] Mo` à `[À COMPLÉTER] Mo` (gain de `[À COMPLÉTER] %`).

## 5. Traitements distribués Apache Spark (RDD et DataFrames)

Afin de couvrir les fondamentaux du traitement distribué, le module `src/rdd_analysis.py` met en œuvre les principales transformations et actions RDD (`map`, `filter`, `flatMap`, `mapValues`, `reduceByKey`, `groupByKey`, `join`, `sortBy`, `sortByKey`, `distinct`, `aggregate`, `count`, `take`, `collectAsMap`) :
- Distribution de la santé générale et prévalence du diabète par tranche d'âge.
- Détection des **paires de co-occurrence de maladies chroniques** via `flatMap` + combinaisons + `reduceByKey`.
- Jointure distribuée (`join`) entre les effectifs par code FIPS (`_STATE`) et le référentiel des noms d'États.
- Statistiques globales sur l'IMC en une seule passe via `RDD.aggregate`.
- Comparaison de performance entre `reduceByKey` (`[À COMPLÉTER] s`) et `groupByKey` (`[À COMPLÉTER] s`), illustrant le bénéfice de l'agrégation locale avant le *shuffle* réseau.

## 6. Analyses statistiques avec Spark SQL et EDA

Douze requêtes **Spark SQL** exécutées sur la vue temporaire `brfss` (`src/sql_eda_analysis.py`) couvrent les KPI globaux, la distribution de la santé perçue, la prévalence des maladies chroniques, les comparaisons démographiques (âge, sexe, éducation, revenu), les associations avec les habitudes de vie (tabac, activité physique, binge drinking, IMC, score de risque cumulé), ainsi que la répartition géographique par État. Une matrice de corrélation de Pearson (`DataFrame.stat.corr`) et un résumé statistique complet (`DataFrame.summary()`) complètent l'exploration.

## 7. Tableau de bord décisionnel Streamlit

L'application `dashboard/app.py` (Streamlit + Plotly) valorise ces résultats à travers 5 sections statistiques interactives (KPIs, qualité/nettoyage, RDD/SQL avec affichage des requêtes SQL, profils démographiques, mode de vie/corrélations) et un module séparé (`dashboard/nawal_section.py`) prêt à accueillir les résultats MLlib, GraphX et Structured Streaming de Nawal.
