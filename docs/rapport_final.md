# Rapport technique final — HealthRisk Analytics

**Plateforme Big Data d'analyse des facteurs associés aux maladies chroniques (CDC BRFSS 2023)**

- **Établissement** : École Marocaine des Sciences de l'Ingénieur (EMSI)
- **Année universitaire** : 2026 / 2027
- **Module** : Processus décisionnel Big Data
- **Encadrante** : Pr. BENHADDI Meriem
- **Binôme** : **Kawtar** (Données & traitement Big Data) et **Nawal** (Machine Learning, Clustering, GraphX & Structured Streaming)
- **Branche de travail** : `feature/nawal`

> **Précaution méthodologique fondamentale**
>
> Les données **CDC BRFSS 2023** proviennent d'une **enquête téléphonique déclarative** menée auprès d'adultes aux États-Unis et non de dossiers médicaux hospitaliers. L'ensemble des résultats présentés dans ce rapport décrit exclusivement des **associations statistiques**. Ils **ne prouvent aucune causalité** et **ne constituent ni des diagnostics médicaux ni des recommandations cliniques**. Les résultats issus de flux ou jeux de données **synthétiques** sont systématiquement identifiés comme tels.

---

## 1. Contexte, problématique et objectifs

Les maladies chroniques représentent un enjeu majeur de santé publique. Le projet **HealthRisk Analytics** répond à la problématique suivante :

> *Comment exploiter les technologies Big Data (Apache Spark) et le Machine Learning pour analyser un jeu volumineux de données sanitaires publiques, étudier les facteurs associés aux maladies chroniques et explorer des profils de population ?*

### Répartition des responsabilités

| Membre | Périmètre |
|---|---|
| **Kawtar** | Importation CDC BRFSS 2023 (`LLCP2023.XPT`), inspection, nettoyage traçable, stockage local Parquet Snappy, traitements Spark RDD, 13 requêtes Spark SQL, EDA, onglets 1 à 5 du dashboard Streamlit. |
| **Nawal** | Préparation des variables ML & prévention anti-fuite (*data leakage*), classification Spark MLlib (*Logistic Regression* & *Random Forest*), clustering *K-Means*, analyse de graphe *GraphX (Scala)*, *Structured Streaming* (flux synthétique local), onglet 6 (5 sous-onglets) du dashboard Streamlit. |
| **Ensemble** | Intégration dans une application Streamlit unique, tests, rapport final et soutenance. |

---

## 2. Architecture technique retenue & correction qualité majeure

Conformément au document de répartition finale :
- **Hadoop / HDFS** : **non retenu** — stockage local au format colonnaire compressé **Parquet (Snappy)**.
- **Apache Kafka** : **non retenu** — flux de démonstration généré localement au format JSON Lines surveillé par `spark.readStream`.
- **Environnement validé** : Windows 11 (~8 Go RAM), Python 3.12.10 (`.venv`), PySpark 3.5.10 (`local[2]`, `driver.memory=2g`, `shuffle.partitions=8`), Java JDK 17.0.17, Scala 2.12.18, Streamlit 1.69, Plotly 7.3, PyArrow 26.0.1.

### Correction critique de la déduplication (`SEQNO` → `(_STATE, SEQNO)`)

Lors de l'audit du pipeline initial, un défaut bloquant avait été détecté dans `src/clean_data.py` :
- Dans CDC BRFSS 2023, la variable `SEQNO` repart à `2023000001` **dans chaque État** (`_STATE`, **52** États/territoires distincts) : il existe **406 879 collisions inter-États** sur `SEQNO` seul.
- L'ancienne règle `dropDuplicates(["SEQNO"])` supprimait par erreur **93,897 % du dataset** (ne conservant que `26 444` lignes et `7` États).
- **Correction appliquée** dans `src/clean_data.py`, `src/inspect_data.py` et `tests/test_cleaning.py` : déduplication sur la clé composite **`(_STATE, SEQNO)`**.
- **Vérification après relancement complet** : **433 323 → 433 323 lignes** (**0 doublon réel**, **52 États/territoires**).

### Compatibilité Windows résolue dans `src/nawal_config.py`
1. Neutralisation automatique de `SPARK_HOME` système (Spark 4.2.1) et bascule vers JDK 17 lorsque le shell par défaut expose Java 8.
2. `spark.driver.host=127.0.0.1` / `spark.driver.bindAddress=127.0.0.1` (contourne l'erreur `Invalid Spark URL` due à l'underscore dans le nom d'hôte Windows `laptop_huawei`).
3. Shim minimal `distutils.version.LooseVersion` basé sur `packaging.version` (contourne la suppression de `distutils` dans Python 3.12 pour `pyspark.ml.image` / `toPandas`).
4. Forçage de `java.util.Locale.US` dans `HealthRiskGraphX.scala` pour éviter les virgules décimales (`fr_FR`) dans les sorties JSON/CSV.

---

## 3. Partie Kawtar — Ingestion, nettoyage, RDD, Spark SQL et EDA

*(Sources exclusives : `reports/inspection_summary.md`, `reports/cleaning_audit_log.md`, `reports/storage_benchmark.json`, `reports/rdd_results.json`, `reports/sql_eda_summary.json`, `reports/eda/*.csv` — jeu complet de **433 323 lignes**.)*

### 3.1 Inspection et nettoyage

- **Données brutes** (`reports/inspection_summary.md`) : **433 323 lignes × 350 colonnes** (conforme au volume CDC attendu) ; **48 / 48** variables sélectionnées présentes ; **0 doublon sur `(_STATE, SEQNO)`** (`406 879` collisions `SEQNO` seul inter-États).
- **Variables les plus incomplètes à l'état brut** : `POORHLTH` (41,81 %), `_RFCHOL3` (11,96 %), `_BMI5` / `_BMI5CAT` (9,35 %), `ALCDAY4` (5,87 %), `USENOW3` (4,72 %), `SMOKE100` (4,54 %).
- **Règles de nettoyage** (`reports/cleaning_audit_log.md`, durée Spark : **35,40 s**) :
  - Recodage `88 → 0` jour pour `PHYSHLTH` (**256 565** lignes, 59,209 %), `MENTHLTH` (**257 026** lignes, 59,315 %), `POORHLTH` (**128 905** lignes, 29,748 %).
  - Conversion des codes de non-réponse (`7/9`, `14`, `77/99`, `777/999`, `7777/9999`, `99900`) en `NULL`.
  - Mise à l'échelle `_BMI5 / 100.0 → BMI` (**26** valeurs hors `[10, 90]` neutralisées) et `_DRNKWK2 / 100.0 → DRINKS_PER_WEEK` (**32 825** codes `99900` → `NULL`).
  - Création des variables dérivées `DIABETES_BIN`, `CHD_MI_BIN`, `CHRONIC_COUNT`, `ANY_CHRONIC`, `MULTI_MORBIDITY`, `LIFESTYLE_RISK_SCORE` et libellés `*_LABEL` (**70 colonnes finales**).
  - **Résultat final** : **433 323 lignes × 70 colonnes**, **52 États/territoires**.
- **Optimisation stockage** (`reports/storage_benchmark.json`) : Parquet brut `38,57 Mo` → Parquet nettoyé `13,79 Mo` (réduction de **64,24 %** par projection 350 → 70 colonnes et compression Snappy), écriture `21,20 s`, lecture `count()` **`0,33 s`**.

### 3.2 Traitements distribués Spark RDD (`reports/rdd_results.json`, `n = 433 323`)

- **Durée d'exécution** : **`142,25 s`** ; **52** États/territoires distincts ; **14 opérations RDD** démontrées (`map`, `filter`, `flatMap`, `mapValues`, `reduceByKey`, `groupByKey`, `join`, `sortBy`, `sortByKey`, `distinct`, `aggregate`, `count`, `take`, `collectAsMap`).
- **Benchmark pédagogique** : `reduceByKey` = **`7,829 s`** vs `groupByKey` = **`8,623 s`** (`reduceByKey` réduit le volume transféré lors du *shuffle* grâce à l'agrégation locale).
- **Statistiques IMC (`RDD.aggregate`)** : effectif valide **`392 762`**, moyenne **`28,47 kg/m²`**, écart-type **`6,52`**, min `12,02`, max `89,92`.
- **Top 5 paires de co-occurrence (`flatMap` + `reduceByKey`)** :
  1. Arthrite + Trouble dépressif : **38 760** (`8,94 %`)
  2. Arthrite + Diabète : **30 965** (`7,15 %`)
  3. Arthrite + Asthme : **27 979** (`6,46 %`)
  4. Arthrite + Autre cancer : **26 175** (`6,04 %`)
  5. Asthme + Trouble dépressif : **22 346** (`5,16 %`)
- **Top 5 États par effectif (`join` FIPS)** : Washington (**26 444**), New York (**17 349**), Maryland (**17 255**), Minnesota (**16 170**), Ohio (**13 384**).

### 3.3 Synthèse Spark SQL & EDA (`reports/sql_eda_summary.json` & `reports/eda/*.csv`, `n = 433 323`, durée `76,32 s`, `13` requêtes)

| Indicateur global (`kpi_globaux.csv`) | Valeur observée |
|---|---|
| Répondants traités | **433 323** (52 États/territoires) |
| IMC moyen déclaré | **28,47 kg/m²** |
| Jours de mauvaise santé physique / mentale (moy.) | **4,48** / **4,36** jours |
| Verres d'alcool / semaine (moy.) | **2,80** |
| Nb moyen de maladies chroniques déclarées | **1,29** |
| ≥ 1 maladie chronique déclarée | **63,43 %** |
| Multimorbidité (≥ 2 maladies) | **34,81 %** |
| Diabète déclaré (`DIABETES_BIN`) | **14,29 %** |
| Maladies cardiovasculaires (`CHD_MI_BIN`) | **8,47 %** |
| Sédentarité (aucun exercice sur 30j) | **24,66 %** |
| Fumeurs actuels | **10,42 %** |

**Principales associations descriptives observées (aucune interprétation causale)** :
- **Santé générale (`dist_genhlth.csv`)** : Excellente **14,68 %**, Très bonne **32,89 %**, Bonne **33,38 %**, Passable **14,34 %**, Mauvaise **4,72 %**.
- **Prévalence déclarée (`prevalence_maladies.csv`)** : Arthrite **33,14 %**, Trouble dépressif **20,46 %**, Asthme **14,91 %**, Diabète **14,29 %**, Autre cancer **11,73 %**, Cancer de la peau **8,50 %**, BPCO **7,67 %**, Maladie coronarienne **5,47 %**, Infarctus **5,44 %**, Maladie rénale **4,76 %**, AVC **4,25 %**.
- **Âge (`eda_par_age.csv`)** : diabète déclaré de **1,18 %** (18-24 ans) à **23,83 %** (75-79 ans) ; multimorbidité de **10,02 %** à **58,31 %** (80 ans et +).
- **Sexe (`eda_par_sexe.csv`)** : diabète **14,85 %** (H) vs **13,77 %** (F) ; cardiovasculaire **10,61 %** (H) vs **6,57 %** (F) ; dépression **14,80 %** (H) vs **25,49 %** (F) ; arthrite **27,92 %** (H) vs **37,78 %** (F).
- **Éducation (`eda_par_education.csv`)** : diabète **22,44 %** (sans diplôme secondaire) vs **10,78 %** (diplômé universitaire/technique) ; santé passable/mauvaise **43,01 %** vs **11,25 %**.
- **Revenu (`eda_par_revenu.csv`)** : diabète **23,05 %** (`< 15 000 $`) vs **6,35 %** (`200 000 $ et +`) ; renoncement pour coût médical **19,51 %** vs **1,74 %**.
- **Activité physique (`eda_activite_physique.csv`)** : sédentaires **23,33 %** diabète déclaré et **36,58 %** santé passable/mauvaise, contre **11,32 %** et **13,26 %** chez les actifs.
- **IMC (`eda_bmi_categories.csv`)** : diabète **6,99 %** (poids normal) vs **12,85 %** (surpoids) vs **23,31 %** (obésité ≥ 30) ; hypertension **28,20 %** vs **41,31 %** vs **53,62 %**.
- **Tabac (`eda_tabagisme.csv`)** : BPCO **23,17 %** (fumeurs quotidiens) vs **3,21 %** (non-fumeurs).
- **Score cumulé mode de vie (`eda_score_risque_mode_vie.csv`)** : multimorbidité de **19,19 %** (score 0) à **62,82 %** (score 4) ; diabète de **4,20 %** (score 0) à **33,31 %** (score 3).
- **Corrélations de Pearson (`correlation_matrix.csv`)** : corrélations positives notables entre `PHYSHLTH` et `POORHLTH` (**0,589**), `PHYSHLTH` et `GENHLTH` (**0,479**), `MENTHLTH` et `POORHLTH` (**0,454**), `GENHLTH` et `CHRONIC_COUNT` (**0,413**), `_AGEG5YR` et `CHRONIC_COUNT` (**0,364**).

---

## 4. Partie Nawal — Machine Learning, Clustering, GraphX & Structured Streaming

### 4.1 Classification Spark MLlib (`reports/nawal/ml_results_diabetes_bin_brfss.json`, durée totale `202,21 s`)

- **Cible** : `DIABETES_BIN` (**`418 492`** observations labellisées : `59 786` positifs = **14,29 %**, `358 706` négatifs).
- **Split** : train **`334 603`** (80 %) / test **`83 889`** (20 %), `seed=42`.
- **Variables retenues** : 5 numériques (`BMI`, `PHYSHLTH`, `MENTHLTH`, `POORHLTH`, `DRINKS_PER_WEEK`) + 15 catégorielles (`StringIndexer` + `OneHotEncoder`).
- **Protection anti-fuite (*data leakage*)** : exclusion explicite et vérifiée de `ANY_CHRONIC`, `CHRONIC_COUNT`, `DIABETE4`, `DIABETES_BIN`, `DIABETES_LABEL`, `MULTI_MORBIDITY`. Imputation médiane et standardisation ajustées **uniquement dans le `Pipeline` Spark sur le train**.
- **Pondération des classes** : activée (`w0 = 0,5833`, `w1 = 3,4999`) pour compenser le déséquilibre.

| Métrique (jeu de test, `n = 83 889`) | Logistic Regression | Random Forest (`60` arbres, `prof.=8`) |
|---|---|---|
| **Accuracy** | **`0,7284`** | `0,7195` |
| **Précision (classe 1)** | **`0,3213`** | `0,3100` |
| **Rappel (classe 1)** | **`0,7962`** | `0,7732` |
| **F1-score (classe 1)** | **`0,4578`** | `0,4426` |
| **F1-score (weighted)** | **`0,7668`** | `0,7593` |
| **Spécificité** | **`0,7169`** | `0,7104` |
| **ROC-AUC** | **`0,8331`** | `0,8205` |
| **PR-AUC** | **`0,4329`** | `0,4199` |
| **Matrice (VN / FP / FN / VP)** | `51 480 / 20 325 / 2 463 / 9 621` | `51 011 / 20 794 / 2 741 / 9 343` |
| **Temps d'entraînement** | **`39,12 s`** | `94,29 s` |

- **Interprétation** : sur le jeu complet de 418 492 répondants labellisés, la **Logistic Regression** surpasse **Random Forest** sur l'ensemble des métriques clés (**F1+ = `0,458` vs `0,443`**, **ROC-AUC = `0,833` vs `0,821`**, **Rappel = `0,796` vs `0,773`**) tout en s'entraînant **2,4× plus vite** (`39,12 s` vs `94,29 s`). La précision modérée (~`0,32`) illustre le compromis classique rappel/précision induit par la pondération de classe sur une cible déséquilibrée (`14,29 %`).
- **Variables les plus contributives (associations statistiques)** :
  - *Logistic Regression* : `BMI` (`+0,2808`), `GENHLTH=1` (`-0,2694`), `_AGEG5YR=1` (`-0,2541`), `_AGEG5YR=2` (`-0,2082`), `_AGEG5YR=3` (`-0,1909`), `_RFHYPE6=1` (`-0,1863`).
  - *Random Forest* : `_RFHYPE6=1` (`0,1704`), `_RFHYPE6=2` (`0,1654`), `_RFCHOL3=2` (`0,0993`), `GENHLTH=1` (`0,0677`), `CHECKUP1=1` (`0,0647`), `GENHLTH=2` (`0,0559`).

*(À titre de test technique avant disponibilité du Parquet, le pipeline MLlib avait également été validé sur un jeu **synthétique** de 3 000 lignes : `reports/nawal/ml_results_diabetes_bin_synthetic.json`, strictement séparé des résultats BRFSS.)*

### 4.2 Clustering K-Means Spark MLlib (`reports/nawal/clustering_results_brfss.json`, `n = 433 323`, sans sous-échantillonnage, durée `154,53 s`)

- **Variables** (9 variables comportementales/santé, normalisées par `StandardScaler(withMean=True, withStd=True)`) : `BMI`, `PHYSHLTH`, `MENTHLTH`, `POORHLTH`, `DRINKS_PER_WEEK`, `_AGEG5YR`, `GENHLTH`, `_SMOKER3`, `_TOTINDA`.
- **Évaluation de K = 2 à 6** :

| K | Silhouette Score | WSSSE (inertie) |
|---|---|---|
| **2** *(retenu)* | **`0,5629`** | `3 126 218,94` |
| 3 | `0,3649` | `2 784 248,02` |
| 4 | `0,2394` | `2 584 933,34` |
| 5 | `0,2306` | `2 387 476,29` |
| 6 | `0,2307` | `2 308 784,03` |

- **Groupes exploratoires obtenus (`K = 2`, variance expliquée PCA 2D : `41,67 %`)** :
  - **Profil 0** (`n = 70 185`, **`16,20 %`**) : charge déclarée de gêne physique/mentale et limitations nettement plus élevée (`PHYSHLTH = 19,79 j`, `MENTHLTH = 13,95 j`, `POORHLTH = 15,07 j`, `GENHLTH = 3,85`, `BMI = 30,35`). Associations *post-hoc* (non utilisées pour ajuster K-Means) : diabète **`26,62 %`**, maladie cardiovasc. **`18,03 %`**, multimorbidité **`66,34 %`**.
  - **Profil 1** (`n = 363 138`, **`83,80 %`**) : proche de la moyenne globale (`PHYSHLTH = 1,39 j`, `MENTHLTH = 2,41 j`, `POORHLTH = 0,75 j`, `GENHLTH = 2,38`, `BMI = 27,99`). Associations *post-hoc* : diabète **`11,94 %`**, maladie cardiovasc. **`6,65 %`**, multimorbidité **`28,71 %`**.
- *Précaution* : il s'agit de **regroupements statistiques exploratoires** et non de catégories médicales ou de diagnostics.

### 4.3 Analyse de graphes avec Apache Spark GraphX (Scala)

- **Construction** (`src/nawal_graphx_export.py` + `src/nawal_graphx/src/main/scala/HealthRiskGraphX.scala`) : graphe non orienté de **17 sommets** (11 maladies chroniques + 6 facteurs de risque) reliés par des arêtes pondérées par le **Lift** ($\text{Lift} \ge 1,05$, co-occurrence $\ge 15$).
- **Top 5 paires par Lift** (`reports/nawal/graphx_input/brfss/edges.csv`, sur `433 323` lignes) :
  1. Infarctus du myocarde ↔ Maladie coronarienne : Lift = **`8,3463`** (`10 594` co-occ., Jaccard `0,2918`)
  2. Alcool excessif ↔ Binge drinking : Lift = **`5,8896`** (`17 110` co-occ., Jaccard `0,2867`)
  3. Infarctus du myocarde ↔ AVC : Lift = **`4,6713`** (`4 639` co-occ., Jaccard `0,1248`)
  4. Maladie coronarienne ↔ AVC : Lift = **`3,8260`** (`3 800` co-occ., Jaccard `0,1000`)
  5. Maladie coronarienne ↔ Maladie rénale : Lift = **`3,7589`** (`4 182` co-occ., Jaccard `0,1050`)
- **Résultats GraphX (Scala 2.12 / Spark 3.5)** (`reports/nawal/graphx_output/brfss/graphx_summary.json`, durée **`30,822 s`**) :
  - **`17`** sommets, **`102`** arêtes, densité **`0,7500`**, degré moyen **`12,000`**, `0` sommet isolé.
  - **Top 5 sommets (degré pondéré)** : *Maladie coronarienne* (`deg=14`, `w=36,4269`, `PR=0,4433`), *Infarctus du myocarde* (`deg=14`, `w=35,6868`, `PR=0,4161`), *AVC* (`deg=14`, `w=30,7002`, `PR=0,4746`), *Maladie rénale* (`deg=14`, `w=30,5628`, `PR=1,0158`), *BPCO / Bronchite chronique* (`deg=14`, `w=28,8929`, `PR=0,7214`).
  - `1` composante connexe et `1` communauté `LabelPropagation` (effet direct de la forte densité à seuil `Lift >= 1,05` : limite documentée).

*(Un second run de validation a été exécuté sur le jeu **synthétique** de 3 000 lignes dans `reports/nawal/graphx_output/synthetic/` : `17` sommets, `93` arêtes, densité `0,6838`, `2` communautés LPA.)*

### 4.4 Spark Structured Streaming — Flux SYNTHÉTIQUE local (`reports/nawal/streaming/streaming_metrics.json`)

> **⚠️ DONNÉES 100 % SYNTHÉTIQUES** : ces métriques illustrent uniquement le fonctionnement technique de *Spark Structured Streaming* (source JSON locale sans Kafka). Il ne s'agit pas d'un flux médical réel.

- **Configuration** : `5` micro-batches, `40` événements synthétiques/batch, watermark `60 s`, fenêtre glissante `30 seconds` / glissement `10 seconds`, `trigger(availableNow=True)`, durée totale `143,11 s`.
- **Résultats de la simulation** : **200 événements synthétiques** traités, **8 fenêtres glissantes**, IMC moyen simulé `29,24`, tabagisme simulé `17,0 %`, sédentarité simulée `29,5 %`, hypertension simulée `48,5 %`, score cumulé simulé moyen `1,45 / 5` (`16,5 %` ≥ 3).

---

## 5. Éléments optionnels non exécutés

| Élément | Statut | Remarque |
|---|---|---|
| Entraînement MLlib sur `CHD_MI_BIN` et `MULTI_MORBIDITY` | **Non exécuté** *(optionnel)* | Seule la cible recommandée `DIABETES_BIN` a été entraînée sur les 433 323 lignes ; les deux autres cibles sont prêtes via `--target`. |
| Sensibilité GraphX à seuil plus strict (ex. `--min-weight 1.8`) | **Non exécuté** *(optionnel)* | Permettrait d'observer plusieurs composantes/communautés LPA au lieu d'une seule composante dense. |
| Optimisation d'hyperparamètres (`CrossValidator`) | **Non exécuté** *(hors périmètre)* | Perspective d'amélioration future (coûteux sur 8 Go RAM). |
| Nettoyage Git (`target/`, `src/nawal_graphx/target/`, `data/nawal_streaming/`) | **Optionnel** | Dossiers de build/cache à ajouter au `.gitignore` avant la soumission finale. |

---

## 6. Conclusion et limites

Le pipeline complet **HealthRisk Analytics** — de l'ingestion des **433 323 observations** BRFSS 2023 (52 États/territoires) jusqu'aux modèles **Spark MLlib**, **K-Means**, **GraphX (Scala)**, **Structured Streaming** et au tableau de bord **Streamlit** — est désormais **exécuté en intégralité, sans sous-échantillonnage, sous 8 Go de RAM**. L'audit qualité a permis de corriger un bug majeur de déduplication (`SEQNO` → `(_STATE, SEQNO)`), restaurant `406 879` répondants valides (93,9 % du jeu).

**Limites majeures** : enquête déclarative (biais de mémoire/désirabilité), données transversales interdisant toute conclusion causale, déséquilibre des classes (`14,29 %` diabète), forte densité du graphe à seuil `Lift >= 1,05`, et nature strictement synthétique du flux *Structured Streaming*.
