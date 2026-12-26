# Contenu des diapositives & scénario de démonstration — Soutenance HealthRisk Analytics

- **Projet** : HealthRisk Analytics — Plateforme Big Data d'analyse des facteurs associés aux maladies chroniques (CDC BRFSS 2023)
- **Établissement** : EMSI — 2026/2027 | **Module** : Processus décisionnel Big Data
- **Encadrante** : Pr. BENHADDI Meriem
- **Binôme** : **Kawtar** & **Nawal**
- **Durée conseillée** : 12 à 15 min de présentation + 4 à 5 min de démonstration live

> **Règle d'or à rappeler dès l'introduction** : données d'enquête déclarative → **associations statistiques**, **aucune causalité**, **aucun diagnostic médical**. Flux streaming → **100 % synthétique**.

---

## Partie I — Plan des diapositives (13 slides)

### Slide 1 — Titre
- **HealthRisk Analytics** — Plateforme Big Data Apache Spark / PySpark
- Données publiques : **CDC BRFSS 2023** (`LLCP2023.XPT` — **433 323 lignes**, **52 États/territoires**)
- Binôme : Kawtar & Nawal | Encadrante : Pr. BENHADDI Meriem | EMSI 2026/2027

### Slide 2 — Contexte, problématique & précaution méthodologique
- Enjeu : exploiter un dataset public de santé de **433 323 observations** pour explorer les facteurs associés aux maladies chroniques.
- Problématique : *Comment combiner traitement distribué Spark, Machine Learning, graphes et streaming pour produire une analyse décisionnelle lisible sur une machine standard (8 Go RAM) ?*
- Encadré visible : **Enquête déclarative ≠ dossier médical • Association ≠ causalité • Pas de diagnostic**.

### Slide 3 — Données CDC BRFSS 2023 & répartition du travail
- Volume complet traité : **433 323 observations × 350 variables** (`brfss2023_raw.parquet`, `38,57 Mo`).
- **Kawtar** : Ingestion, nettoyage traçable, Parquet Snappy, RDD, Spark SQL (13 requêtes), EDA, dashboard (sections 1 à 5).
- **Nawal** : MLlib (LR & RF), K-Means, GraphX (Scala), Structured Streaming (synthétique), dashboard (section 6).

### Slide 4 — Architecture technique locale
```text
LLCP2023.XPT (CDC) ─► Parquet brut (433 323 × 350, 38,57 Mo)
   ─► Inspection & Nettoyage Spark ─► brfss2023_clean.parquet (13,79 Mo, 70 col.)
        ├──► Kawtar : Spark RDD + Spark SQL (13 req.) + EDA CSV
        ├──► Nawal  : Spark MLlib (LR, RF) + K-Means + PCA
        ├──► Nawal  : Spark GraphX (Scala 2.12 / spark-submit)
        └──► Dashboard Streamlit + Plotly (6 sections intégrées)
Flux JSON synthétique local ─► Spark Structured Streaming ─► Onglet 5 (Nawal)
```
- **Choix d'architecture** : sans HDFS ni Kafka (Parquet Snappy local + JSON local) ; Spark `local[2]`, `driver.memory=2g`, `shuffle.partitions=8`.

### Slide 5 — Rigueur qualité : détection & correction du bug `SEQNO`
- **Constat initial** : `brfss2023_clean.parquet` ne comptait que `26 444` lignes (7 États) !
- **Cause racine identifiée** : dans BRFSS 2023, `SEQNO` repart à `2023000001` **dans chaque État** (`406 879` collisions inter-États).
- **Correctif** : `dropDuplicates(["SEQNO"])` → **`dropDuplicates(["_STATE", "SEQNO"])`** (`0` doublon réel).
- **Résultat** : **433 323 lignes restaurées** sur **52 États/territoires**, puis **tout le pipeline relancé de bout en bout sans sous-échantillonnage**.

### Slide 6 — Nettoyage & optimisation Parquet (Kawtar)
- Règles codebook CDC (`35,40 s`) :
  - `88 → 0` jour : `PHYSHLTH` (**256 565**), `MENTHLTH` (**257 026**), `POORHLTH` (**128 905**)
  - Codes `7/9/14/77/99/777/999/7777/9999/99900` → `NULL`
  - `_BMI5 / 100 → BMI` (`26` valeurs aberrantes neutralisées) et `_DRNKWK2 / 100 → DRINKS_PER_WEEK`
  - Variables dérivées : `DIABETES_BIN`, `CHD_MI_BIN`, `CHRONIC_COUNT`, `MULTI_MORBIDITY`, `LIFESTYLE_RISK_SCORE`.
- Stockage Parquet Snappy : **`38,57 Mo → 13,79 Mo`** (**-64,24 %**), lecture `count()` en **`0,33 s`**.

### Slide 7 — Spark RDD & Spark SQL / EDA (Kawtar, `n = 433 323`)
- **14 opérations RDD** (`142,25 s`) ; benchmark **`reduceByKey` (`7,829 s`) vs `groupByKey` (`8,623 s`)**.
- Top co-occurrences RDD : *Arthrite + Dépression* (**38 760**, `8,94 %`), *Arthrite + Diabète* (**30 965**, `7,15 %`).
- KPIs Spark SQL (`76,32 s`) : IMC moyen **28,47**, ≥ 1 maladie **63,43 %**, multimorbidité **34,81 %**, diabète **14,29 %**, sédentarité **24,66 %**.
- Associations EDA marquantes : diabète **1,18 %** (18-24 ans) → **23,83 %** (75-79 ans) ; sédentaires **23,33 %** vs actifs **11,32 %** ; obésité **23,31 %** vs poids normal **6,99 %** ; BPCO fumeurs quotidiens **23,17 %** vs non-fumeurs **3,21 %**.

### Slide 8 — Classification Spark MLlib & anti-leakage (Nawal)
- Cible : **`DIABETES_BIN`** (**`418 492`** lignes labellisées, **14,29 %** positifs ; train `334 603` / test `83 889`).
- Pipeline anti-fuite : exclusion de `DIABETE4`, `DIABETES_LABEL`, `CHRONIC_COUNT`, `ANY_CHRONIC`, `MULTI_MORBIDITY`.
- Prétraitement dans le `Pipeline` Spark : `Imputer(median)` + `StringIndexer` + `OneHotEncoder` + `VectorAssembler` + pondération de classe (`w0=0,5833`, `w1=3,4999`).
- Modèles : **Logistic Regression** (avec `StandardScaler`) et **Random Forest** (`60` arbres, profondeur `8`).

### Slide 9 — Comparaison des modèles MLlib (`test = 83 889`)
| Métrique | Logistic Regression | Random Forest |
|---|---|---|
| Accuracy | **`0,7284`** | `0,7195` |
| Précision (1) | **`0,3213`** | `0,3100` |
| Rappel (1) | **`0,7962`** | `0,7732` |
| F1-score (1) | **`0,4578`** | `0,4426` |
| ROC-AUC | **`0,8331`** | `0,8205` |
| Temps d'entraînement | **`39,12 s`** | `94,29 s` |
- **Insight clé** : la **Logistic Regression** gagne sur toutes les métriques et est **2,4× plus rapide**.
- Variables les plus associées : `BMI`, `GENHLTH`, `_AGEG5YR`, `_RFHYPE6`, `_RFCHOL3`, `CHECKUP1`.

### Slide 10 — Clustering K-Means Spark MLlib (Nawal, `n = 433 323`)
- 9 variables normalisées (`StandardScaler`), `K` testé de 2 à 6 (`154,53 s`, sans sous-échantillonnage).
- Meilleur **Silhouette Score** : **`0,5629`** pour **`K = 2`** (variance PCA 2D : `41,67 %`).
- **Profil 0** (`16,20 %`, `n = 70 185`) : forte gêne physique/mentale (`PHYSHLTH = 19,79 j`, `POORHLTH = 15,07 j`, diabète *post-hoc* **`26,62 %`**, multimorbidité **`66,34 %`**).
- **Profil 1** (`83,80 %`, `n = 363 138`) : proche de la moyenne (`PHYSHLTH = 1,39 j`, diabète *post-hoc* **`11,94 %`**, multimorbidité **`28,71 %`**).
- *Rappel* : profils exploratoires, pas de diagnostic médical.

### Slide 11 — Analyse de graphe GraphX en Scala (Nawal)
- Module Scala indépendant (`src/nawal_graphx`), exécuté via `spark-submit` (Spark 3.5 / Scala 2.12, **`30,82 s`**).
- Graphe : **17 sommets** (11 maladies + 6 facteurs), **102 arêtes** (`Lift ≥ 1,05`), densité **`0,7500`**, degré moyen **`12,000`**.
- Top paires par Lift : *Infarctus ↔ Maladie coronarienne* (**`8,35`**), *Alcool excessif ↔ Binge drinking* (**`5,89`**), *Infarctus ↔ AVC* (**`4,67`**).
- Limite observée : 1 composante connexe et 1 communauté LPA à ce seuil dense → un seuil plus strict (`≥ 1,8`) segmenterait mieux les communautés.

### Slide 12 — Structured Streaming synthétique (Nawal)
- Bandeau avertissement : **ÉVÉNEMENTS 100 % SYNTHÉTIQUES** (source JSON locale, sans Kafka).
- Technique : `readStream` + `withWatermark("event_timestamp", "60 seconds")` + fenêtre glissante `30 s / 10 s` + `foreachBatch`.
- Résultats de la simulation : **200 événements**, **5 micro-batches**, **8 fenêtres glissantes**, IMC moyen simulé `29,24`, score cumulé simulé `1,45 / 5`.

### Slide 13 — Conclusion, limites & perspectives
- **Réalisations** : pipeline Big Data complet validé sur les **433 323 lignes** (52 États) sous **8 Go RAM**, dashboard unifié, rapport et tests automatisés.
- **Limites** : enquête déclarative (biais), pas de causalité, déséquilibre `14,29 %`, forte densité du graphe à `Lift ≥ 1,05`.
- **Perspectives** : entraîner `CHD_MI_BIN` et `MULTI_MORBIDITY`, affiner le seuil GraphX (`Lift ≥ 1,8`), optimiser les hyperparamètres (`CrossValidator`).

---

## Partie II — Scénario de démonstration live (~5 minutes)

### Préparation avant de monter sur scène
```cmd
cd C:\Users\huawe\Desktop\healthrisk_analytics
.venv\Scripts\streamlit.exe run dashboard\app.py
```
Ouvrir l'onglet navigateur sur `http://localhost:8501` **avant** le début de la soutenance (ne pas lancer de job Spark lourd pendant la présentation sur un PC de 8 Go RAM).

### Déroulé minuté

| Temps | Intervenant | Action à l'écran | Phrase clé à dire |
|---|---|---|---|
| `0:00 – 0:45` | Kawtar | Section **1. Vue d'ensemble & KPIs** | Présenter BRFSS 2023 complet (**433 323** répondants, **52** États), l'encadré précaution méthodologique et les KPIs. |
| `0:45 – 1:30` | Kawtar | Section **2. Qualité & Nettoyage** | Montrer le journal de nettoyage (`0` doublon sur `(_STATE, SEQNO)`), mentionner le bug `SEQNO` trouvé et corrigé, et le gain Parquet (-64,2 %). |
| `1:30 – 2:15` | Kawtar | Section **3. Spark RDD & SQL** + **5. Mode de vie** | Montrer `reduceByKey` vs `groupByKey`, une requête SQL réelle et la heatmap de corrélation Pearson. |
| `2:15 – 3:15` | Nawal | Section **6. Espace Nawal** → Onglets **Machine Learning** & **Comparaison** | Choisir la source `BRFSS 2023 réel`, ouvrir l'accordéon **anti-data leakage**, montrer que LR bat RF (`AUC 0,833`, `F1 0,458`). |
| `3:15 – 4:00` | Nawal | Onglet **Clustering K-Means** | Montrer la courbe Silhouette (`K=2`, `0,563`), la projection PCA 2D et la heatmap des z-scores (insister : *post-hoc*, pas un diagnostic). |
| `4:00 – 4:35` | Nawal | Onglet **Analyse GraphX** | Montrer le graphe interactif généré par le job Scala GraphX (`17 sommets, 102 arêtes`), commenter Lift & limite LPA. |
| `4:35 – 5:00` | Nawal | Onglet **Structured Streaming** | Pointer l'avertissement **SYNTHÉTIQUE**, montrer les 8 fenêtres glissantes et la courbe actualisée. |

### Plan B (en cas de souci technique)
- Garder [rapport_final.md](rapport_final.md) ouvert dans un second onglet pour montrer immédiatement les tableaux de résultats réels.
- Ne **jamais** exécuter `python run_pipeline.py` en live devant le jury (trop long sur 8 Go RAM).

### Questions probables du jury & réponses courtes
1. **Comment avez-vous garanti la qualité des données ?** → *Inspection Spark initiale + correction de la clé de déduplication (`SEQNO` seul perdait 93,9 % des lignes ; `(_STATE, SEQNO)` conserve les 433 323 répondants et 52 États).*
2. **Pourquoi `PR-AUC` ~`0,43` et `Précision` ~`0,32` en MLlib ?** → *La cible `DIABETES_BIN` est déséquilibrée (`14,29 %`). La pondération de classe maximise le rappel (`~80 %`) au prix de faux positifs.*
3. **Pourquoi la Logistic Regression dépasse-t-elle Random Forest ?** → *Avec l'encodage one-hot et le bruit d'enquête déclarative, un modèle linéaire régularisé généralise mieux et s'entraîne 2,4× plus vite.*
4. **Pourquoi une seule communauté GraphX en LPA ?** → *À `Lift ≥ 1,05`, la densité est élevée (`0,750`). Relever le seuil (ex. `≥ 1,8`) isole les sous-groupes cardiovasculaires, métaboliques et alcool.*
5. **Le streaming utilise-t-il des données de vrais patients ?** → *Non, uniquement des événements synthétiques générés localement, explicitement marqués `is_synthetic: true`.*
