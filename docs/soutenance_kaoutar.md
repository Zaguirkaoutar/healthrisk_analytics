# Support de soutenance — Partie KAWTAR (Données & Traitement Big Data)

Projet : **HealthRisk Analytics** — EMSI 2026/2027  
Module : Processus décisionnel Big Data — Encadrante : **Pr. BENHADDI Meriem**  
Binôme : **Kawtar** (Données, Spark RDD/SQL, EDA, Dashboard stat.) & **Nawal** (MLlib, GraphX, Streaming)

---

## Diapositive 1 — Titre & périmètre de Kawtar
- **Titre** : HealthRisk Analytics — Chaîne de données et analyses Big Data (BRFSS 2023)
- **Rôle de Kawtar** : Ingestion, nettoyage traçable, stockage Parquet, traitements distribués Spark (RDD & DataFrames), analyses Spark SQL / EDA et tableau de bord statistique.
- **Note orale** : rappeler en une phrase que le projet étudie des **associations statistiques déclaratives** et ne fournit aucun diagnostic médical.

## Diapositive 2 — Source des données : CDC BRFSS 2023
- Enquête publique officielle (*Behavioral Risk Factor Surveillance System*, 2023)
- Fichier `LLCP2023.XPT` (SAS Transport) + codebook officiel CDC
- Volume annoncé : **433 323 observations** et **~345–350 variables**
- Thématiques couvertes : santé générale, maladies chroniques, mode de vie, anthropométrie, démographie, accès aux soins.

## Diapositive 3 — Architecture locale retenue (sans HDFS / sans Kafka)
```text
CDC LLCP2023.XPT
   │  (conversion par blocs pyreadstat + pyarrow)
   ▼
Parquet brut local  ──► Inspection Spark (schéma, NULL, doublons)
   │
   ▼
Nettoyage Spark traçable (règles Codebook 2023 + journal d'audit)
   │
   ▼
data/processed/brfss2023_clean.parquet (Snappy)
   ├──► API RDD (co-occurrences, join FIPS, aggregate, benchmark)
   ├──► Spark SQL (12 requêtes + corrélations Pearson)
   ├──► Dashboard Streamlit / Plotly (Kawtar)
   └──► Handoff vers Nawal (MLlib / GraphX / Streaming)
```

## Diapositive 4 — Stratégie de nettoyage & traçabilité
- **Problème BRFSS** : codes spéciaux qui faussent les moyennes s'ils sont traités comme des nombres.
- **Règles clés appliquées** (`src/clean_data.py`) :
  - `88 → 0` jour (`PHYSHLTH`, `MENTHLTH`, `POORHLTH`)
  - `7 / 9`, `77 / 99`, `14`, `777 / 999`, `7777 / 9999` → `NULL`
  - Contrôles de cohérence : jours `[0, 30]`, `_DRNKWK2` `[0, 98999]`, IMC `[10, 90]`
  - Normalisation `_BMI5 / 100.0` → `BMI` et `_DRNKWK2 / 100.0` → `DRINKS_PER_WEEK`
  - Déduplication `SEQNO` + journal d'audit automatique (`cleaning_audit_log.md`).
- **Chiffre clé à afficher** : taille brute vs Parquet Snappy nettoyé (`[rapport storage_benchmark.json]`).

## Diapositive 5 — Traitements distribués Spark RDD
- Opérations démontrées : `map`, `filter`, `flatMap`, `mapValues`, `reduceByKey`, `groupByKey`, `join`, `sortBy`, `aggregate`, `distinct`, `count`, `take`, `collectAsMap`.
- Cas d'usage marquant : détection des **co-occurrences de maladies chroniques** (`flatMap` + combinaisons + `reduceByKey`) et **jointure FIPS**.
- Benchmark pédagogique : `reduceByKey` (agrégation locale avant *shuffle*) vs `groupByKey` (`[chiffres de rdd_results.json]`).

## Diapositive 6 — Analyses Spark SQL & EDA
- **12 requêtes Spark SQL** sur vue temporaire `brfss` :
  - KPI globaux & prévalence des maladies chroniques
  - Profils démographiques : âge, sexe, éducation, revenu
  - Facteurs comportementaux : tabagisme, activité physique, binge drinking, catégorie d'IMC, score cumulé (0–5)
  - Répartition par État (`_STATE`) + matrice de corrélation de Pearson (`stat.corr`).

## Diapositive 7 — Démonstration du tableau de bord Streamlit
- Montrer en direct les 5 sections statistiques (`streamlit run dashboard/app.py`) :
  1. KPIs & prévalence
  2. Qualité des données & journal de nettoyage
  3. Spark RDD & SQL (avec affichage du code SQL)
  4. Profils démographiques
  5. Mode de vie & corrélations
- Montrer la **section 6 (`dashboard/nawal_section.py`)** prévue pour l'intégration de Nawal.

## Diapositive 8 — Passation vers Nawal & limites méthodologiques
- **Livrable transmis à Nawal** : `data/processed/brfss2023_clean.parquet` + `docs/handoff_nawal.md`.
- **Cible ML recommandée** : `DIABETES_BIN` (attention au déséquilibre des classes et à la fuite de données sur `CHRONIC_COUNT`).
- **Limites** : biais déclaratifs, données transversales (aucune causalité), pas de diagnostic individuel.
