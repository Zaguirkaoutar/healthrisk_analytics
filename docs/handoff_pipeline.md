# Guide de passation (Handoff) — Kaoutar → Nawal

Ce document décrit exactement l'interface entre le pipeline **Données & Traitement Big Data** (Kaoutar) et les modules **Machine Learning (MLlib), GraphX (Scala) et Structured Streaming** (Nawal).

## 1. Jeu de données prêt pour le Machine Learning

- **Chemin local (Parquet Snappy)** : `data/processed/brfss2023_clean.parquet`
- **Lecture PySpark recommandée** :
  ```python
  df = spark.read.parquet("data/processed/brfss2023_clean.parquet")
  ```
- **Absence de HDFS** : conformité à la répartition finale (lecture directe en local par Spark).

## 2. Variables cibles candidates pour la classification MLlib

| Colonne | Type | Valeurs | Commentaire |
|---|---|---|---|
| `DIABETES_BIN` *(recommandée)* | `int` | `1` (diabète), `0` (non), `NULL` (exclu : grossesse/pré-diabète/NSP) | Cible classique BRFSS ; classes déséquilibrées (~13-14% positifs) → utiliser F1-score, Précision, Rappel, matrice de confusion et éventuellement pondération de classes / sous-échantillonnage. |
| `CHD_MI_BIN` | `int` | `1` (MI/CHD), `0` (non), `NULL` | Basée sur `_MICHD` (plus déséquilibrée, ~8-9%). |
| `MULTI_MORBIDITY` | `int` | `1` (≥ 2 maladies), `0` (0 ou 1) | Utile si l'on veut une cible plus équilibrée. |

> **Attention anti-fuite de données (*data leakage*)** : si la cible est `DIABETES_BIN`, exclure impérativement `DIABETE4`, `DIABETES_LABEL`, `CHRONIC_COUNT`, `ANY_CHRONIC` et `MULTI_MORBIDITY` des variables explicatives !

## 3. Variables explicatives numériques & catégorielles suggérées

- **Numériques** : `BMI`, `PHYSHLTH`, `MENTHLTH`, `POORHLTH`, `DRINKS_PER_WEEK`
- **Catégorielles (à passer en `StringIndexer` + `OneHotEncoder`)** :
  `_AGEG5YR`, `_SEX`, `_IMPRACE`, `_EDUCAG`, `_INCOMG1`, `GENHLTH`, `_SMOKER3`, `_TOTINDA`, `_RFDRHV8`, `_RFBING6`, `_RFHYPE6`, `_RFCHOL3`, `CHECKUP1`, `MEDCOST1`, `MARITAL`

## 4. Entrée utile pour GraphX (Scala)

Les paires de co-occurrence calculées par RDD sont déjà disponibles dans `reports/rdd_results.json` (clé `chronic_cooccurrence_pairs`), et Nawal peut également exporter directement les tables d'associations depuis `data/processed/brfss2023_clean.parquet` pour construire son graphe de facteurs/catégories en Scala / GraphX.

## 5. Intégration dans le tableau de bord Streamlit unique

Kaoutar a isolé la section de Nawal dans un module dédié :
- **Fichier à modifier par Nawal** : [`dashboard/advanced_section.py`](../dashboard/advanced_section.py)
- **Fonction appelée par `dashboard/app.py`** : `render_advanced_section()`

Aucun conflit Git avec les onglets statistiques (sections 1 à 5 de `dashboard/app.py`).
