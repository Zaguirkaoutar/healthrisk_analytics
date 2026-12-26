# Module GraphX (Scala) — HealthRisk Analytics (Nawal)

Ce module Scala indépendant construit et analyse un **graphe de relations statistiques** entre maladies chroniques déclarées et facteurs de risque comportementaux à l'aide d'**Apache Spark GraphX**.

## 1. Méthode de construction du graphe

- **Sommets (`vertices.csv`)** : chaque sommet représente une condition chronique déclarée (ex. *Diabète*, *Arthrite*, *Asthme*, *Maladie coronarienne*) ou un facteur de risque (ex. *Hypertension déclarée*, *Sédentarité*, *Obésité*).
- **Arêtes (`edges.csv`)** : une arête relie deux facteurs co-occurrents avec :
  - `cooccurrence_count` : nombre de répondants déclarant simultanément les deux facteurs ;
  - `lift` : $\text{Lift}(A, B) = \frac{P(A \cap B)}{P(A) \cdot P(B)}$ (utilisé par défaut comme poids statistique ; `Lift > 1` indique une association positive au-delà du hasard) ;
  - `jaccard` : indice de Jaccard $|A \cap B| / |A \cup B|$.
- **Indicateurs calculés avec Spark GraphX** :
  - Degrés simples (`degrees`) et pondérés (`aggregateMessages`) ;
  - Composantes connexes (`connectedComponents`) ;
  - Communautés par propagation de labels (`LabelPropagation.run`) ;
  - Centralité PageRank (`pageRank`) ;
  - Nombre de triangles (`triangleCount`) et densité globale.

## 2. Limites méthodologiques

1. **Association ≠ causalité** : un Lift élevé traduit une co-occurrence statistique plus fréquente que l'indépendance, pas un lien causal.
2. **Données déclaratives** : variables issues d'une enquête téléphonique (BRFSS 2023) ou d'un jeu synthétique de test, jamais de dossiers hospitaliers.
3. **Effet de seuil** : le paramètre `--min-weight` filtre les arêtes faibles et influence directement les composantes connexes et les communautés.
4. **Label Propagation (LPA)** : sur un graphe dense ou de petite taille, LPA peut regrouper la majorité des sommets en une seule communauté.

## 3. Étape 1 : Préparer les fichiers d'entrée (`vertices.csv` & `edges.csv`)

Depuis la racine du projet sous Windows CMD :

```cmd
.venv\Scripts\python.exe -m src.nawal_graphx_export --source synthetic
```

Lorsque le fichier Parquet réel de Kawtar (`data\processed\brfss2023_clean.parquet`) sera disponible :

```cmd
.venv\Scripts\python.exe -m src.nawal_graphx_export --source brfss
```

## 4. Étape 2 : Compiler le JAR Scala avec Maven (Java 17 requis)

```cmd
set JAVA_HOME=C:\Users\huawe\AppData\Local\Programs\Eclipse Adoptium\jdk-17.0.17.10-hotspot
set PATH=%JAVA_HOME%\bin;%PATH%
cd src\nawal_graphx
mvn clean package -DskipTests
```

Cela produit : `src\nawal_graphx\target\nawal-graphx-1.0.0.jar`.

## 5. Étape 3 : Exécuter avec `spark-submit` (Spark 3.5)

> Attention : sur votre poste, `SPARK_HOME` système pointe vers Spark 4.2.1. Utilisez le `spark-submit` embarqué dans `.venv` (PySpark 3.5.10) pour rester aligné avec le JAR compilé en Spark 3.5 / Scala 2.12.

```cmd
set JAVA_HOME=C:\Users\huawe\AppData\Local\Programs\Eclipse Adoptium\jdk-17.0.17.10-hotspot
set PATH=%JAVA_HOME%\bin;%PATH%
set SPARK_HOME=%CD%\..\..\.venv\Lib\site-packages\pyspark

"%SPARK_HOME%\bin\spark-submit.cmd" ^
  --class HealthRiskGraphX ^
  --master "local[*]" ^
  target\nawal-graphx-1.0.0.jar ^
  --vertices ..\..\reports\nawal\graphx_input\synthetic\vertices.csv ^
  --edges    ..\..\reports\nawal\graphx_input\synthetic\edges.csv ^
  --output   ..\..\reports\nawal\graphx_output\synthetic ^
  --min-weight 1.1 ^
  --source-label "Jeu synthétique provisoire" ^
  --is-synthetic true
```

Les sorties générées (`graphx_nodes.csv`, `graphx_edges.csv`, `graphx_summary.json`) sont automatiquement chargées par l'onglet **Analyse GraphX** du dashboard Streamlit !
