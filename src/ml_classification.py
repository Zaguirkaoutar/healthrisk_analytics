# -*- coding: utf-8 -*-
"""
Module A (Nawal) — Classification supervisée avec Apache Spark MLlib.

Modèles entraînés :
  1. Logistic Regression (avec StandardScaler pour une bonne convergence)
  2. Random Forest Classifier

Fonctionnalités :
  - Sélection stricte de la cible conforme au codebook BRFSS 2023 (`DIABETES_BIN` par défaut)
  - Protection anti-fuite de données (data leakage) : exclusion explicite et tracée
    des variables révélant directement la cible (ex. DIABETE4, CHRONIC_COUNT, etc.)
  - Gestion des valeurs manquantes INSIDE le Pipeline Spark (Imputer médian sur
    le train uniquement + catégorie manquante explicite `-1` pour les catégorielles)
  - Encodage `StringIndexer` + `OneHotEncoder`
  - Assemblage `VectorAssembler`
  - Pondération de classes optionnelle (utile sur cibles déséquilibrées ~13-14 %)
  - Évaluation complète : Accuracy, Precision, Recall, F1-score (classe positive ET weighted),
    ROC-AUC, PR-AUC, Matrice de confusion, points ROC et importances / coefficients
  - Export JSON structuré distinguant explicitement données synthétiques vs BRFSS réelles
"""

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import src.advanced_config  # noqa: F401 — active la compatibilité distutils (Python 3.12 + PySpark 3.5)
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
)
from pyspark.ml.feature import (
    Imputer,
    OneHotEncoder,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from src.advanced_config import (
    BRFSS_CLEAN_PARQUET,
    DEFAULT_CATEGORICAL_FEATURES,
    DEFAULT_NUMERIC_FEATURES,
    DEFAULT_TARGET_COL,
    DISCLAIMER_SURVEY,
    DISCLAIMER_SYNTHETIC,
    FEATURE_LABELS_FR,
    LEAKAGE_EXCLUSIONS,
    NON_FEATURE_COLS,
    SUPPORTED_TARGETS,
    ensure_advanced_directories,
    get_ml_report_path,
    get_spark_session_adv,
)
from src.advanced_data import load_dataset


def select_ml_features(
    available_columns: List[str],
    target_col: str = DEFAULT_TARGET_COL,
    numeric_candidates: Optional[List[str]] = None,
    categorical_candidates: Optional[List[str]] = None,
) -> Tuple[List[str], List[str], List[str]]:
    """
    Sélectionne les variables explicatives disponibles en excluant STRICTEMENT
    toutes les variables présentant un risque de fuite de données (data leakage)
    ainsi que les identifiants/métadonnées.

    Retourne `(numeric_features, categorical_features, excluded_leakage_cols)`.
    """
    if target_col not in SUPPORTED_TARGETS:
        raise ValueError(
            f"Cible non supportée : {target_col!r}. Choix autorisés : {list(SUPPORTED_TARGETS)}"
        )
    if target_col not in available_columns:
        raise ValueError(f"La colonne cible {target_col!r} est absente du DataFrame.")

    available_set = set(available_columns)
    leakage_set = set(LEAKAGE_EXCLUSIONS.get(target_col, {target_col}))
    forbidden = leakage_set | NON_FEATURE_COLS

    num_cands = numeric_candidates if numeric_candidates is not None else DEFAULT_NUMERIC_FEATURES
    cat_cands = categorical_candidates if categorical_candidates is not None else DEFAULT_CATEGORICAL_FEATURES

    numeric_features = [c for c in num_cands if c in available_set and c not in forbidden]
    categorical_features = [c for c in cat_cands if c in available_set and c not in forbidden]
    excluded_leakage = sorted([c for c in leakage_set if c in available_set])

    if not numeric_features and not categorical_features:
        raise ValueError("Aucune variable explicative valide n'est disponible après filtrage anti-leakage.")

    return numeric_features, categorical_features, excluded_leakage


def prepare_ml_dataframe(
    df: DataFrame,
    target_col: str,
    numeric_features: List[str],
    categorical_features: List[str],
    use_class_weights: bool = True,
) -> Tuple[DataFrame, Dict[str, float]]:
    """
    Prépare le DataFrame pour l'entraînement Spark MLlib :
      - Supprime uniquement les lignes où la cible est NULL.
      - Caste la cible en Double (`label`) et les variables numériques en Double.
      - Remplace les NULL des variables catégorielles par la modalité explicite `"-1"`
        afin de ne pas perdre d'observations lors de `StringIndexer`.
      - Calcule éventuellement des poids de classe inversement proportionnels à la fréquence.
    """
    selected_cols = [target_col] + numeric_features + categorical_features
    work_df = df.select(*selected_cols).filter(F.col(target_col).isNotNull())
    work_df = work_df.withColumn("label", F.col(target_col).cast(DoubleType()))
    # S'assure que la cible est strictement binaire (0.0 ou 1.0)
    work_df = work_df.filter(F.col("label").isin(0.0, 1.0))

    for col_name in numeric_features:
        work_df = work_df.withColumn(
            col_name,
            F.when(F.isnan(F.col(col_name).cast(DoubleType())), F.lit(None).cast(DoubleType()))
            .otherwise(F.col(col_name).cast(DoubleType())),
        )

    cat_str_cols = []
    for col_name in categorical_features:
        str_col = f"{col_name}__cat"
        work_df = work_df.withColumn(
            str_col,
            F.coalesce(F.col(col_name).cast("string"), F.lit("-1")),
        )
        cat_str_cols.append(str_col)

    class_counts_rows = work_df.groupBy("label").count().collect()
    counts_map = {float(r["label"]): int(r["count"]) for r in class_counts_rows}
    n_total = sum(counts_map.values())
    n_pos = counts_map.get(1.0, 0)
    n_neg = counts_map.get(0.0, 0)

    if n_pos == 0 or n_neg == 0:
        raise ValueError(
            f"La cible {target_col!r} ne contient pas les deux classes (0 et 1). "
            f"Distribution observée : {counts_map}"
        )

    w_neg = (n_total / (2.0 * n_neg)) if use_class_weights else 1.0
    w_pos = (n_total / (2.0 * n_pos)) if use_class_weights else 1.0

    work_df = work_df.withColumn(
        "class_weight",
        F.when(F.col("label") == 1.0, F.lit(float(w_pos))).otherwise(F.lit(float(w_neg))),
    )

    stats = {
        "total_labeled_rows": int(n_total),
        "positive_rows": int(n_pos),
        "negative_rows": int(n_neg),
        "positive_rate_pct": round((n_pos / n_total) * 100.0, 2),
        "class_weight_0": round(w_neg, 4),
        "class_weight_1": round(w_pos, 4),
        "use_class_weights": bool(use_class_weights),
    }
    return work_df, stats


def build_feature_stages(
    numeric_features: List[str],
    categorical_features: List[str],
) -> Tuple[List, List[str]]:
    """
    Construit les étapes Spark MLlib de préparation des features :
      Imputer (médiane) + StringIndexer + OneHotEncoder + VectorAssembler.
    """
    stages = []
    assembled_inputs = []

    if numeric_features:
        imputed_cols = [f"{c}__imp" for c in numeric_features]
        imputer = Imputer(
            strategy="median",
            inputCols=numeric_features,
            outputCols=imputed_cols,
        )
        stages.append(imputer)
        assembled_inputs.extend(imputed_cols)

    if categorical_features:
        raw_cat_cols = [f"{c}__cat" for c in categorical_features]
        indexed_cols = [f"{c}__idx" for c in categorical_features]
        ohe_cols = [f"{c}__ohe" for c in categorical_features]

        indexer = StringIndexer(
            inputCols=raw_cat_cols,
            outputCols=indexed_cols,
            handleInvalid="keep",
        )
        encoder = OneHotEncoder(
            inputCols=indexed_cols,
            outputCols=ohe_cols,
            handleInvalid="keep",
            dropLast=False,
        )
        stages.extend([indexer, encoder])
        assembled_inputs.extend(ohe_cols)

    assembler = VectorAssembler(
        inputCols=assembled_inputs,
        outputCol="raw_features",
        handleInvalid="keep",
    )
    stages.append(assembler)
    return stages, assembled_inputs


def _extract_feature_names_from_assembler(predictions: DataFrame) -> List[str]:
    """Récupère les noms détaillés des colonnes après OneHotEncoder/VectorAssembler."""
    try:
        meta = predictions.schema["raw_features"].metadata
        ml_attr = meta.get("ml_attr", {})
        attrs = ml_attr.get("attrs", {})
        ordered = []
        for attr_type in ("numeric", "binary", "nominal"):
            for entry in attrs.get(attr_type, []):
                ordered.append((entry["idx"], entry["name"]))
        ordered.sort(key=lambda x: x[0])
        return [name for _, name in ordered]
    except Exception:
        return []


def _humanize_feature_name(raw_name: str) -> str:
    """Rend lisible un nom issu du Pipeline Spark (ex. `_AGEG5YR__ohe_7`)."""
    base = raw_name.split("__")[0]
    label = FEATURE_LABELS_FR.get(base, base)
    if "__ohe_" in raw_name:
        cat_val = raw_name.split("__ohe_")[-1]
        if cat_val == "-1":
            return f"{label} [Manquant]"
        return f"{label} [code={cat_val}]"
    return label


def compute_confusion_and_metrics(predictions: DataFrame) -> dict:
    """
    Calcule toutes les métriques de classification binaire à partir des prédictions Spark :
      - Accuracy
      - Precision / Recall / F1-score (classe positive 1.0 ET moyenne pondérée weighted)
      - ROC-AUC & PR-AUC
      - Matrice de confusion complète (TN, FP, FN, TP)
      - Courbe ROC échantillonnée (points FPR/TPR) pour Plotly
    """
    eval_acc = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy"
    )
    eval_prec_w = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="weightedPrecision"
    )
    eval_rec_w = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="weightedRecall"
    )
    eval_f1_w = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="f1"
    )
    eval_roc = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    eval_pr = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    )

    accuracy = float(eval_acc.evaluate(predictions))
    precision_weighted = float(eval_prec_w.evaluate(predictions))
    recall_weighted = float(eval_rec_w.evaluate(predictions))
    f1_weighted = float(eval_f1_w.evaluate(predictions))
    roc_auc = float(eval_roc.evaluate(predictions))
    pr_auc = float(eval_pr.evaluate(predictions))

    # Matrice de confusion calculée côté Spark (sans ramener tout le dataset)
    cm_rows = (
        predictions.groupBy("label", "prediction")
        .count()
        .collect()
    )
    cm = {(0, 0): 0, (0, 1): 0, (1, 0): 0, (1, 1): 0}
    for r in cm_rows:
        key = (int(round(r["label"])), int(round(r["prediction"])))
        if key in cm:
            cm[key] = int(r["count"])

    tn, fp, fn, tp = cm[(0, 0)], cm[(0, 1)], cm[(1, 0)], cm[(1, 1)]
    precision_pos = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall_pos = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1_pos = (
        2.0 * precision_pos * recall_pos / (precision_pos + recall_pos)
        if (precision_pos + recall_pos) > 0
        else 0.0
    )
    specificity = tn / (tn + fp) if (tn + fp) > 0 else 0.0

    # Courbe ROC approchée par seuils (calculée via comptage Spark agrégé sur 51 seuils)
    # Limite fortement la collecte mémoire même sur 433k lignes BRFSS.
    from pyspark.ml.functions import vector_to_array

    scored_df = predictions.select(
        F.col("label").cast(DoubleType()).alias("label"),
        F.round(vector_to_array(F.col("probability"))[1] * F.lit(50.0)).alias("bin"),
    )
    bin_rows = scored_df.groupBy("bin").agg(
        F.sum(F.when(F.col("label") == 1.0, 1).otherwise(0)).alias("pos"),
        F.sum(F.when(F.col("label") == 0.0, 1).otherwise(0)).alias("neg"),
    ).collect()

    bin_map = {int(r["bin"]): (int(r["pos"]), int(r["neg"])) for r in bin_rows if r["bin"] is not None}
    total_pos = sum(p for p, _ in bin_map.values())
    total_neg = sum(n for _, n in bin_map.values())

    roc_points = []
    cum_tp = 0
    cum_fp = 0
    for b in range(50, -1, -1):
        p_b, n_b = bin_map.get(b, (0, 0))
        cum_tp += p_b
        cum_fp += n_b
        fpr = cum_fp / total_neg if total_neg > 0 else 0.0
        tpr = cum_tp / total_pos if total_pos > 0 else 0.0
        roc_points.append({"threshold": round(b / 50.0, 2), "fpr": round(fpr, 4), "tpr": round(tpr, 4)})

    return {
        "metrics": {
            "accuracy": round(accuracy, 4),
            "precision_pos": round(precision_pos, 4),
            "recall_pos": round(recall_pos, 4),
            "f1_pos": round(f1_pos, 4),
            "precision_weighted": round(precision_weighted, 4),
            "recall_weighted": round(recall_weighted, 4),
            "f1_weighted": round(f1_weighted, 4),
            "specificity": round(specificity, 4),
            "roc_auc": round(roc_auc, 4),
            "pr_auc": round(pr_auc, 4),
        },
        "confusion_matrix": {
            "tn": tn,
            "fp": fp,
            "fn": fn,
            "tp": tp,
            "matrix": [[tn, fp], [fn, tp]],
            "labels": ["Négatif (0)", "Positif (1)"],
        },
        "roc_curve": roc_points,
    }


def run_ml_classification(
    df: DataFrame,
    source_meta: dict,
    target_col: str = DEFAULT_TARGET_COL,
    train_ratio: float = 0.8,
    seed: int = 42,
    use_class_weights: bool = True,
    rf_num_trees: int = 60,
    rf_max_depth: int = 8,
    lr_max_iter: int = 60,
    lr_reg_param: float = 0.05,
    save_report: bool = True,
) -> dict:
    """
    Exécute le pipeline complet de classification Spark MLlib (Logistic Regression
    et Random Forest) sur le DataFrame fourni et retourne un rapport complet.
    """
    t0 = time.perf_counter()

    numeric_features, categorical_features, excluded_leakage = select_ml_features(
        available_columns=df.columns,
        target_col=target_col,
    )

    work_df, class_stats = prepare_ml_dataframe(
        df=df,
        target_col=target_col,
        numeric_features=numeric_features,
        categorical_features=categorical_features,
        use_class_weights=use_class_weights,
    )

    train_df, test_df = work_df.randomSplit([train_ratio, 1.0 - train_ratio], seed=seed)
    train_df = train_df.cache()
    test_df = test_df.cache()
    train_count = int(train_df.count())
    test_count = int(test_df.count())

    if train_count < 10 or test_count < 5:
        train_df.unpersist()
        test_df.unpersist()
        raise ValueError(
            f"Jeu de données trop petit après split : train={train_count}, test={test_count}."
        )

    # ---- Modèle 1 : Logistic Regression ----
    lr_stages, _ = build_feature_stages(numeric_features, categorical_features)
    lr_scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="scaled_features",
        withMean=False,
        withStd=True,
    )
    lr_model_est = LogisticRegression(
        featuresCol="scaled_features",
        labelCol="label",
        weightCol="class_weight" if use_class_weights else None,
        maxIter=lr_max_iter,
        regParam=lr_reg_param,
        elasticNetParam=0.0,
    )
    lr_pipeline = Pipeline(stages=lr_stages + [lr_scaler, lr_model_est])

    t_lr = time.perf_counter()
    lr_fitted = lr_pipeline.fit(train_df)
    lr_train_sec = round(time.perf_counter() - t_lr, 2)
    lr_preds = lr_fitted.transform(test_df).cache()
    lr_eval = compute_confusion_and_metrics(lr_preds)

    # Extraction des top coefficients de la régression logistique
    feature_names = _extract_feature_names_from_assembler(lr_preds)
    lr_est_fitted = lr_fitted.stages[-1]
    lr_coefs = lr_est_fitted.coefficients.toArray()
    lr_top_features = []
    for idx in np.argsort(np.abs(lr_coefs))[::-1][:15]:
        raw_name = feature_names[idx] if idx < len(feature_names) else f"feature_{idx}"
        lr_top_features.append(
            {
                "raw_name": raw_name,
                "feature": _humanize_feature_name(raw_name),
                "coefficient": round(float(lr_coefs[idx]), 4),
                "abs_coefficient": round(float(abs(lr_coefs[idx])), 4),
            }
        )
    lr_preds.unpersist()

    # ---- Modèle 2 : Random Forest ----
    rf_stages, _ = build_feature_stages(numeric_features, categorical_features)
    rf_model_est = RandomForestClassifier(
        featuresCol="raw_features",
        labelCol="label",
        weightCol="class_weight" if use_class_weights else None,
        numTrees=rf_num_trees,
        maxDepth=rf_max_depth,
        seed=seed,
    )
    rf_pipeline = Pipeline(stages=rf_stages + [rf_model_est])

    t_rf = time.perf_counter()
    rf_fitted = rf_pipeline.fit(train_df)
    rf_train_sec = round(time.perf_counter() - t_rf, 2)
    rf_preds = rf_fitted.transform(test_df).cache()
    rf_eval = compute_confusion_and_metrics(rf_preds)

    # Extraction des top importances de Random Forest
    rf_feature_names = _extract_feature_names_from_assembler(rf_preds)
    rf_est_fitted = rf_fitted.stages[-1]
    rf_imps = rf_est_fitted.featureImportances.toArray()
    rf_top_features = []
    for idx in np.argsort(rf_imps)[::-1][:15]:
        raw_name = rf_feature_names[idx] if idx < len(rf_feature_names) else f"feature_{idx}"
        rf_top_features.append(
            {
                "raw_name": raw_name,
                "feature": _humanize_feature_name(raw_name),
                "importance": round(float(rf_imps[idx]), 4),
            }
        )
    rf_preds.unpersist()

    train_df.unpersist()
    test_df.unpersist()

    # Comparaison directe des deux modèles
    lr_f1 = lr_eval["metrics"]["f1_pos"]
    rf_f1 = rf_eval["metrics"]["f1_pos"]
    lr_auc = lr_eval["metrics"]["roc_auc"]
    rf_auc = rf_eval["metrics"]["roc_auc"]
    best_by_f1 = "Logistic Regression" if lr_f1 >= rf_f1 else "Random Forest"
    best_by_auc = "Logistic Regression" if lr_auc >= rf_auc else "Random Forest"

    elapsed = round(time.perf_counter() - t0, 2)

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": elapsed,
        "engine": "Apache Spark MLlib (PySpark 3.5)",
        "source_tag": source_meta.get("source_tag", "synthetic"),
        "is_synthetic": bool(source_meta.get("is_synthetic", True)),
        "data_source_label": source_meta.get("data_source_label", "Inconnu"),
        "disclaimers": (
            [DISCLAIMER_SYNTHETIC, DISCLAIMER_SURVEY]
            if source_meta.get("is_synthetic", True)
            else [DISCLAIMER_SURVEY]
        ),
        "target": {
            "column": target_col,
            "description": SUPPORTED_TARGETS[target_col],
            **class_stats,
        },
        "split": {
            "train_ratio": train_ratio,
            "test_ratio": round(1.0 - train_ratio, 2),
            "train_rows": train_count,
            "test_rows": test_count,
            "seed": seed,
        },
        "features": {
            "numeric": numeric_features,
            "categorical": categorical_features,
            "numeric_labels": {c: FEATURE_LABELS_FR.get(c, c) for c in numeric_features},
            "categorical_labels": {c: FEATURE_LABELS_FR.get(c, c) for c in categorical_features},
            "excluded_leakage_columns": excluded_leakage,
        },
        "models": {
            "logistic_regression": {
                "name": "Logistic Regression",
                "hyperparameters": {
                    "maxIter": lr_max_iter,
                    "regParam": lr_reg_param,
                    "scaler": "StandardScaler(withMean=False, withStd=True)",
                    "class_weights": use_class_weights,
                },
                "train_duration_seconds": lr_train_sec,
                **lr_eval,
                "top_features": lr_top_features,
            },
            "random_forest": {
                "name": "Random Forest",
                "hyperparameters": {
                    "numTrees": rf_num_trees,
                    "maxDepth": rf_max_depth,
                    "seed": seed,
                    "class_weights": use_class_weights,
                },
                "train_duration_seconds": rf_train_sec,
                **rf_eval,
                "top_features": rf_top_features,
            },
        },
        "comparison": {
            "best_by_f1_pos": best_by_f1,
            "best_by_roc_auc": best_by_auc,
            "f1_pos_delta_rf_minus_lr": round(rf_f1 - lr_f1, 4),
            "roc_auc_delta_rf_minus_lr": round(rf_auc - lr_auc, 4),
            "summary": (
                f"Meilleur F1-score (classe positive) : {best_by_f1} "
                f"(LR={lr_f1:.3f} vs RF={rf_f1:.3f}). "
                f"Meilleur ROC-AUC : {best_by_auc} "
                f"(LR={lr_auc:.3f} vs RF={rf_auc:.3f})."
            ),
        },
    }

    if save_report:
        ensure_advanced_directories()
        out_path = get_ml_report_path(report["source_tag"], target_col)
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        report["report_path"] = str(out_path)

    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Classification Spark MLlib — Modules avancés (Nawal & Hajar)")
    parser.add_argument("--source", choices=["auto", "synthetic", "brfss"], default="auto")
    parser.add_argument("--target", choices=list(SUPPORTED_TARGETS.keys()), default=DEFAULT_TARGET_COL)
    parser.add_argument("--n-synthetic", type=int, default=3000)
    parser.add_argument("--parquet", type=str, default=str(BRFSS_CLEAN_PARQUET))
    parser.add_argument("--no-class-weights", action="store_true")
    parser.add_argument("--trees", type=int, default=60)
    parser.add_argument("--max-depth", type=int, default=8)
    args = parser.parse_args()

    spark: SparkSession = get_spark_session_adv(app_name="HealthRisk_ML")
    try:
        df, meta = load_dataset(
            spark,
            source=args.source,
            parquet_path=Path(args.parquet),
            n_synthetic=args.n_synthetic,
        )
        print(f"[INFO] Source : {meta['data_source_label']} ({meta['row_count']} lignes)")
        report = run_ml_classification(
            df=df,
            source_meta=meta,
            target_col=args.target,
            use_class_weights=not args.no_class_weights,
            rf_num_trees=args.trees,
            rf_max_depth=args.max_depth,
        )
        print(f"[OK] Rapport ML sauvegardé : {report.get('report_path')}")
        print(f"     {report['comparison']['summary']}")
        for key in ("logistic_regression", "random_forest"):
            m = report["models"][key]["metrics"]
            print(
                f"     - {report['models'][key]['name']}: "
                f"Acc={m['accuracy']:.3f} | Prec(+)={m['precision_pos']:.3f} | "
                f"Rec(+)={m['recall_pos']:.3f} | F1(+)={m['f1_pos']:.3f} | "
                f"AUC={m['roc_auc']:.3f}"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
