# -*- coding: utf-8 -*-
"""
Module B (Nawal) — Clustering K-Means avec Apache Spark MLlib.

Fonctionnalités :
  - Préparation & imputation médiane (Imputer) des variables numériques et ordinales
  - Normalisation centrée-réduite (`StandardScaler(withMean=True, withStd=True)`)
  - Évaluation systématique de plusieurs valeurs de K (ex. K = 2..6) :
      * Silhouette Score (ClusteringEvaluator)
      * Coût WSSSE / Inertie intra-cluster (trainingCost) pour la méthode du coude
  - Sélection automatique du meilleur K selon le Silhouette Score (ou choix explicite)
  - Caractérisation statistique de chaque cluster (effectif, part %, moyennes des variables)
  - Projection PCA 2D échantillonnée pour visualisation interactive Plotly
  - Interprétation neutre des groupes (profils statistiques, AUCUN diagnostic médical)
  - Taux descriptifs post-hoc de variables de santé (non utilisées pour ajuster K-Means)
"""

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
import src.advanced_config  # noqa: F401 — active la compatibilité distutils (Python 3.12 + PySpark 3.5)
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import Imputer, PCA, StandardScaler, VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from src.advanced_config import (
    BRFSS_CLEAN_PARQUET,
    DEFAULT_CLUSTERING_FEATURES,
    DISCLAIMER_SURVEY,
    DISCLAIMER_SYNTHETIC,
    FEATURE_LABELS_FR,
    ensure_advanced_directories,
    get_clustering_report_path,
    get_spark_session_adv,
)
from src.advanced_data import load_dataset


def _describe_cluster_profile(
    cluster_id: int,
    cluster_means: Dict[str, Optional[float]],
    global_means: Dict[str, Optional[float]],
    global_stds: Dict[str, Optional[float]],
) -> str:
    """
    Génère une étiquette descriptive neutre basée sur les principaux écarts z-score
    par rapport à la moyenne globale (sans AUCUN terme de diagnostic médical).
    """
    descriptors = []
    traits_map = {
        "_AGEG5YR": ("âge plus élevé", "âge plus jeune"),
        "BMI": ("IMC plus élevé", "IMC plus modéré"),
        "PHYSHLTH": ("plus de jours de gêne physique", "peu de jours de gêne physique"),
        "MENTHLTH": ("plus de jours de gêne mentale", "peu de jours de gêne mentale"),
        "POORHLTH": ("plus de limitations déclarées", "peu de limitations déclarées"),
        "DRINKS_PER_WEEK": ("consommation d'alcool plus élevée", "faible consommation d'alcool"),
        "GENHLTH": ("santé perçue moins favorable", "santé perçue plus favorable"),
        "_TOTINDA": ("tendance plus sédentaire", "activité physique plus fréquente"),
        "_SMOKER3": ("moins de tabagisme actif", "plus de tabagisme actif"),
    }

    z_items = []
    for col_name, (high_lbl, low_lbl) in traits_map.items():
        c_val = cluster_means.get(col_name)
        g_val = global_means.get(col_name)
        g_std = global_stds.get(col_name)
        if c_val is None or g_val is None or g_std is None or g_std == 0:
            continue
        z = (c_val - g_val) / g_std
        z_items.append((abs(z), z, high_lbl if z >= 0 else low_lbl))

    z_items.sort(key=lambda x: x[0], reverse=True)
    for abs_z, _, lbl in z_items[:3]:
        if abs_z >= 0.35:
            descriptors.append(lbl)

    if not descriptors:
        return f"Profil {cluster_id} — Proche de la moyenne globale"
    return f"Profil {cluster_id} — " + ", ".join(descriptors)


def run_kmeans_clustering(
    df: DataFrame,
    source_meta: dict,
    features: Optional[List[str]] = None,
    k_values: Optional[List[int]] = None,
    selected_k: Optional[int] = None,
    sample_viz_size: int = 800,
    seed: int = 42,
    save_report: bool = True,
) -> dict:
    """
    Exécute le clustering K-Means Spark MLlib sur les variables choisies,
    évalue chaque K avec le Silhouette Score et WSSSE, puis caractérise
    les groupes obtenus.
    """
    t0 = time.perf_counter()
    cand_features = features if features is not None else DEFAULT_CLUSTERING_FEATURES
    used_features = [c for c in cand_features if c in df.columns]
    if len(used_features) < 2:
        raise ValueError(
            f"Au moins 2 variables numériques/ordinales sont requises pour K-Means. "
            f"Trouvées : {used_features}"
        )

    k_list = sorted(set(k for k in (k_values or [2, 3, 4, 5, 6]) if k >= 2))
    if not k_list:
        raise ValueError("k_values doit contenir au moins un entier >= 2.")

    # Variables de santé optionnelles observées UNIQUEMENT a posteriori (non utilisées pour fit)
    post_hoc_cols = [c for c in ["DIABETES_BIN", "CHD_MI_BIN", "MULTI_MORBIDITY"] if c in df.columns]
    select_cols = list(dict.fromkeys(used_features + post_hoc_cols))

    work_df = df.select(*select_cols)
    for col_name in used_features:
        work_df = work_df.withColumn(
            col_name,
            F.when(F.isnan(F.col(col_name).cast(DoubleType())), F.lit(None).cast(DoubleType()))
            .otherwise(F.col(col_name).cast(DoubleType())),
        )

    # Limite le nombre de lignes si dataset massif uniquement pour le calcul Silhouette
    # (on garde l'intégralité des données pour fit KMeans jusqu'à 100k lignes,
    #  et on échantillonne uniquement le sample_viz pour Plotly).
    imputed_cols = [f"{c}__imp" for c in used_features]
    prep_pipeline = Pipeline(
        stages=[
            Imputer(strategy="median", inputCols=used_features, outputCols=imputed_cols),
            VectorAssembler(inputCols=imputed_cols, outputCol="raw_features", handleInvalid="keep"),
            StandardScaler(
                inputCol="raw_features",
                outputCol="scaled_features",
                withMean=True,
                withStd=True,
            ),
        ]
    )

    prep_model = prep_pipeline.fit(work_df)
    scaled_df = prep_model.transform(work_df).cache()
    total_rows = int(scaled_df.count())

    if total_rows < max(k_list) + 2:
        scaled_df.unpersist()
        raise ValueError(
            f"Pas assez d'observations ({total_rows}) pour tester K={max(k_list)}."
        )

    # Statistiques globales sur les variables imputées (référence z-score)
    global_agg_exprs = []
    for c_imp in imputed_cols:
        global_agg_exprs.append(F.avg(c_imp).alias(f"{c_imp}__mean"))
        global_agg_exprs.append(F.stddev_pop(c_imp).alias(f"{c_imp}__std"))
    global_row = scaled_df.agg(*global_agg_exprs).collect()[0].asDict()
    global_means = {c: (float(global_row[f"{c}__imp__mean"]) if global_row[f"{c}__imp__mean"] is not None else None) for c in used_features}
    global_stds = {c: (float(global_row[f"{c}__imp__std"]) if global_row[f"{c}__imp__std"] is not None else None) for c in used_features}

    evaluator = ClusteringEvaluator(
        featuresCol="scaled_features",
        predictionCol="cluster",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean",
    )

    # Évaluation pour chaque K
    k_evaluations = []
    fitted_models = {}
    for k in k_list:
        km = KMeans(
            featuresCol="scaled_features",
            predictionCol="cluster",
            k=k,
            seed=seed,
            maxIter=30,
        )
        km_model = km.fit(scaled_df)
        preds_k = km_model.transform(scaled_df)
        sil_score = float(evaluator.evaluate(preds_k))
        wssse = float(km_model.summary.trainingCost)
        k_evaluations.append(
            {
                "k": int(k),
                "silhouette_score": round(sil_score, 4),
                "wssse": round(wssse, 2),
            }
        )
        fitted_models[k] = km_model

    # Sélection du meilleur K (ou valeur imposée par l'utilisateur)
    if selected_k is not None and selected_k in fitted_models:
        best_k = int(selected_k)
        selection_reason = f"K={best_k} choisi explicitement."
    else:
        best_entry = max(k_evaluations, key=lambda x: x["silhouette_score"])
        best_k = int(best_entry["k"])
        selection_reason = (
            f"K={best_k} sélectionné automatiquement (meilleur Silhouette Score = "
            f"{best_entry['silhouette_score']:.4f})."
        )

    best_model = fitted_models[best_k]
    best_eval = next(item for item in k_evaluations if item["k"] == best_k)
    clustered_df = best_model.transform(scaled_df).cache()

    # Profils statistiques par cluster + taux descriptifs post-hoc
    cluster_agg_exprs = [F.count("*").alias("count")]
    for c in used_features:
        cluster_agg_exprs.append(F.avg(f"{c}__imp").alias(f"mean__{c}"))
    for pc in post_hoc_cols:
        cluster_agg_exprs.append(
            (F.avg(F.col(pc).cast(DoubleType())) * F.lit(100.0)).alias(f"posthoc_pct__{pc}")
        )

    cluster_rows = clustered_df.groupBy("cluster").agg(*cluster_agg_exprs).orderBy("cluster").collect()

    cluster_profiles = []
    for row in cluster_rows:
        rd = row.asDict()
        cid = int(rd["cluster"])
        cnt = int(rd["count"])
        means_dict = {
            c: (round(float(rd[f"mean__{c}"]), 2) if rd[f"mean__{c}"] is not None else None)
            for c in used_features
        }
        z_scores_dict = {
            c: (
                round((means_dict[c] - global_means[c]) / global_stds[c], 3)
                if (means_dict[c] is not None and global_means[c] is not None and global_stds[c] not in (None, 0.0))
                else 0.0
            )
            for c in used_features
        }
        post_hoc_dict = {
            pc: (round(float(rd[f"posthoc_pct__{pc}"]), 2) if rd[f"posthoc_pct__{pc}"] is not None else None)
            for pc in post_hoc_cols
        }
        profile_label = _describe_cluster_profile(cid, means_dict, global_means, global_stds)

        cluster_profiles.append(
            {
                "cluster": cid,
                "label": profile_label,
                "count": cnt,
                "share_pct": round((cnt / total_rows) * 100.0, 2),
                "feature_means": means_dict,
                "feature_z_scores": z_scores_dict,
                "post_hoc_associations_pct": post_hoc_dict,
            }
        )

    # Projection PCA 2D pour visualisation (calculée avec Spark MLlib PCA)
    pca_model = PCA(k=2, inputCol="scaled_features", outputCol="pca_2d").fit(clustered_df)
    explained_var = [round(float(v) * 100.0, 2) for v in pca_model.explainedVariance.toArray()]
    pca_df = pca_model.transform(clustered_df).select("cluster", "pca_2d")

    sample_fraction = min(1.0, sample_viz_size / max(1, total_rows))
    sampled_rows = pca_df.sample(False, sample_fraction, seed=seed).limit(sample_viz_size).collect()
    pca_points = [
        {
            "cluster": int(r["cluster"]),
            "pc1": round(float(r["pca_2d"][0]), 4),
            "pc2": round(float(r["pca_2d"][1]), 4),
        }
        for r in sampled_rows
    ]

    clustered_df.unpersist()
    scaled_df.unpersist()

    elapsed = round(time.perf_counter() - t0, 2)

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": elapsed,
        "engine": "Apache Spark MLlib K-Means + PCA (PySpark 3.5)",
        "source_tag": source_meta.get("source_tag", "synthetic"),
        "is_synthetic": bool(source_meta.get("is_synthetic", True)),
        "data_source_label": source_meta.get("data_source_label", "Inconnu"),
        "disclaimers": (
            [DISCLAIMER_SYNTHETIC, DISCLAIMER_SURVEY]
            if source_meta.get("is_synthetic", True)
            else [DISCLAIMER_SURVEY]
        ),
        "interpretation_note": (
            "Les clusters représentent des regroupements statistiques exploratoires de "
            "profils similaires. Ils ne constituent en aucun cas des diagnostics médicaux."
        ),
        "row_count": total_rows,
        "features": used_features,
        "feature_labels": {c: FEATURE_LABELS_FR.get(c, c) for c in used_features},
        "global_means": {c: (round(v, 2) if v is not None else None) for c, v in global_means.items()},
        "k_evaluations": k_evaluations,
        "best_k": best_k,
        "best_silhouette_score": best_eval["silhouette_score"],
        "selection_reason": selection_reason,
        "cluster_profiles": cluster_profiles,
        "pca_2d": {
            "explained_variance_pct": explained_var,
            "total_explained_variance_pct": round(sum(explained_var), 2),
            "sample_points": pca_points,
        },
        "post_hoc_columns": post_hoc_cols,
    }

    if save_report:
        ensure_advanced_directories()
        out_path = get_clustering_report_path(report["source_tag"])
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        report["report_path"] = str(out_path)

    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Clustering K-Means Spark MLlib — Modules avancés (Nawal & Hajar)")
    parser.add_argument("--source", choices=["auto", "synthetic", "brfss"], default="auto")
    parser.add_argument("--n-synthetic", type=int, default=3000)
    parser.add_argument("--parquet", type=str, default=str(BRFSS_CLEAN_PARQUET))
    parser.add_argument("--k-values", type=int, nargs="+", default=[2, 3, 4, 5, 6])
    parser.add_argument("--selected-k", type=int, default=None)
    args = parser.parse_args()

    spark: SparkSession = get_spark_session_adv(app_name="HealthRisk_Clustering")
    try:
        df, meta = load_dataset(
            spark,
            source=args.source,
            parquet_path=Path(args.parquet),
            n_synthetic=args.n_synthetic,
        )
        print(f"[INFO] Source : {meta['data_source_label']} ({meta['row_count']} lignes)")
        report = run_kmeans_clustering(
            df=df,
            source_meta=meta,
            k_values=args.k_values,
            selected_k=args.selected_k,
        )
        print(f"[OK] Rapport Clustering sauvegardé : {report.get('report_path')}")
        print(f"     {report['selection_reason']}")
        for p in report["cluster_profiles"]:
            print(f"     - {p['label']} | n={p['count']} ({p['share_pct']}%)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
