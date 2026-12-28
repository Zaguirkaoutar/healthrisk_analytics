# -*- coding: utf-8 -*-
"""
Pont Python -> Scala GraphX (Hajar).

Prépare les tables de sommets (`vertices.csv`) et d'arêtes pondérées (`edges.csv`)
à partir d'un DataFrame Spark (synthétique provisoire OU `brfss2023_clean.parquet`)
afin qu'elles soient consommées directement par le module Scala `HealthRiskGraphX`.

Métriques statistiques calculées côté Spark pour chaque paire (A, B) :
  - `cooccurrence_count` : nombre d'individus présentant simultanément A et B
  - `lift` : P(A ∩ B) / (P(A) * P(B))  [> 1 => association positive]
  - `jaccard` : |A ∩ B| / |A ∪ B|

NOTE IMPORTANTE : Ce module ne remplace PAS Spark GraphX par un faux graphe Python ;
il prépare les entrées propres pour le module Scala GraphX et charge les résultats
officiels générés par GraphX dans `reports/advanced/graphx_output/{source_tag}/`.
"""

import argparse
import csv
import itertools
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from src.advanced_config import (
    BRFSS_CLEAN_PARQUET,
    CHRONIC_CONDITION_COLS,
    DISCLAIMER_SURVEY,
    DISCLAIMER_SYNTHETIC,
    RISK_FACTOR_NODES,
    ensure_advanced_directories,
    get_graphx_input_dir,
    get_graphx_output_dir,
    get_spark_session_adv,
)
from src.advanced_data import load_dataset


def _build_indicator_specs(columns: List[str]) -> List[Tuple[str, str, str, Column]]:
    """
    Construit la liste des indicateurs binaires (code, label, node_type, Spark Column)
    présents dans le DataFrame.
    """
    specs: List[Tuple[str, str, str, Column]] = []
    col_set = set(columns)

    for col_name, label in CHRONIC_CONDITION_COLS.items():
        if col_name in col_set:
            pos_val = 1  # Pour DIABETES_BIN (1=Oui) et codes CDC maladies (1=Oui, 2=Non)
            expr = F.when(F.col(col_name) == pos_val, 1).otherwise(0)
            specs.append((col_name, label, "maladie_chronique", expr))

    for col_name, (pos_val, label) in RISK_FACTOR_NODES.items():
        if col_name in col_set:
            expr = F.when(F.col(col_name) == pos_val, 1).otherwise(0)
            specs.append((col_name, label, "facteur_risque", expr))

    return specs


def export_graphx_inputs(
    df: DataFrame,
    source_meta: dict,
    min_cooccurrence: int = 5,
    min_lift: float = 1.0,
    output_dir: Optional[Path] = None,
) -> dict:
    """
    Calcule les prévalences des nœuds et les co-occurrences de paires avec Spark DataFrame,
    puis exporte `vertices.csv`, `edges.csv` et `graphx_input_meta.json` pour Scala GraphX.
    """
    t0 = time.perf_counter()
    source_tag = source_meta.get("source_tag", "synthetic")
    out_dir = output_dir or get_graphx_input_dir(source_tag)
    out_dir.mkdir(parents=True, exist_ok=True)

    specs = _build_indicator_specs(df.columns)
    if len(specs) < 2:
        raise ValueError(f"Au moins 2 facteurs/maladies binaires requis pour GraphX (trouvés : {len(specs)}).")

    total_rows = int(df.count())
    if total_rows == 0:
        raise ValueError("Impossible de construire le graphe : DataFrame vide.")

    # Construction d'une projection binaire 0/1 en une seule passe Spark SQL
    flag_exprs = [expr.alias(f"flag_{i}") for i, (_, _, _, expr) in enumerate(specs)]
    flags_df = df.select(*flag_exprs).cache()

    # Calcul mono-passe des effectifs individuels et des paires co-occurrentes
    agg_exprs = [F.sum(f"flag_{i}").alias(f"cnt_{i}") for i in range(len(specs))]
    pair_indices = list(itertools.combinations(range(len(specs)), 2))
    for i, j in pair_indices:
        agg_exprs.append(F.sum(F.col(f"flag_{i}") * F.col(f"flag_{j}")).alias(f"pair_{i}_{j}"))

    stats_row = flags_df.agg(*agg_exprs).collect()[0].asDict()
    flags_df.unpersist()

    vertices: List[dict] = []
    counts_by_idx: Dict[int, int] = {}
    for i, (code, label, node_type, _) in enumerate(specs):
        cnt = int(stats_row.get(f"cnt_{i}") or 0)
        counts_by_idx[i] = cnt
        vertices.append(
            {
                "vertex_id": i + 1,
                "code": code,
                "label": label,
                "node_type": node_type,
                "prevalence_pct": round((cnt / total_rows) * 100.0, 2),
                "count": cnt,
            }
        )

    edges: List[dict] = []
    for i, j in pair_indices:
        c_i = counts_by_idx[i]
        c_j = counts_by_idx[j]
        c_ij = int(stats_row.get(f"pair_{i}_{j}") or 0)
        if c_i == 0 or c_j == 0 or c_ij < min_cooccurrence:
            continue
        p_i = c_i / total_rows
        p_j = c_j / total_rows
        p_ij = c_ij / total_rows
        lift = p_ij / (p_i * p_j) if (p_i * p_j) > 0 else 0.0
        union_ij = c_i + c_j - c_ij
        jaccard = c_ij / union_ij if union_ij > 0 else 0.0
        if lift < min_lift:
            continue
        edges.append(
            {
                "src_id": i + 1,
                "dst_id": j + 1,
                "src_label": specs[i][1],
                "dst_label": specs[j][1],
                "weight": round(lift, 4),
                "cooccurrence_count": c_ij,
                "lift": round(lift, 4),
                "jaccard": round(jaccard, 4),
            }
        )

    edges.sort(key=lambda e: e["weight"], reverse=True)

    vertices_path = out_dir / "vertices.csv"
    with vertices_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f, fieldnames=["vertex_id", "code", "label", "node_type", "prevalence_pct", "count"]
        )
        writer.writeheader()
        writer.writerows(vertices)

    edges_path = out_dir / "edges.csv"
    with edges_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f, fieldnames=["src_id", "dst_id", "weight", "cooccurrence_count", "lift", "jaccard"]
        )
        writer.writeheader()
        for e in edges:
            writer.writerow({k: e[k] for k in writer.fieldnames})

    meta = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": round(time.perf_counter() - t0, 2),
        "source_tag": source_tag,
        "is_synthetic": bool(source_meta.get("is_synthetic", True)),
        "data_source_label": source_meta.get("data_source_label", "Inconnu"),
        "disclaimers": (
            [DISCLAIMER_SYNTHETIC, DISCLAIMER_SURVEY]
            if source_meta.get("is_synthetic", True)
            else [DISCLAIMER_SURVEY]
        ),
        "total_rows": total_rows,
        "num_vertices": len(vertices),
        "num_edges": len(edges),
        "min_cooccurrence": min_cooccurrence,
        "min_lift": min_lift,
        "vertices_csv": str(vertices_path),
        "edges_csv": str(edges_path),
        "vertices_preview": vertices,
        "edges_preview": edges,
    }
    meta_path = out_dir / "graphx_input_meta.json"
    meta_path.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    return meta


def load_graphx_artifacts(source_tag: str = "synthetic") -> dict:
    """
    Charge les résultats officiels Spark GraphX (Scala) s'ils existent,
    ainsi que les fichiers d'entrée préparés par Python.
    """
    in_dir = get_graphx_input_dir(source_tag)
    out_dir = get_graphx_output_dir(source_tag)

    input_meta_path = in_dir / "graphx_input_meta.json"
    summary_path = out_dir / "graphx_summary.json"
    nodes_csv = out_dir / "graphx_nodes.csv"
    edges_csv = out_dir / "graphx_edges.csv"

    result = {
        "source_tag": source_tag,
        "has_inputs": input_meta_path.exists(),
        "has_scala_output": summary_path.exists() and nodes_csv.exists() and edges_csv.exists(),
        "input_meta": None,
        "summary": None,
        "nodes_csv": str(nodes_csv) if nodes_csv.exists() else None,
        "edges_csv": str(edges_csv) if edges_csv.exists() else None,
    }
    if input_meta_path.exists():
        result["input_meta"] = json.loads(input_meta_path.read_text(encoding="utf-8"))
    if summary_path.exists():
        result["summary"] = json.loads(summary_path.read_text(encoding="utf-8"))
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Export des entrées CSV pour Spark GraphX (Scala)")
    parser.add_argument("--source", choices=["auto", "synthetic", "brfss"], default="auto")
    parser.add_argument("--n-synthetic", type=int, default=3000)
    parser.add_argument("--parquet", type=str, default=str(BRFSS_CLEAN_PARQUET))
    parser.add_argument("--min-cooccurrence", type=int, default=15)
    parser.add_argument("--min-lift", type=float, default=1.05)
    args = parser.parse_args()

    ensure_advanced_directories()
    spark: SparkSession = get_spark_session_adv(app_name="HealthRisk_GraphXExport")
    try:
        df, meta = load_dataset(
            spark,
            source=args.source,
            parquet_path=Path(args.parquet),
            n_synthetic=args.n_synthetic,
        )
        print(f"[INFO] Source : {meta['data_source_label']} ({meta['row_count']} lignes)")
        out = export_graphx_inputs(
            df=df,
            source_meta=meta,
            min_cooccurrence=args.min_cooccurrence,
            min_lift=args.min_lift,
        )
        print(
            f"[OK] Entrées GraphX exportées : {out['num_vertices']} sommets, "
            f"{out['num_edges']} arêtes (lift >= {args.min_lift})"
        )
        print(f"     Sommets : {out['vertices_csv']}")
        print(f"     Arêtes  : {out['edges_csv']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
