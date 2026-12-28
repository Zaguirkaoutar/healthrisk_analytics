# -*- coding: utf-8 -*-
"""
Section Streamlit avancée (Nawal & Hajar) :
  - Nawal : Machine Learning (MLlib) & Clustering K-Means
  - Hajar : Analyse de graphes GraphX (Scala) & Simulation Structured Streaming / Montre en direct

Intégrée dans `dashboard/app.py` via l'appel `render_advanced_section()`.
Conserve une séparation visuelle et technique explicite entre :
  - Données synthétiques de démonstration (tests avant livraison du Parquet de Kaoutar)
  - Données réelles CDC BRFSS 2023 (`data/processed/brfss2023_clean.parquet`)
"""

import json
import math
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from src.advanced_config import (
    BRFSS_CLEAN_PARQUET,
    DEFAULT_TARGET_COL,
    DISCLAIMER_STREAMING,
    DISCLAIMER_SURVEY,
    DISCLAIMER_SYNTHETIC,
    DISCLAIMER_WEARABLE,
    STREAMING_AGE_CSV,
    STREAMING_EVENTS_CSV,
    STREAMING_METRICS_JSON,
    STREAMING_WINDOWS_CSV,
    SUPPORTED_TARGETS,
    WEARABLE_HISTORY_CSV,
    WEARABLE_LATEST_JSON,
    WEARABLE_WINDOWS_CSV,
    get_clustering_report_path,
    get_ml_report_path,
)
from src.advanced_data import is_brfss_parquet_available
from src.graphx_export import load_graphx_artifacts

# Palette cohérente avec dashboard/app.py
PRIMARY = "#1B4F72"
ACCENT = "#2E86C1"
TEAL = "#148F77"
GOLD = "#D4AC0D"
WARN = "#D35400"
DANGER = "#922B21"
PURPLE = "#6C3483"
COLOR_SEQ = [PRIMARY, ACCENT, TEAL, GOLD, WARN, DANGER, PURPLE]


def _load_json(path: Path) -> Optional[dict]:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def _load_csv(path: Optional[str]) -> Optional[pd.DataFrame]:
    if not path:
        return None
    p = Path(path)
    if not p.exists():
        return None
    try:
        return pd.read_csv(p)
    except Exception:
        return None


def _render_source_badge(is_synthetic: bool, label: str) -> None:
    """Affiche un bandeau clair distinguant données synthétiques et BRFSS réel."""
    if is_synthetic:
        st.warning(
            f"**Source active : DONNÉES SYNTHÉTIQUES** — {label}\n\n"
            f"{DISCLAIMER_SYNTHETIC}"
        )
    else:
        st.success(
            f"**Source active : BRFSS 2023 RÉEL** — {label}\n\n"
            f"{DISCLAIMER_SURVEY}"
        )


def _plot_confusion_matrix(cm_dict: dict, title: str, colorscale: str = "Blues") -> go.Figure:
    z = cm_dict["matrix"]
    labels = cm_dict["labels"]
    text = [
        [f"VN (TN)\n{z[0][0]:,}".replace(",", " "), f"FP\n{z[0][1]:,}".replace(",", " ")],
        [f"FN\n{z[1][0]:,}".replace(",", " "), f"VP (TP)\n{z[1][1]:,}".replace(",", " ")],
    ]
    fig = go.Figure(
        data=go.Heatmap(
            z=z,
            x=[f"Prédit : {l}" for l in labels],
            y=[f"Réel : {l}" for l in labels],
            text=text,
            texttemplate="%{text}",
            textfont={"size": 14},
            colorscale=colorscale,
            showscale=False,
        )
    )
    fig.update_layout(
        title=title,
        height=340,
        margin=dict(l=20, r=20, t=50, b=20),
        yaxis=dict(autorange="reversed"),
    )
    return fig


def _render_missing_cmd(title: str, cmd_synth: str, cmd_brfss: Optional[str] = None) -> None:
    st.info(f"**{title}** — Aucun résultat sauvegardé pour la source sélectionnée.")
    st.markdown("Exécutez cette commande depuis la racine du projet (Windows CMD) :")
    st.code(cmd_synth, language="cmd")
    if cmd_brfss:
        st.caption("Une fois le fichier `data/processed/brfss2023_clean.parquet` produit par Kaoutar :")
        st.code(cmd_brfss, language="cmd")


# ---------------------------------------------------------------------------
# Onglet 1 : Machine Learning (Logistic Regression & Random Forest)
# ---------------------------------------------------------------------------
def _render_ml_tab(source_tag: str, target_col: str) -> None:
    report = _load_json(get_ml_report_path(source_tag, target_col))
    if not report:
        _render_missing_cmd(
            "Résultats Spark MLlib introuvables",
            f".venv\\Scripts\\python.exe -m src.ml_classification --source synthetic --target {target_col}",
            f".venv\\Scripts\\python.exe -m src.ml_classification --source brfss --target {target_col}",
        )
        return

    _render_source_badge(report["is_synthetic"], report["data_source_label"])

    tgt = report["target"]
    spl = report["split"]
    feat = report["features"]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Variable cible", tgt["column"])
    c2.metric("Observations labellisées", f"{tgt['total_labeled_rows']:,}".replace(",", " "))
    c3.metric("Taux classe positive (1)", f"{tgt['positive_rate_pct']:.2f} %")
    c4.metric("Train / Test", f"{spl['train_rows']:,} / {spl['test_rows']:,}".replace(",", " "))

    with st.expander("Protocole anti-fuite de données (Data Leakage) & variables retenues"):
        col_a, col_b = st.columns(2)
        with col_a:
            st.markdown("**Variables exclues (risque de fuite directe) :**")
            if feat["excluded_leakage_columns"]:
                st.write(", ".join(f"`{c}`" for c in feat["excluded_leakage_columns"]))
            else:
                st.write("Aucune")
            st.markdown(f"**Pondération des classes activée :** `{tgt['use_class_weights']}`")
            st.caption(
                f"Poids classe 0 = `{tgt['class_weight_0']}` | Poids classe 1 = `{tgt['class_weight_1']}`"
            )
        with col_b:
            st.markdown(f"**Numériques ({len(feat['numeric'])}) :** " + ", ".join(f"`{c}`" for c in feat["numeric"]))
            st.markdown(f"**Catégorielles OHE ({len(feat['categorical'])}) :** " + ", ".join(f"`{c}`" for c in feat["categorical"]))
        st.caption(f"Moteur : {report['engine']} | Durée totale : {report['duration_seconds']:.2f} s")

    st.divider()
    for model_key, colorscale in [("logistic_regression", "Blues"), ("random_forest", "Teal")]:
        m_info = report["models"][model_key]
        m = m_info["metrics"]
        st.subheader(f"Modèle : {m_info['name']} (Spark MLlib)")

        mc1, mc2, mc3, mc4, mc5, mc6 = st.columns(6)
        mc1.metric("Accuracy", f"{m['accuracy']:.3f}")
        mc2.metric("Précision (1)", f"{m['precision_pos']:.3f}")
        mc3.metric("Rappel (1)", f"{m['recall_pos']:.3f}")
        mc4.metric("F1-score (1)", f"{m['f1_pos']:.3f}")
        mc5.metric("F1 (weighted)", f"{m['f1_weighted']:.3f}")
        mc6.metric("ROC-AUC", f"{m['roc_auc']:.3f}")

        left, right = st.columns([1, 1.35])
        with left:
            st.plotly_chart(
                _plot_confusion_matrix(
                    m_info["confusion_matrix"],
                    f"Matrice de confusion — {m_info['name']}",
                    colorscale=colorscale,
                ),
                width="stretch",
            )
        with right:
            top_f = m_info.get("top_features", [])
            if top_f:
                f_df = pd.DataFrame(top_f)
                if model_key == "logistic_regression":
                    f_df = f_df.sort_values("abs_coefficient", ascending=True)
                    f_df["direction"] = f_df["coefficient"].apply(
                        lambda v: "Association +" if v >= 0 else "Association −"
                    )
                    fig_f = px.bar(
                        f_df,
                        x="coefficient",
                        y="feature",
                        color="direction",
                        orientation="h",
                        color_discrete_map={"Association +": WARN, "Association −": TEAL},
                        title="Top 15 coefficients standardisés (Logistic Regression)",
                        labels={"coefficient": "Coefficient", "feature": ""},
                    )
                else:
                    f_df = f_df.sort_values("importance", ascending=True)
                    fig_f = px.bar(
                        f_df,
                        x="importance",
                        y="feature",
                        orientation="h",
                        color="importance",
                        color_continuous_scale="Teal",
                        title="Top 15 importances de variables (Random Forest)",
                        labels={"importance": "Importance", "feature": ""},
                    )
                    fig_f.update_layout(coloraxis_showscale=False)
                fig_f.update_layout(height=360, margin=dict(l=10, r=10, t=45, b=20))
                st.plotly_chart(fig_f, width="stretch")
        st.divider()


# ---------------------------------------------------------------------------
# Onglet 2 : Comparaison des modèles
# ---------------------------------------------------------------------------
def _render_comparison_tab(source_tag: str, target_col: str) -> None:
    report = _load_json(get_ml_report_path(source_tag, target_col))
    if not report:
        _render_missing_cmd(
            "Aucune comparaison disponible",
            f".venv\\Scripts\\python.exe -m src.ml_classification --source synthetic --target {target_col}",
            f".venv\\Scripts\\python.exe -m src.ml_classification --source brfss --target {target_col}",
        )
        return

    _render_source_badge(report["is_synthetic"], report["data_source_label"])

    lr = report["models"]["logistic_regression"]
    rf = report["models"]["random_forest"]
    comp = report["comparison"]

    st.success(f"**Synthèse comparative :** {comp['summary']}")

    metrics_map = [
        ("Accuracy", "accuracy"),
        ("Précision (+)", "precision_pos"),
        ("Rappel (+)", "recall_pos"),
        ("F1-score (+)", "f1_pos"),
        ("F1 (weighted)", "f1_weighted"),
        ("Spécificité", "specificity"),
        ("ROC-AUC", "roc_auc"),
        ("PR-AUC", "pr_auc"),
    ]

    rows_chart = []
    rows_table = []
    for label, key in metrics_map:
        v_lr = lr["metrics"][key]
        v_rf = rf["metrics"][key]
        rows_chart.append({"Métrique": label, "Modèle": "Logistic Regression", "Score": v_lr})
        rows_chart.append({"Métrique": label, "Modèle": "Random Forest", "Score": v_rf})
        rows_table.append(
            {
                "Métrique": label,
                "Logistic Regression": v_lr,
                "Random Forest": v_rf,
                "Écart (RF − LR)": round(v_rf - v_lr, 4),
            }
        )

    col_left, col_right = st.columns([1.25, 1])
    with col_left:
        fig_cmp = px.bar(
            pd.DataFrame(rows_chart),
            x="Métrique",
            y="Score",
            color="Modèle",
            barmode="group",
            text="Score",
            color_discrete_sequence=[PRIMARY, TEAL],
            title="Comparaison des métriques sur le jeu de test",
        )
        fig_cmp.update_traces(texttemplate="%{text:.3f}", textposition="outside")
        fig_cmp.update_layout(yaxis_range=[0, 1.12], xaxis_tickangle=-25, height=430)
        st.plotly_chart(fig_cmp, width="stretch")

    with col_right:
        fig_roc = go.Figure()
        lr_roc = pd.DataFrame(lr.get("roc_curve", []))
        rf_roc = pd.DataFrame(rf.get("roc_curve", []))
        if not lr_roc.empty:
            fig_roc.add_trace(
                go.Scatter(
                    x=lr_roc["fpr"],
                    y=lr_roc["tpr"],
                    mode="lines",
                    name=f"Logistic Regression (AUC={lr['metrics']['roc_auc']:.3f})",
                    line=dict(color=PRIMARY, width=2.5),
                )
            )
        if not rf_roc.empty:
            fig_roc.add_trace(
                go.Scatter(
                    x=rf_roc["fpr"],
                    y=rf_roc["tpr"],
                    mode="lines",
                    name=f"Random Forest (AUC={rf['metrics']['roc_auc']:.3f})",
                    line=dict(color=TEAL, width=2.5),
                )
            )
        fig_roc.add_trace(
            go.Scatter(
                x=[0, 1],
                y=[0, 1],
                mode="lines",
                name="Aléatoire (0.500)",
                line=dict(color="#95A5A6", dash="dash"),
            )
        )
        fig_roc.update_layout(
            title="Courbes ROC comparées",
            xaxis_title="Taux de faux positifs (FPR)",
            yaxis_title="Taux de vrais positifs (TPR / Rappel)",
            height=430,
            legend=dict(x=0.35, y=0.08),
        )
        st.plotly_chart(fig_roc, width="stretch")

    st.subheader("Tableau récapitulatif & temps d'entraînement")
    st.dataframe(pd.DataFrame(rows_table), width="stretch", hide_index=True)

    t1, t2 = st.columns(2)
    t1.metric("Temps entraînement — Logistic Regression", f"{lr['train_duration_seconds']:.2f} s")
    t2.metric("Temps entraînement — Random Forest", f"{rf['train_duration_seconds']:.2f} s")

    st.info(
        "**Lecture méthodologique :** Sur des données de santé publique déséquilibrées "
        "(ex. diabète ~13-14 %), l'Accuracy seule peut être trompeuse. Le **F1-score de la classe positive**, "
        "le **Rappel** et le **ROC-AUC / PR-AUC** permettent une comparaison plus rigoureuse."
    )


# ---------------------------------------------------------------------------
# Onglet 3 : Clustering K-Means
# ---------------------------------------------------------------------------
def _render_clustering_tab(source_tag: str) -> None:
    report = _load_json(get_clustering_report_path(source_tag))
    if not report:
        _render_missing_cmd(
            "Résultats K-Means introuvables",
            ".venv\\Scripts\\python.exe -m src.clustering_kmeans --source synthetic",
            ".venv\\Scripts\\python.exe -m src.clustering_kmeans --source brfss",
        )
        return

    _render_source_badge(report["is_synthetic"], report["data_source_label"])
    st.info(report["interpretation_note"])

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Observations clusterisées", f"{report['row_count']:,}".replace(",", " "))
    k2.metric("Meilleur K retenu", str(report["best_k"]))
    k3.metric("Silhouette Score", f"{report['best_silhouette_score']:.4f}")
    k4.metric("Variance expliquée PCA 2D", f"{report['pca_2d']['total_explained_variance_pct']:.1f} %")

    k_df = pd.DataFrame(report["k_evaluations"])
    col_l, col_r = st.columns(2)
    with col_l:
        fig_sil = px.line(
            k_df,
            x="k",
            y="silhouette_score",
            markers=True,
            title="Silhouette Score selon le nombre de clusters K",
            labels={"k": "Nombre de clusters (K)", "silhouette_score": "Silhouette Score"},
            color_discrete_sequence=[TEAL],
        )
        fig_sil.add_vline(x=report["best_k"], line_dash="dash", line_color=WARN, annotation_text=f"K={report['best_k']}")
        st.plotly_chart(fig_sil, width="stretch")
    with col_r:
        fig_w = px.line(
            k_df,
            x="k",
            y="wssse",
            markers=True,
            title="Méthode du coude — Inertie intra-cluster (WSSSE)",
            labels={"k": "Nombre de clusters (K)", "wssse": "Coût WSSSE"},
            color_discrete_sequence=[PRIMARY],
        )
        fig_w.add_vline(x=report["best_k"], line_dash="dash", line_color=WARN, annotation_text=f"K={report['best_k']}")
        st.plotly_chart(fig_w, width="stretch")

    profiles = report["cluster_profiles"]
    p_cols_left, p_cols_right = st.columns([1.3, 1])
    with p_cols_left:
        pts_df = pd.DataFrame(report["pca_2d"]["sample_points"])
        if not pts_df.empty:
            pts_df["cluster_str"] = pts_df["cluster"].apply(lambda c: f"Cluster {c}")
            ev = report["pca_2d"]["explained_variance_pct"]
            fig_pca = px.scatter(
                pts_df,
                x="pc1",
                y="pc2",
                color="cluster_str",
                opacity=0.65,
                color_discrete_sequence=COLOR_SEQ,
                title="Projection PCA 2D des profils (échantillon)",
                labels={
                    "pc1": f"PC1 ({ev[0]:.1f}% var.)",
                    "pc2": f"PC2 ({ev[1]:.1f}% var.)",
                    "cluster_str": "Groupe",
                },
            )
            fig_pca.update_traces(marker=dict(size=6))
            st.plotly_chart(fig_pca, width="stretch")

    with p_cols_right:
        sizes_df = pd.DataFrame(
            [{"Groupe": f"Cluster {p['cluster']}", "Effectif": p["count"], "Part (%)": p["share_pct"]} for p in profiles]
        )
        fig_sz = px.bar(
            sizes_df,
            x="Groupe",
            y="Effectif",
            text="Part (%)",
            color="Groupe",
            color_discrete_sequence=COLOR_SEQ,
            title="Taille des clusters obtenus",
        )
        fig_sz.update_traces(texttemplate="%{text:.1f}%", textposition="outside")
        fig_sz.update_layout(showlegend=False)
        st.plotly_chart(fig_sz, width="stretch")

    # Heatmap des z-scores (profils normalisés par rapport à la population)
    features = report["features"]
    f_labels = [report["feature_labels"].get(f, f) for f in features]
    z_matrix = [[p["feature_z_scores"].get(f, 0.0) for f in features] for p in profiles]
    y_labels = [f"Cluster {p['cluster']} (n={p['count']})" for p in profiles]

    fig_hm = go.Figure(
        data=go.Heatmap(
            z=z_matrix,
            x=f_labels,
            y=y_labels,
            zmin=-2.0,
            zmax=2.0,
            colorscale="RdBu_r",
            text=[[f"{v:+.2f}" for v in row] for row in z_matrix],
            texttemplate="%{text}",
        )
    )
    fig_hm.update_layout(
        title="Signature statistique des groupes (écarts centrés-réduits z-score vs moyenne globale)",
        height=360,
        xaxis_tickangle=-25,
    )
    st.plotly_chart(fig_hm, width="stretch")

    st.subheader("Profils descriptifs (sans diagnostic médical)")
    table_rows = []
    for p in profiles:
        row = {
            "Cluster": p["cluster"],
            "Interprétation descriptive": p["label"],
            "Effectif": p["count"],
            "Part (%)": p["share_pct"],
        }
        for f in features:
            row[report["feature_labels"].get(f, f)] = p["feature_means"].get(f)
        for pc, val in p.get("post_hoc_associations_pct", {}).items():
            row[f"[Post-hoc] {pc} (%)"] = val
        table_rows.append(row)
    st.dataframe(pd.DataFrame(table_rows), width="stretch", hide_index=True)
    st.caption(
        "Note : les colonnes préfixées `[Post-hoc]` ne sont PAS utilisées pour former les clusters ; "
        "elles sont observées uniquement a posteriori à titre d'association statistique."
    )


# ---------------------------------------------------------------------------
# Onglet 4 : Analyse GraphX (Scala)
# ---------------------------------------------------------------------------
def _circular_network_figure(nodes_df: pd.DataFrame, edges_df: pd.DataFrame, title: str) -> go.Figure:
    """Construit une visualisation réseau circulaire propre avec Plotly."""
    n = len(nodes_df)
    if n == 0:
        return go.Figure()

    coords: Dict[int, tuple] = {}
    ordered = nodes_df.reset_index(drop=True)
    for idx, row in ordered.iterrows():
        angle = 2.0 * math.pi * idx / max(1, n)
        coords[int(row["vertex_id"])] = (math.cos(angle), math.sin(angle))

    # Arêtes
    edge_x: List[Optional[float]] = []
    edge_y: List[Optional[float]] = []
    for _, er in edges_df.iterrows():
        s_id = int(er["src_id"])
        d_id = int(er["dst_id"])
        if s_id not in coords or d_id not in coords:
            continue
        x0, y0 = coords[s_id]
        x1, y1 = coords[d_id]
        edge_x.extend([x0, x1, None])
        edge_y.extend([y0, y1, None])

    edge_trace = go.Scatter(
        x=edge_x,
        y=edge_y,
        mode="lines",
        line=dict(width=1.2, color="rgba(46, 134, 193, 0.45)"),
        hoverinfo="none",
        name="Associations (Lift)",
    )

    node_x = [coords[int(r["vertex_id"])][0] for _, r in ordered.iterrows()]
    node_y = [coords[int(r["vertex_id"])][1] for _, r in ordered.iterrows()]
    sizes = []
    colors = []
    hover_texts = []
    has_comm = "community" in ordered.columns
    for _, r in ordered.iterrows():
        deg = float(r["degree"]) if "degree" in ordered.columns else 4.0
        sizes.append(max(18, min(48, 16 + deg * 2.6)))
        if has_comm:
            colors.append(COLOR_SEQ[int(r["community"]) % len(COLOR_SEQ)])
        else:
            colors.append(TEAL if r["node_type"] == "facteur_risque" else PRIMARY)
        info = f"<b>{r['label']}</b><br>Type : {r['node_type']}<br>Prévalence : {r['prevalence_pct']:.1f}%"
        if "degree" in ordered.columns:
            info += f"<br>Degré : {int(r['degree'])} | PageRank : {r['pagerank']:.3f}<br>Communauté LPA : {int(r['community'])}"
        hover_texts.append(info)

    node_trace = go.Scatter(
        x=node_x,
        y=node_y,
        mode="markers+text",
        text=ordered["label"].tolist(),
        textposition="top center",
        textfont=dict(size=10),
        hovertext=hover_texts,
        hoverinfo="text",
        marker=dict(size=sizes, color=colors, line=dict(width=1.5, color="#FFFFFF")),
        name="Facteurs / Maladies",
    )

    fig = go.Figure(data=[edge_trace, node_trace])
    fig.update_layout(
        title=title,
        showlegend=False,
        hovermode="closest",
        xaxis=dict(showgrid=False, zeroline=False, showticklabels=False, range=[-1.45, 1.45]),
        yaxis=dict(showgrid=False, zeroline=False, showticklabels=False, range=[-1.35, 1.35]),
        height=540,
        margin=dict(l=10, r=10, t=50, b=10),
    )
    return fig


def _render_graphx_tab(source_tag: str) -> None:
    gx = load_graphx_artifacts(source_tag)

    if gx["has_scala_output"]:
        summary = gx["summary"]
        _render_source_badge(summary["is_synthetic"], summary["data_source_label"])
        st.success(f"**Moteur exécuté :** {summary['engine']} (durée : {summary['duration_seconds']:.2f} s)")

        m = summary["metrics"]
        g1, g2, g3, g4, g5 = st.columns(5)
        g1.metric("Sommets", str(m["num_vertices"]))
        g2.metric("Arêtes", str(m["num_edges"]))
        g3.metric("Densité", f"{m['density']:.3f}")
        g4.metric("Composantes connexes", str(m["num_connected_components"]))
        g5.metric("Communautés (LPA)", str(m["num_communities_lpa"]))

        nodes_df = _load_csv(gx["nodes_csv"])
        edges_df = _load_csv(gx["edges_csv"])
        if nodes_df is not None and edges_df is not None:
            st.plotly_chart(
                _circular_network_figure(
                    nodes_df, edges_df,
                    "Graphe de relations statistiques — Métriques calculées par Apache Spark GraphX (Scala)",
                ),
                width="stretch",
            )
            c1, c2 = st.columns(2)
            with c1:
                st.subheader("Indicateurs des sommets (GraphX)")
                st.dataframe(nodes_df, width="stretch", hide_index=True)
            with c2:
                st.subheader("Relations statistiques les plus fortes (Lift)")
                st.dataframe(edges_df.head(20), width="stretch", hide_index=True)

        st.info(f"**Limites méthodologiques :** {summary['limits']}")
        return

    # Cas où seules les entrées Python sont préparées (en attente de l'exécution Scala GraphX)
    if gx["has_inputs"]:
        in_meta = gx["input_meta"]
        _render_source_badge(in_meta["is_synthetic"], in_meta["data_source_label"])
        st.warning(
            "**Entrées prêtes, job Scala GraphX non encore exécuté** pour cette source.\n\n"
            "Aucun résultat GraphX n'est simulé côté Python : lancez le module Scala "
            "`src/graphx` pour calculer degrés, composantes connexes, communautés LPA, "
            "PageRank et triangles avec Apache Spark GraphX."
        )
        nodes_df = pd.DataFrame(in_meta["vertices_preview"])
        edges_df = pd.DataFrame(in_meta["edges_preview"])
        if not nodes_df.empty and not edges_df.empty:
            st.plotly_chart(
                _circular_network_figure(
                    nodes_df, edges_df,
                    f"Aperçu des entrées préparées ({in_meta['num_vertices']} sommets, {in_meta['num_edges']} arêtes — Lift ≥ {in_meta['min_lift']})",
                ),
                width="stretch",
            )
        st.subheader("Commandes pour compiler et exécuter GraphX (Scala)")
        st.code(
            "set JAVA_HOME=C:\\Users\\huawe\\AppData\\Local\\Programs\\Eclipse Adoptium\\jdk-17.0.17.10-hotspot\n"
            "set PATH=%JAVA_HOME%\\bin;%PATH%\n"
            "cd src\\graphx\n"
            "mvn clean package -DskipTests\n"
            "set SPARK_HOME=%CD%\\..\\..\\.venv\\Lib\\site-packages\\pyspark\n"
            f'"%SPARK_HOME%\\bin\\spark-submit.cmd" --class HealthRiskGraphX --master "local[*]" '
            f'target\\healthrisk-graphx-1.0.0.jar '
            f'--vertices ..\\..\\reports\\advanced\\graphx_input\\{source_tag}\\vertices.csv '
            f'--edges ..\\..\\reports\\advanced\\graphx_input\\{source_tag}\\edges.csv '
            f'--output ..\\..\\reports\\advanced\\graphx_output\\{source_tag} '
            f'--min-weight 1.05 --is-synthetic {"true" if source_tag == "synthetic" else "false"}',
            language="cmd",
        )
    else:
        _render_missing_cmd(
            "Entrées GraphX non préparées",
            f".venv\\Scripts\\python.exe -m src.graphx_export --source {source_tag}",
        )


# ---------------------------------------------------------------------------
# Onglet 5 : Structured Streaming (Flux synthétique local)
# ---------------------------------------------------------------------------
def _render_streaming_tab() -> None:
    st.warning(f"**AVERTISSEMENT OBLIGATOIRE —** {DISCLAIMER_STREAMING}")

    metrics = _load_json(STREAMING_METRICS_JSON)
    if not metrics:
        _render_missing_cmd(
            "Aucun résultat Structured Streaming disponible",
            ".venv\\Scripts\\python.exe -m src.streaming_pipeline --batches 5 --events-per-batch 40",
        )
        return

    kpis = metrics["kpis"]
    params = metrics["parameters"]

    s1, s2, s3, s4, s5 = st.columns(5)
    s1.metric("Événements synthétiques traités", f"{kpis['total_events_processed']:,}".replace(",", " "))
    s2.metric("Micro-batches enregistrés", str(kpis["num_micro_batches_recorded"]))
    s3.metric("Fenêtres glissantes", str(kpis["num_sliding_windows"]))
    s4.metric("IMC moyen simulé", f"{kpis['avg_bmi']:.2f} kg/m²")
    s5.metric("Score risque simulé moy.", f"{kpis['avg_risk_score']:.2f} / 5")

    s6, s7, s8, s9 = st.columns(4)
    s6.metric("Tabagisme simulé", f"{kpis['pct_smoker']:.1f} %")
    s7.metric("Sédentarité simulée", f"{kpis['pct_sedentary']:.1f} %")
    s8.metric("Hypertension simulée", f"{kpis['pct_hypertension']:.1f} %")
    s9.metric("Score ≥ 3 simulé", f"{kpis['pct_high_risk_sim']:.1f} %")

    st.caption(
        f"Moteur : {metrics['engine']} | Fenêtre : `{params['window_duration']}` / "
        f"glissement : `{params['slide_duration']}` | Durée : {metrics['duration_seconds']:.2f} s"
    )

    win_df = _load_csv(str(STREAMING_WINDOWS_CSV))
    if win_df is not None and not win_df.empty:
        win_df["fenetre"] = win_df["window_start"].astype(str).str.slice(11, 19)
        col_l, col_r = st.columns(2)
        with col_l:
            fig_cnt = px.bar(
                win_df,
                x="fenetre",
                y="event_count",
                text="event_count",
                color_discrete_sequence=[PRIMARY],
                title="Volume d'événements synthétiques par fenêtre glissante",
                labels={"fenetre": "Début de fenêtre (UTC)", "event_count": "Nb événements"},
            )
            fig_cnt.update_traces(textposition="outside")
            st.plotly_chart(fig_cnt, width="stretch")
        with col_r:
            fig_ind = px.line(
                win_df,
                x="fenetre",
                y=["pct_hypertension", "pct_sedentary", "pct_smoker", "pct_high_risk_sim"],
                markers=True,
                color_discrete_sequence=COLOR_SEQ,
                title="Indicateurs simulés actualisés par fenêtre glissante (%)",
                labels={"fenetre": "Début de fenêtre (UTC)", "value": "Taux simulé (%)", "variable": "Indicateur"},
            )
            st.plotly_chart(fig_ind, width="stretch")

    age_df = _load_csv(str(STREAMING_AGE_CSV))
    if age_df is not None and not age_df.empty:
        st.subheader("Répartition agrégée par tranche d'âge (flux synthétique)")
        fig_age = px.bar(
            age_df,
            x="age_group",
            y="avg_risk_score",
            color="event_count",
            color_continuous_scale="Teal",
            title="Score cumulé indicatif simulé moyen par tranche d'âge",
            labels={"age_group": "Tranche d'âge", "avg_risk_score": "Score simulé moyen (0-5)", "event_count": "Nb événements"},
        )
        fig_age.update_layout(xaxis_tickangle=-25)
        st.plotly_chart(fig_age, width="stretch")

    ev_df = _load_csv(str(STREAMING_EVENTS_CSV))
    if ev_df is not None and not ev_df.empty:
        with st.expander("Aperçu des derniers événements synthétiques générés"):
            st.dataframe(ev_df.tail(25), width="stretch", hide_index=True)

    st.caption("Pour régénérer une nouvelle simulation : `.venv\\Scripts\\python.exe -m src.streaming_pipeline --batches 6 --events-per-batch 50`")


# ---------------------------------------------------------------------------
# Onglet 6 : Montre en direct (temps réel synthétique via Spark Structured Streaming)
# ---------------------------------------------------------------------------
@st.fragment(run_every="2s")
def _render_wearable_live_fragment() -> None:
    """Rafraîchit toutes les 2 s uniquement le panneau 'Montre en direct'."""
    latest = _load_json(WEARABLE_LATEST_JSON)
    if not latest:
        st.info(
            "Aucun flux montre connectée actif pour le moment. Lancez le simulateur et "
            "le consommateur Spark dans deux terminaux PowerShell distincts :",
            title="En attente du flux synthétique",
        )
        st.markdown("**Terminal 1 — Simulateur montre connectée (données synthétiques) :**")
        st.code(
            ".venv\\Scripts\\python.exe -m src.wearable_simulator --participants 4 --interval 1",
            language="powershell",
        )
        st.markdown("**Terminal 2 — Spark Structured Streaming (local[2], 1,5 Go RAM) :**")
        st.code(
            ".venv\\Scripts\\python.exe -m src.streaming_pipeline --mode wearable --driver-memory 1536m",
            language="powershell",
        )
        return

    stats = latest.get("stats", {})
    thr = latest.get("thresholds", {"hr_high_bpm": 120.0, "hr_low_bpm": 50.0, "spo2_low_pct": 94.0})
    participants = latest.get("participants", [])
    alerts = latest.get("alerts", [])

    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("Participants fictifs", str(stats.get("active_participants", 0)))
    m2.metric("Batch Spark", f"#{latest.get('batch_id', 0)}")
    m3.metric("Événements reçus (~)", f"{stats.get('approx_total_events', 0):,}".replace(",", " "))
    m4.metric("Fenêtres 30 s actives", str(stats.get("active_windows", 0)))
    m5.metric("Alertes actives", str(stats.get("active_alerts", 0)))

    updated_txt = str(latest.get("updated_at_utc", ""))[:19].replace("T", " ")
    st.caption(
        f"Dernière mise à jour Spark (UTC) : `{updated_txt}` | "
        f"Fenêtre : `{latest.get('window_duration', '30 seconds')}` / glissement : `{latest.get('slide_duration', '10 seconds')}` | "
        f"Seuils : FC > `{thr['hr_high_bpm']:.0f}` ou < `{thr['hr_low_bpm']:.0f}` bpm, SpO2 < `{thr['spo2_low_pct']:.0f} %`"
    )

    # Valeurs actuelles par participant (cartes bordées, statut explicite texte + icône)
    if participants:
        st.subheader("Valeurs actuelles par participant (données synthétiques)")
        p_cols = st.columns(len(participants))
        for col, p in zip(p_cols, participants):
            with col:
                with st.container(border=True):
                    status_badge = (
                        ":material/warning: **ALERTE**"
                        if p.get("alert")
                        else ":material/check_circle: **Normal**"
                    )
                    st.markdown(f"**{p['participant_label']}** (`{p['participant_id']}`)")
                    st.markdown(status_badge)
                    st.metric(
                        "Fréquence cardiaque",
                        f"{p['heart_rate_bpm']:.0f} bpm",
                        help=f"Moyenne fenêtre 30 s : {p['win30s_avg_hr']:.1f} bpm",
                    )
                    st.metric(
                        "SpO2 simulée",
                        f"{p['spo2_pct']:.1f} %",
                        help=f"Moyenne fenêtre 30 s : {p['win30s_avg_spo2']:.1f} %",
                    )
                    st.caption(
                        f"Moy. 30 s : **{p['win30s_avg_hr']:.1f} bpm** | **{p['win30s_avg_spo2']:.1f} %**\n\n"
                        f"Pas : **{p['steps']:,}** | Activité : **{p['activity']}**".replace(",", " ")
                    )
                    if p.get("alert"):
                        st.caption(f"Raison : {p.get('alert_reason', '')}")

    # Bandeau d'alertes actives (jamais basé sur la couleur seule)
    if alerts:
        st.error(
            "\n".join(
                f"- **{a['participant_label']}** (`{a['event_timestamp'][11:19]}` UTC) : "
                f"{a['reason']} — FC actuelle {a['heart_rate_bpm']:.0f} bpm, SpO2 {a['spo2_pct']:.1f} %"
                for a in alerts
            ),
            title=f"{len(alerts)} alerte(s) de seuil détectée(s) — simulation pédagogique",
        )
    else:
        st.success(
            "Aucun dépassement de seuil sur la fenêtre courante (simulation synthétique).",
            title="Statut global : Normal",
        )

    # Courbe cardiaque en direct
    hist_df = _load_csv(str(WEARABLE_HISTORY_CSV))
    if hist_df is not None and not hist_df.empty:
        hist_df["heure_utc"] = hist_df["event_timestamp"].astype(str).str.slice(11, 19)
        fig_hr = px.line(
            hist_df,
            x="event_timestamp",
            y="heart_rate_bpm",
            color="participant_id",
            markers=True,
            color_discrete_sequence=COLOR_SEQ,
            title="Courbe de fréquence cardiaque synthétique (temps réel)",
            labels={
                "event_timestamp": "Heure (UTC)",
                "heart_rate_bpm": "Fréquence cardiaque (bpm)",
                "participant_id": "Participant (fictif)",
            },
        )
        fig_hr.add_hline(
            y=float(thr["hr_high_bpm"]),
            line_dash="dash",
            line_color=DANGER,
            annotation_text=f"Seuil haut ({thr['hr_high_bpm']:.0f} bpm)",
        )
        fig_hr.add_hline(
            y=float(thr["hr_low_bpm"]),
            line_dash="dash",
            line_color=WARN,
            annotation_text=f"Seuil bas ({thr['hr_low_bpm']:.0f} bpm)",
        )
        fig_hr.update_layout(height=390, margin=dict(l=15, r=15, t=50, b=20))
        st.plotly_chart(
            fig_hr,
            width="stretch",
            key="wearable_hr_live_chart",
            alt="Évolution récente de la fréquence cardiaque synthétique par participant avec seuils haut et bas",
        )

    # Tableau des moyennes sur fenêtres de 30 s
    win_df = _load_csv(str(WEARABLE_WINDOWS_CSV))
    if win_df is not None and not win_df.empty:
        st.subheader("Moyennes Spark Structured Streaming (fenêtres de 30 s)")
        display_df = win_df.head(20).copy()
        display_df["window_start"] = display_df["window_start"].astype(str).str.slice(11, 19)
        display_df["window_end"] = display_df["window_end"].astype(str).str.slice(11, 19)
        display_df["statut"] = display_df["alert"].apply(lambda v: "ALERTE" if bool(v) else "Normal")
        st.dataframe(
            display_df[
                [
                    "window_start",
                    "window_end",
                    "participant_id",
                    "event_count",
                    "avg_heart_rate_bpm",
                    "avg_spo2_pct",
                    "max_steps",
                    "last_activity",
                    "statut",
                    "alert_reason",
                ]
            ],
            width="stretch",
            hide_index=True,
            key="wearable_windows_table",
            alt="Moyennes par participant et par fenêtre de 30 secondes avec statut d'alerte",
        )


def _render_wearable_tab() -> None:
    st.warning(
        DISCLAIMER_WEARABLE,
        title="DONNÉES SYNTHÉTIQUES — PAS UN DIAGNOSTIC MÉDICAL",
    )
    st.caption(
        "Cet onglet se rafraîchit automatiquement toutes les **2 secondes** via `@st.fragment(run_every='2s')` "
        "sans recharger les autres onglets (ML, Clustering, GraphX)."
    )
    _render_wearable_live_fragment()


# ---------------------------------------------------------------------------
# Point d'entrée principal appelé par dashboard/app.py
# ---------------------------------------------------------------------------
def render_advanced_section() -> None:
    """Affiche la section avancée (Nawal : MLlib/K-Means ; Hajar : GraphX/Streaming) avec 6 onglets."""
    st.header("Machine Learning, Clustering, GraphX & Structured Streaming")
    st.caption("**Nawal** : MLlib & K-Means  •  **Hajar** : GraphX (Scala), Structured Streaming & Montre en direct")

    brfss_available = is_brfss_parquet_available(BRFSS_CLEAN_PARQUET)

    ctrl1, ctrl2, ctrl3 = st.columns([1.4, 1.3, 1])
    with ctrl1:
        source_options = ["synthetic"]
        if brfss_available:
            source_options.insert(0, "brfss")
        source_tag = st.selectbox(
            "Source de données (ML / Clustering / GraphX) :",
            options=source_options,
            format_func=lambda s: (
                "BRFSS 2023 réel (Parquet nettoyé)" if s == "brfss"
                else "Données synthétiques provisoires (test)"
            ),
            key="adv_source_selector",
        )
    with ctrl2:
        target_col = st.selectbox(
            "Variable cible de classification :",
            options=list(SUPPORTED_TARGETS.keys()),
            index=list(SUPPORTED_TARGETS.keys()).index(DEFAULT_TARGET_COL),
            format_func=lambda t: f"{t}",
            key="adv_target_selector",
        )
    with ctrl3:
        if brfss_available:
            st.success("Parquet BRFSS détecté")
        else:
            st.info("Parquet Kaoutar en attente")

    if not brfss_available:
        st.caption(
            "Le fichier `data/processed/brfss2023_clean.parquet` n'est pas encore présent : "
            "les résultats affichés reposent sur un **jeu synthétique provisoire**, "
            "explicitement distingué des résultats finaux BRFSS."
        )

    tab_ml, tab_cmp, tab_km, tab_gx, tab_stream, tab_wearable = st.tabs(
        [
            "Machine Learning",
            "Comparaison des modèles",
            "Clustering K-Means",
            "Analyse GraphX",
            "Structured Streaming",
            "Montre en direct",
        ]
    )

    with tab_ml:
        _render_ml_tab(source_tag, target_col)

    with tab_cmp:
        _render_comparison_tab(source_tag, target_col)

    with tab_km:
        _render_clustering_tab(source_tag)

    with tab_gx:
        _render_graphx_tab(source_tag)

    with tab_stream:
        _render_streaming_tab()

    with tab_wearable:
        _render_wearable_tab()
