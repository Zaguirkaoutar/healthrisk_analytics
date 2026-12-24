# -*- coding: utf-8 -*-
"""
Tableau de bord décisionnel Streamlit — HealthRisk Analytics (EMSI 2026/2027)
Partie KAWTAR : Qualité des données, Traitements RDD / Spark SQL & EDA statistique.
Intègre également un espace modulaire pour la partie NAWAL (MLlib / GraphX / Streaming).

Lancement :
    streamlit run dashboard/app.py
"""

import json
import sys
from pathlib import Path
from typing import Optional

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

# Ajout de la racine du projet au PYTHONPATH pour les imports relatifs
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from dashboard.nawal_section import render_nawal_section
from src.cleaning_config import (
    CLEANING_AUDIT_JSON,
    EDA_DIR,
    INSPECTION_JSON,
    RDD_RESULTS_JSON,
    SQL_SUMMARY_JSON,
    STORAGE_BENCHMARK_JSON,
)

# ---------------------------------------------------------------------------
# Configuration de la page & palette sobre type santé publique
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="HealthRisk Analytics — Dashboard Statistique",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

PRIMARY_COLOR = "#1B4F72"
ACCENT_COLOR = "#2E86C1"
WARN_COLOR = "#D35400"
TEAL_COLOR = "#148F77"
COLOR_SEQ = ["#1B4F72", "#2E86C1", "#148F77", "#D4AC0D", "#D35400", "#922B21", "#6C3483"]

st.markdown(
    """
    <style>
    .main-title {
        font-size: 2rem;
        font-weight: 700;
        color: #1B4F72;
        margin-bottom: 0.2rem;
    }
    .sub-title {
        font-size: 1rem;
        color: #566573;
        margin-bottom: 1rem;
    }
    .disclaimer-box {
        background-color: #EBF5FB;
        border-left: 4px solid #2E86C1;
        padding: 0.7rem 1rem;
        border-radius: 4px;
        font-size: 0.9rem;
        color: #1B4F72;
        margin-bottom: 1.2rem;
    }
    div[data-testid="stMetricValue"] {
        font-size: 1.55rem;
        color: #1B4F72;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Chargement avec cache des artefacts pré-calculés par Spark
# ---------------------------------------------------------------------------
@st.cache_data(show_spinner=False)
def load_json(path: Path) -> Optional[dict]:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


@st.cache_data(show_spinner=False)
def load_eda_csv(filename: str) -> Optional[pd.DataFrame]:
    path = EDA_DIR / filename
    if not path.exists():
        return None
    return pd.read_csv(path)


def format_int(val) -> str:
    if val is None or pd.isna(val):
        return "—"
    return f"{int(round(val)):,}".replace(",", " ")


def format_pct(val) -> str:
    if val is None or pd.isna(val):
        return "—"
    return f"{float(val):.2f} %"


def render_missing_artifacts_notice() -> None:
    """Affiche un guide clair si le pipeline Spark n'a pas encore été exécuté."""
    st.warning("Les résultats analytiques générés par Spark ne sont pas encore présents.")
    st.markdown(
        """
        ### Comment générer les données du tableau de bord ?
        1. Placez le fichier officiel CDC `LLCP2023XPT.zip` (ou `LLCP2023.XPT`) dans `data/raw/`, **ou** laissez le script le télécharger.
        2. Exécutez le pipeline complet de Kawtar :
        ```bash
        python run_pipeline.py
        ```
        3. Rechargez ensuite cette page Streamlit.

        > Voir aussi le fichier `README.md` pour l'installation complète (Python, Java JDK 17, PySpark).
        """
    )


# ---------------------------------------------------------------------------
# Barre latérale (Navigation & informations projet)
# ---------------------------------------------------------------------------
st.sidebar.markdown("## HealthRisk Analytics")
st.sidebar.caption("EMSI — Processus décisionnel Big Data (2026/2027)")
st.sidebar.caption("Encadrante : **Pr. BENHADDI Meriem**")
st.sidebar.divider()

section = st.sidebar.radio(
    "Navigation",
    [
        "1. Vue d'ensemble & KPIs",
        "2. Qualité & Nettoyage",
        "3. Spark RDD & SQL",
        "4. Profils Démographiques (EDA)",
        "5. Mode de vie & Corrélations",
        "6. Espace Nawal (ML / GraphX / Stream)",
    ],
)

st.sidebar.divider()
st.sidebar.markdown(
    "**Répartition :**\n"
    "- **Kawtar** : Données, Nettoyage, RDD, Spark SQL, EDA & Dashboard stat.\n"
    "- **Nawal** : MLlib, GraphX (Scala), Streaming synthétique & Dashboard avancé."
)
st.sidebar.caption("Source : CDC BRFSS 2023 (`LLCP2023.XPT`) — Stockage local Parquet.")

# En-tête global
st.markdown('<div class="main-title">HealthRisk Analytics — Analyse des facteurs de risque</div>', unsafe_allow_html=True)
st.markdown(
    '<div class="sub-title">Plateforme Big Data Apache Spark / PySpark • Jeu de données public CDC BRFSS 2023</div>',
    unsafe_allow_html=True,
)
st.markdown(
    '<div class="disclaimer-box">'
    "<strong>Précaution méthodologique :</strong> Les résultats ci-dessous proviennent d'une enquête de santé "
    "déclarative (CDC BRFSS 2023) et décrivent uniquement des <strong>associations statistiques</strong>. "
    "Ils ne constituent ni des liens de causalité ni des diagnostics médicaux."
    "</div>",
    unsafe_allow_html=True,
)

# Chargement des artefacts JSON
inspection = load_json(INSPECTION_JSON)
audit = load_json(CLEANING_AUDIT_JSON)
benchmark = load_json(STORAGE_BENCHMARK_JSON)
rdd_res = load_json(RDD_RESULTS_JSON)
sql_summary = load_json(SQL_SUMMARY_JSON)


# ---------------------------------------------------------------------------
# Section 1 : Vue d'ensemble & KPIs
# ---------------------------------------------------------------------------
if section.startswith("1."):
    if not sql_summary:
        render_missing_artifacts_notice()
        st.stop()

    kpis = sql_summary.get("kpis", {})
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Répondants traités", format_int(kpis.get("total_repondants")))
    c2.metric("IMC moyen déclaré", f"{kpis.get('imc_moyen', 0):.2f} kg/m²")
    c3.metric("Diabète déclaré", format_pct(kpis.get("pct_diabete")))
    c4.metric("Multimorbidité (≥ 2)", format_pct(kpis.get("pct_multimorbidite")))

    c5, c6, c7, c8 = st.columns(4)
    c5.metric("≥ 1 maladie chronique", format_pct(kpis.get("pct_au_moins_1_maladie")))
    c6.metric("Maladies cardiovasc.", format_pct(kpis.get("pct_maladie_cardiovasculaire")))
    c7.metric("Sédentarité (30j)", format_pct(kpis.get("pct_sedentarite")))
    c8.metric("Fumeurs actuels", format_pct(kpis.get("pct_fumeurs_actuels")))

    st.divider()
    left, right = st.columns(2)

    with left:
        st.subheader("Distribution de la santé générale déclarée")
        dist_df = load_eda_csv("dist_genhlth.csv")
        if dist_df is not None and not dist_df.empty:
            fig = px.bar(
                dist_df,
                x="sante_generale",
                y="pourcentage",
                text="pourcentage",
                color="sante_generale",
                color_discrete_sequence=COLOR_SEQ,
                labels={"sante_generale": "État de santé perçu", "pourcentage": "Part des répondants (%)"},
            )
            fig.update_traces(texttemplate="%{text:.1f}%", textposition="outside")
            fig.update_layout(showlegend=False, yaxis_range=[0, max(dist_df["pourcentage"]) * 1.2])
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Fichier `dist_genhlth.csv` indisponible.")

    with right:
        st.subheader("Prévalence des maladies chroniques déclarées")
        prev_df = load_eda_csv("prevalence_maladies.csv")
        if prev_df is not None and not prev_df.empty:
            prev_sorted = prev_df.sort_values("prevalence_pct", ascending=True)
            fig2 = px.bar(
                prev_sorted,
                x="prevalence_pct",
                y="maladie",
                orientation="h",
                text="prevalence_pct",
                color="prevalence_pct",
                color_continuous_scale="Blues",
                labels={"prevalence_pct": "Prévalence déclarée (%)", "maladie": ""},
            )
            fig2.update_traces(texttemplate="%{text:.1f}%", textposition="outside")
            fig2.update_layout(coloraxis_showscale=False, xaxis_range=[0, max(prev_sorted["prevalence_pct"]) * 1.2])
            st.plotly_chart(fig2, use_container_width=True)
        else:
            st.info("Fichier `prevalence_maladies.csv` indisponible.")

    st.subheader("Répartition géographique par État / Territoire (BRFSS 2023)")
    states_df = load_eda_csv("eda_par_etat.csv")
    if states_df is not None and not states_df.empty:
        metric_choice = st.selectbox(
            "Indicateur à comparer entre États :",
            ["effectif", "pct_diabete", "pct_multimorbidite", "pct_obesite", "pct_sedentarite", "imc_moyen"],
            format_func=lambda x: {
                "effectif": "Nombre de répondants",
                "pct_diabete": "Diabète déclaré (%)",
                "pct_multimorbidite": "Multimorbidité (%)",
                "pct_obesite": "Obésité (%)",
                "pct_sedentarite": "Sédentarité (%)",
                "imc_moyen": "IMC moyen (kg/m²)",
            }[x],
        )
        top_states = states_df.sort_values(metric_choice, ascending=False).head(20)
        fig_st = px.bar(
            top_states,
            x="etat",
            y=metric_choice,
            color=metric_choice,
            color_continuous_scale="Teal",
            title="Top 20 États / Territoires",
            labels={"etat": "État / Territoire", metric_choice: "Valeur"},
        )
        fig_st.update_layout(xaxis_tickangle=-40, coloraxis_showscale=False)
        st.plotly_chart(fig_st, use_container_width=True)


# ---------------------------------------------------------------------------
# Section 2 : Qualité des données & Nettoyage
# ---------------------------------------------------------------------------
elif section.startswith("2."):
    if not audit and not inspection:
        render_missing_artifacts_notice()
        st.stop()

    st.header("Importation, inspection & traçabilité du nettoyage")

    c1, c2, c3, c4 = st.columns(4)
    if inspection:
        dims = inspection["dimensions"]
        c1.metric("Lignes brutes (CDC)", format_int(dims["rows"]))
        c2.metric("Colonnes brutes", format_int(dims["columns"]))
    if audit:
        c3.metric("Colonnes préparées", format_int(audit["columns_after"]))
        c4.metric("Doublons supprimés", format_int(audit["duplicates_removed"]))

    if benchmark:
        st.subheader("Optimisation du stockage local (Parquet Snappy)")
        b1, b2, b3, b4 = st.columns(4)
        b1.metric("Parquet brut", f"{benchmark['raw_parquet_size_mb']:.1f} Mo")
        b2.metric("Parquet nettoyé", f"{benchmark['clean_parquet_size_mb']:.1f} Mo")
        b3.metric("Réduction de taille", f"{benchmark['size_reduction_pct']:.1f} %")
        b4.metric("Temps lecture count()", f"{benchmark['clean_parquet_count_seconds']:.2f} s")

    if audit and audit.get("rules_applied"):
        st.subheader("Impact des règles de nettoyage appliquées")
        rules_df = pd.DataFrame(audit["rules_applied"])
        rules_nonzero = rules_df[rules_df["affected_rows"] > 0].sort_values("affected_rows", ascending=False)

        if not rules_nonzero.empty:
            fig_r = px.bar(
                rules_nonzero.head(20),
                x="affected_rows",
                y="column",
                color="rule_type",
                orientation="h",
                hover_data=["description", "affected_pct"],
                title="Top 20 règles de nettoyage selon le nombre de valeurs traitées",
                labels={"affected_rows": "Valeurs traitées", "column": "Variable", "rule_type": "Type de règle"},
                color_discrete_sequence=COLOR_SEQ,
            )
            fig_r.update_layout(yaxis={"categoryorder": "total ascending"})
            st.plotly_chart(fig_r, use_container_width=True)

        with st.expander("Voir le journal complet des règles de nettoyage"):
            st.dataframe(rules_df, use_container_width=True)
            st.download_button(
                "Télécharger le journal (CSV)",
                data=rules_df.to_csv(index=False).encode("utf-8"),
                file_name="cleaning_audit_log.csv",
                mime="text/csv",
            )

    if audit and audit.get("null_summary_after"):
        st.subheader("Taux de valeurs manquantes après nettoyage")
        null_df = pd.DataFrame(audit["null_summary_after"]).head(25)
        fig_n = px.bar(
            null_df,
            x="column",
            y="null_pct",
            color="null_pct",
            color_continuous_scale="OrRd",
            labels={"column": "Variable", "null_pct": "% NULL après nettoyage"},
        )
        fig_n.update_layout(xaxis_tickangle=-45, coloraxis_showscale=False)
        st.plotly_chart(fig_n, use_container_width=True)


# ---------------------------------------------------------------------------
# Section 3 : Spark RDD & SQL
# ---------------------------------------------------------------------------
elif section.startswith("3."):
    st.header("Traitements distribués Apache Spark — API RDD & Spark SQL")

    tab_rdd, tab_sql = st.tabs(["Analyses Spark RDD", "Explorateur Spark SQL (12 requêtes)"])

    with tab_rdd:
        if not rdd_res:
            st.info("Exécutez `python -m src.rdd_analysis` pour générer les résultats RDD.")
        else:
            r1, r2, r3 = st.columns(3)
            r1.metric("Enregistrements traités", format_int(rdd_res["total_records"]))
            r2.metric("États / territoires distincts", format_int(rdd_res["distinct_states_count"]))
            r3.metric("Temps d'exécution RDD", f"{rdd_res['duration_seconds']:.2f} s")

            st.markdown(
                "**Opérations RDD utilisées :** "
                + ", ".join(f"`{op}`" for op in rdd_res["operations_demonstrated"])
            )

            perf = rdd_res.get("reduceByKey_vs_groupByKey", {})
            if perf:
                st.subheader("Comparaison pédagogique : `reduceByKey` vs `groupByKey`")
                perf_df = pd.DataFrame(
                    [
                        {"Opération RDD": "reduceByKey (agrégation locale)", "Temps (s)": perf["reduceByKey_seconds"]},
                        {"Opération RDD": "groupByKey + mapValues", "Temps (s)": perf["groupByKey_seconds"]},
                    ]
                )
                fig_p = px.bar(
                    perf_df,
                    x="Opération RDD",
                    y="Temps (s)",
                    text="Temps (s)",
                    color="Opération RDD",
                    color_discrete_sequence=[TEAL_COLOR, WARN_COLOR],
                )
                fig_p.update_traces(texttemplate="%{text:.3f} s", textposition="outside")
                fig_p.update_layout(showlegend=False)
                st.plotly_chart(fig_p, use_container_width=True)
                st.caption(perf.get("explanation", ""))

            st.subheader("Top paires de co-occurrence de maladies chroniques (`flatMap` + `reduceByKey`)")
            pairs = rdd_res.get("chronic_cooccurrence_pairs", [])
            if pairs:
                pairs_df = pd.DataFrame(pairs)
                pairs_df["paire"] = pairs_df["maladie_1"] + " + " + pairs_df["maladie_2"]
                fig_co = px.bar(
                    pairs_df.sort_values("cooccurrences", ascending=True),
                    x="cooccurrences",
                    y="paire",
                    orientation="h",
                    text="pct_population",
                    color="cooccurrences",
                    color_continuous_scale="Blues",
                    labels={"cooccurrences": "Nombre de répondants", "paire": ""},
                )
                fig_co.update_traces(texttemplate="%{text:.2f}%", textposition="outside")
                fig_co.update_layout(coloraxis_showscale=False)
                st.plotly_chart(fig_co, use_container_width=True)

            bmi_agg = rdd_res.get("bmi_stats_aggregate", {})
            if bmi_agg:
                st.subheader("Statistiques IMC en une passe (`RDD.aggregate`)")
                ba1, ba2, ba3, ba4, ba5 = st.columns(5)
                ba1.metric("Effectif valide", format_int(bmi_agg["count"]))
                ba2.metric("Moyenne", f"{bmi_agg['mean']:.2f}")
                ba3.metric("Écart-type", f"{bmi_agg['std']:.2f}")
                ba4.metric("Minimum", f"{bmi_agg['min']:.2f}")
                ba5.metric("Maximum", f"{bmi_agg['max']:.2f}")

    with tab_sql:
        if not sql_summary:
            render_missing_artifacts_notice()
        else:
            queries = sql_summary.get("queries_executed", [])
            q_titles = {q["id"]: f"{q['title']} ({q['rows']} lignes)" for q in queries}
            selected_id = st.selectbox(
                "Sélectionnez une requête Spark SQL :",
                options=list(q_titles.keys()),
                format_func=lambda k: q_titles[k],
            )
            q_meta = next(q for q in queries if q["id"] == selected_id)
            st.markdown(f"**Description :** {q_meta['description']}")
            st.code(q_meta["sql"], language="sql")

            q_df = load_eda_csv(q_meta["csv_file"])
            if q_df is not None:
                st.dataframe(q_df, use_container_width=True)
                st.download_button(
                    f"Exporter `{q_meta['csv_file']}`",
                    data=q_df.to_csv(index=False).encode("utf-8"),
                    file_name=q_meta["csv_file"],
                    mime="text/csv",
                )


# ---------------------------------------------------------------------------
# Section 4 : Profils démographiques (EDA)
# ---------------------------------------------------------------------------
elif section.startswith("4."):
    if not sql_summary:
        render_missing_artifacts_notice()
        st.stop()

    st.header("Analyse exploratoire selon les profils démographiques")
    t_age, t_sex, t_edu, t_inc = st.tabs(["Âge", "Sexe", "Éducation", "Revenu"])

    with t_age:
        age_df = load_eda_csv("eda_par_age.csv")
        if age_df is not None:
            age_long = age_df.melt(
                id_vars=["tranche_age"],
                value_vars=["pct_diabete", "pct_cardiovasculaire", "pct_arthrite", "pct_depression", "pct_multimorbidite"],
                var_name="indicateur",
                value_name="taux_pct",
            )
            label_map = {
                "pct_diabete": "Diabète",
                "pct_cardiovasculaire": "Maladie cardiovasc.",
                "pct_arthrite": "Arthrite",
                "pct_depression": "Dépression",
                "pct_multimorbidite": "Multimorbidité (≥ 2)",
            }
            age_long["indicateur"] = age_long["indicateur"].map(label_map)
            fig = px.line(
                age_long,
                x="tranche_age",
                y="taux_pct",
                color="indicateur",
                markers=True,
                color_discrete_sequence=COLOR_SEQ,
                title="Prévalence déclarée des maladies chroniques selon la tranche d'âge",
                labels={"tranche_age": "Tranche d'âge", "taux_pct": "Taux déclaré (%)", "indicateur": "Indicateur"},
            )
            fig.update_layout(xaxis_tickangle=-30)
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(age_df, use_container_width=True)

    with t_sex:
        sex_df = load_eda_csv("eda_par_sexe.csv")
        if sex_df is not None:
            sex_long = sex_df.melt(
                id_vars=["sexe"],
                value_vars=["pct_diabete", "pct_cardiovasculaire", "pct_asthme", "pct_depression", "pct_arthrite", "pct_sedentaire"],
                var_name="indicateur",
                value_name="taux_pct",
            )
            sex_long["indicateur"] = sex_long["indicateur"].map(
                {
                    "pct_diabete": "Diabète",
                    "pct_cardiovasculaire": "Cardiovasculaire",
                    "pct_asthme": "Asthme",
                    "pct_depression": "Dépression",
                    "pct_arthrite": "Arthrite",
                    "pct_sedentaire": "Sédentarité",
                }
            )
            fig = px.bar(
                sex_long,
                x="indicateur",
                y="taux_pct",
                color="sexe",
                barmode="group",
                color_discrete_sequence=[PRIMARY_COLOR, TEAL_COLOR],
                title="Comparaison descriptive par sexe",
                labels={"indicateur": "Indicateur", "taux_pct": "Taux déclaré (%)", "sexe": "Sexe"},
            )
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(sex_df, use_container_width=True)

    with t_edu:
        edu_df = load_eda_csv("eda_par_education.csv")
        if edu_df is not None:
            fig = px.bar(
                edu_df,
                x="niveau_education",
                y=["pct_diabete", "pct_multimorbidite", "pct_sante_passable_mauvaise", "pct_fumeurs"],
                barmode="group",
                color_discrete_sequence=COLOR_SEQ,
                title="Indicateurs de santé selon le niveau d'éducation (association descriptive)",
                labels={"value": "Taux (%)", "niveau_education": "Niveau d'éducation", "variable": "Indicateur"},
            )
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(edu_df, use_container_width=True)

    with t_inc:
        inc_df = load_eda_csv("eda_par_revenu.csv")
        if inc_df is not None:
            fig = px.line(
                inc_df,
                x="tranche_revenu",
                y=["pct_diabete", "pct_multimorbidite", "pct_renoncement_cout", "pct_sante_passable_mauvaise"],
                markers=True,
                color_discrete_sequence=COLOR_SEQ,
                title="Indicateurs de santé et accès aux soins selon la tranche de revenu",
                labels={"value": "Taux (%)", "tranche_revenu": "Revenu annuel du foyer", "variable": "Indicateur"},
            )
            fig.update_layout(xaxis_tickangle=-25)
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(inc_df, use_container_width=True)


# ---------------------------------------------------------------------------
# Section 5 : Mode de vie & Corrélations
# ---------------------------------------------------------------------------
elif section.startswith("5."):
    if not sql_summary:
        render_missing_artifacts_notice()
        st.stop()

    st.header("Habitudes de vie, IMC, corrélations et statistiques descriptives")
    t_life, t_bmi, t_corr = st.tabs(["Tabac / Activité / Alcool", "IMC & Score de risque", "Corrélations & Summary"])

    with t_life:
        col_a, col_b = st.columns(2)
        with col_a:
            smk_df = load_eda_csv("eda_tabagisme.csv")
            if smk_df is not None:
                fig = px.bar(
                    smk_df,
                    x="statut_tabac",
                    y=["pct_bpco", "pct_cardiovasculaire", "pct_diabete", "pct_depression"],
                    barmode="group",
                    color_discrete_sequence=COLOR_SEQ,
                    title="Statut tabagique × maladies chroniques (%)",
                    labels={"value": "Taux (%)", "statut_tabac": "", "variable": "Maladie"},
                )
                fig.update_layout(xaxis_tickangle=-20)
                st.plotly_chart(fig, use_container_width=True)

        with col_b:
            ex_df = load_eda_csv("eda_activite_physique.csv")
            if ex_df is not None:
                fig = px.bar(
                    ex_df,
                    x="activite_physique",
                    y=["pct_diabete", "pct_cardiovasculaire", "pct_depression", "pct_sante_passable_mauvaise"],
                    barmode="group",
                    color_discrete_sequence=COLOR_SEQ,
                    title="Activité physique (30j) × indicateurs (%)",
                    labels={"value": "Taux (%)", "activite_physique": "", "variable": "Indicateur"},
                )
                st.plotly_chart(fig, use_container_width=True)

        alc_df = load_eda_csv("eda_alcool_binge.csv")
        if alc_df is not None:
            fig_s = px.bar(
                alc_df,
                x="binge_drinking",
                y=["pct_diabete", "pct_depression", "pct_fumeurs", "jours_mentaux_moy"],
                barmode="group",
                color_discrete_sequence=COLOR_SEQ,
                title="Binge drinking (_RFBING6) × indicateurs déclarés (% ou jours)",
                labels={"value": "Valeur (% ou jours)", "binge_drinking": "Binge drinking déclaré"},
            )
            st.plotly_chart(fig_s, use_container_width=True)

    with t_bmi:
        col_l, col_r = st.columns(2)
        with col_l:
            bmi_df = load_eda_csv("eda_bmi_categories.csv")
            if bmi_df is not None:
                fig_b = px.bar(
                    bmi_df,
                    x="categorie_imc",
                    y=["pct_diabete", "pct_cardiovasculaire", "pct_hypertension"],
                    barmode="group",
                    color_discrete_sequence=COLOR_SEQ,
                    title="Catégorie d'IMC × maladies déclarées (%)",
                    labels={"value": "Taux (%)", "categorie_imc": "", "variable": "Indicateur"},
                )
                fig_b.update_layout(xaxis_tickangle=-20)
                st.plotly_chart(fig_b, use_container_width=True)

        with col_r:
            risk_df = load_eda_csv("eda_score_risque_mode_vie.csv")
            if risk_df is not None:
                fig_rk = px.line(
                    risk_df,
                    x="score_risque",
                    y=["pct_diabete", "pct_au_moins_1_maladie", "pct_multimorbidite"],
                    markers=True,
                    color_discrete_sequence=COLOR_SEQ,
                    title="Score cumulé de comportements à risque (0–5) × prévalence (%)",
                    labels={"score_risque": "Score cumulé", "value": "Taux (%)", "variable": "Indicateur"},
                )
                st.plotly_chart(fig_rk, use_container_width=True)

        sample_df = load_eda_csv("eda_sample_viz.csv")
        if sample_df is not None and "BMI" in sample_df.columns:
            st.subheader("Distribution interactive de l'IMC (échantillon représentatif)")
            sex_filter = st.multiselect(
                "Filtrer par sexe :",
                options=sorted(sample_df["SEX_LABEL"].dropna().unique().tolist()),
                default=sorted(sample_df["SEX_LABEL"].dropna().unique().tolist()),
            )
            filtered = sample_df[sample_df["SEX_LABEL"].isin(sex_filter)] if sex_filter else sample_df
            fig_h = px.histogram(
                filtered,
                x="BMI",
                color="SEX_LABEL",
                nbins=50,
                barmode="overlay",
                opacity=0.65,
                color_discrete_sequence=[PRIMARY_COLOR, TEAL_COLOR],
                labels={"BMI": "Indice de Masse Corporelle (kg/m²)", "count": "Effectif", "SEX_LABEL": "Sexe"},
            )
            st.plotly_chart(fig_h, use_container_width=True)

    with t_corr:
        corr_df = load_eda_csv("correlation_matrix.csv")
        if corr_df is not None:
            corr_df = corr_df.set_index(corr_df.columns[0])
            fig_hm = go.Figure(
                data=go.Heatmap(
                    z=corr_df.values,
                    x=corr_df.columns,
                    y=corr_df.index,
                    zmin=-1,
                    zmax=1,
                    colorscale="RdBu_r",
                    text=corr_df.values.round(2),
                    texttemplate="%{text}",
                )
            )
            fig_hm.update_layout(title="Matrice de corrélation de Pearson (calculée via Spark DataFrame.stat.corr)", height=520)
            st.plotly_chart(fig_hm, use_container_width=True)

        stats_df = load_eda_csv("stats_descriptives.csv")
        if stats_df is not None:
            st.subheader("Statistiques descriptives Spark (`DataFrame.summary()`)")
            st.dataframe(stats_df, use_container_width=True)


# ---------------------------------------------------------------------------
# Section 6 : Espace réservé à Nawal
# ---------------------------------------------------------------------------
elif section.startswith("6."):
    render_nawal_section()
